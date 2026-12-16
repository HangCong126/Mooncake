// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "adapter.h"

#include <array>
#include <deque>
#include <mutex>
#include <thread>
#include <unordered_map>

namespace mooncake::ub_reliability {
namespace {
namespace ub = tent::ub;
using tent::Status;
using Clock = std::chrono::steady_clock;

Status invalid() {
    return Status::InvalidArgument("Invalid reliable UB handle or descriptor");
}
Status busy() { return Status::RdmaError("Reliable UB resource is busy"); }

// The existing TENT bootstrap transports opaque hex. Keep the envelope private
// to this adapter. Check version, type, ABI, length and each ordered path ID
// before making any native import. Both peers use the same URMA ABI.
template <typename T>
std::string encode(const std::vector<Rail>& rails, const std::vector<T>& values,
                   uint32_t kind) {
    if (values.size() != rails.size()) return {};
    std::string hex;
    auto put = [&](const auto& value) {
        constexpr char digits[] = "0123456789abcdef";
        auto* p = reinterpret_cast<const unsigned char*>(&value);
        for (size_t i = 0; i < sizeof(value); ++i) {
            hex.push_back(digits[p[i] >> 4]);
            hex.push_back(digits[p[i] & 15]);
        }
    };
    put(kind);
    put(uint64_t{URMA_API_VERSION});
    put(uint32_t{sizeof(T)});
    for (size_t i = 0; i < rails.size(); ++i) {
        put(rails[i].id);
        put(values[i]);
    }
    return hex;
}

template <typename T>
bool decode(const std::vector<Rail>& rails, const std::string& hex,
            uint32_t kind, std::vector<T>& values) {
    if (hex.size() != 2 * (2 * sizeof(uint32_t) + sizeof(uint64_t) +
                           rails.size() * (sizeof(PathId) + sizeof(T))))
        return false;
    auto digit = [](char c) {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        return -1;
    };
    size_t offset = 0;
    auto get = [&](auto& value) {
        auto* p = reinterpret_cast<unsigned char*>(&value);
        for (size_t i = 0; i < sizeof(value); ++i) {
            int hi = digit(hex[offset++]);
            int lo = digit(hex[offset++]);
            if (hi < 0 || lo < 0) return false;
            p[i] = static_cast<unsigned char>(hi * 16 + lo);
        }
        return true;
    };
    uint32_t tag, size;
    uint64_t api;
    if (!get(tag) || tag != kind || !get(api) || api != URMA_API_VERSION ||
        !get(size) || size != sizeof(T))
        return false;
    values.resize(rails.size());
    for (size_t i = 0; i < rails.size(); ++i) {
        PathId path;
        if (!get(path) || path != rails[i].id || !get(values[i])) return false;
    }
    return true;
}
constexpr uint32_t kJettyV1 = 0x55424a01;
constexpr uint32_t kSegmentV1 = 0x55425301;

struct Context final : ub::Context {
    ub::DeviceInfo info;
    std::unique_ptr<Device> device;
    bool valid() const noexcept override { return device != nullptr; }
    const ub::DeviceInfo& deviceInfo() const noexcept override { return info; }
    int asyncFd() const noexcept override { return -1; }
};

struct Queue final : ub::Jfc {
    std::shared_ptr<Context> owner;
    std::deque<ub::Completion> ready;
    bool valid() const noexcept override { return owner != nullptr; }
    int eventFd() const noexcept override { return -1; }
};

struct Jetty final : ub::Jetty {
    std::shared_ptr<Queue> queue;
    uint32_t number{};
    urma_target_jetty_t* target{};
    size_t pending{};
    bool stopped{};
    bool valid() const noexcept override { return queue != nullptr; }
    uint32_t id() const noexcept override { return number; }
    uint32_t uasid() const noexcept override { return 0; }
};

template <class Base>
struct Segment final : Base {
    std::shared_ptr<Context> owner;
    urma_target_seg_t* handle{};
    ub::SegmentDescriptor desc;
    bool valid() const noexcept override { return handle != nullptr; }
    uint64_t address() const noexcept override { return handle->seg.ubva.va; }
    uint64_t length() const noexcept override { return handle->seg.len; }
    const ub::SegmentDescriptor& descriptor() const noexcept override {
        return desc;
    }
};

uint32_t accessMask(uint32_t access) {
    if (access == ub::SEGMENT_ACCESS_LOCAL_ONLY) return URMA_ACCESS_LOCAL_ONLY;
    if (access & ~(ub::SEGMENT_ACCESS_READ | ub::SEGMENT_ACCESS_WRITE |
                   ub::SEGMENT_ACCESS_ATOMIC))
        return 0;
    uint32_t mask = 0;
    if (access & ub::SEGMENT_ACCESS_READ) mask |= URMA_ACCESS_READ;
    if (access & ub::SEGMENT_ACCESS_WRITE) mask |= URMA_ACCESS_WRITE;
    if (access & ub::SEGMENT_ACCESS_ATOMIC) mask |= URMA_ACCESS_ATOMIC;
    return mask;
}

ub::CompletionCategory classify(urma_cr_status_t status) {
    using C = ub::CompletionCategory;
    switch (status) {
        case URMA_CR_SUCCESS:
            return C::SUCCESS;
        case URMA_CR_ACK_TIMEOUT_ERR:
            return C::TIMEOUT;
        case URMA_CR_LOC_ACCESS_ERR:
        case URMA_CR_LOC_DATA_POISON:
        case URMA_CR_LOC_LEN_ERR:
            return C::MEMORY_ERROR;
        case URMA_CR_REM_RESP_LEN_ERR:
        case URMA_CR_REM_UNSUPPORTED_REQ_ERR:
        case URMA_CR_REM_OPERATION_ERR:
        case URMA_CR_REM_ACCESS_ABORT_ERR:
        case URMA_CR_RNR_RETRY_CNT_EXC_ERR:
        case URMA_CR_REM_DATA_POISON:
            return C::REMOTE_PATH_ERROR;
        // The device isolates the failed physical rail. Do not mark the
        // entire logical NIC down in TENT on one rail's failure.
        case URMA_CR_LOC_OPERATION_ERR:
        case URMA_CR_WR_FLUSH_ERR:
            return C::ENDPOINT_ERROR;
        default:
            return C::UNKNOWN_ERROR;
    }
}

class Adapter final : public ub::UrmaAdapter {
    ub::DeviceInfo info_;
    std::vector<Rail> rails_;
    Options options_;
    std::shared_ptr<Context> context_;
    std::mutex mutex_;
    uint32_t next_id_{};
    std::unordered_map<uint64_t, std::shared_ptr<Jetty>> pending_;

    std::shared_ptr<Jetty> lookup(const ub::JettyPtr& ptr) const {
        auto j = std::dynamic_pointer_cast<Jetty>(ptr);
        return j && j->queue && j->queue->owner == context_ ? j : nullptr;
    }

   public:
    Adapter(ub::DeviceInfo info, std::vector<Rail> rails, Options options)
        : info_(std::move(info)),
          rails_(std::move(rails)),
          options_(std::move(options)) {}

    bool available() const noexcept override {
        return !rails_.empty() && info_.active &&
               !info_.topology_name.empty() && !info_.eid.empty();
    }
    uint32_t nativeApiVersion() const noexcept override {
        return static_cast<uint32_t>(URMA_API_VERSION);
    }
    size_t nativeSegmentDescriptorSize() const noexcept override {
        return sizeof(urma_seg_t);
    }
    Status initialize() override {
        return available() ? Status::OK() : invalid();
    }
    Status shutdown() override { return context_ ? busy() : Status::OK(); }
    Status discoverDevices(std::vector<ub::DeviceInfo>& out) override {
        out = {info_};
        return Status::OK();
    }
    Status openContext(const ub::DeviceInfo& info,
                       const ub::BondingOptions& opts,
                       ub::ContextPtr& out) override {
        if (context_ || info.topology_name != info_.topology_name ||
            opts.transport_mode != ub::TransportMode::kRm)
            return invalid();
        auto ctx = std::make_shared<Context>();
        ctx->info = info_;
        ctx->device = Device::create(rails_, options_);
        if (!ctx->device) return Status::RdmaError("Cannot create RM device");
        out = context_ = std::move(ctx);
        return Status::OK();
    }
    Status closeContext(ub::ContextPtr& ctx) override {
        if (!context_ || ctx != context_) return invalid();
        if (context_.use_count() > 2 || !pending_.empty() ||
            context_->device->close())
            return busy();
        context_->device.reset();
        context_.reset();
        ctx.reset();
        return Status::OK();
    }
    Status createJfc(const ub::ContextPtr& ctx, const ub::JfcOptions& opts,
                     ub::JfcPtr& out) override {
        if (!context_ || ctx != context_ || opts.enable_completion_events)
            return invalid();
        auto q = std::make_shared<Queue>();
        q->owner = context_;
        out = std::move(q);
        return Status::OK();
    }
    Status deleteJfc(ub::JfcPtr& ptr) override {
        auto q = std::dynamic_pointer_cast<Queue>(ptr);
        if (!q || q->owner != context_) return invalid();
        if (!q->ready.empty() || q.use_count() > 2) return busy();
        q->owner.reset();
        ptr.reset();
        return Status::OK();
    }
    Status registerLocalSegment(const ub::ContextPtr& ctx, uint64_t addr,
                                size_t length, const ub::SegmentOptions& opts,
                                ub::LocalSegmentPtr& out) override {
        if (!context_ || ctx != context_ || !addr || !length ||
            length > UINT64_MAX - addr || !accessMask(opts.access))
            return invalid();
        urma_seg_cfg_t cfg{};
        cfg.va = addr;
        cfg.len = length;
        cfg.token_value.token = opts.token;
        cfg.flag.bs.token_policy = URMA_TOKEN_NONE;
        cfg.flag.bs.access = accessMask(opts.access);
        cfg.flag.bs.cacheable =
            opts.cacheable ? URMA_CACHEABLE : URMA_NON_CACHEABLE;
        auto seg = std::make_shared<Segment<ub::LocalSegment>>();
        seg->owner = context_;
        seg->handle = context_->device->registerSegment(
            std::vector<urma_seg_cfg_t>(rails_.size(), cfg));
        if (!seg->handle) return Status::RdmaError("RM registration failed");
        seg->desc.urma_api_version = nativeApiVersion();
        seg->desc.urma_abi_size = nativeSegmentDescriptorSize();
        seg->desc.hex = encode(
            rails_, context_->device->descriptors(seg->handle), kSegmentV1);
        out = std::move(seg);
        return Status::OK();
    }
    Status importRemoteSegment(const ub::ContextPtr& ctx,
                               const ub::SegmentDescriptor& desc,
                               const ub::SegmentOptions& opts,
                               ub::RemoteSegmentPtr& out) override {
        std::vector<urma_seg_t> values;
        if (!context_ || ctx != context_ || !accessMask(opts.access) ||
            opts.access == ub::SEGMENT_ACCESS_LOCAL_ONLY ||
            desc.schema_version != ub::SegmentDescriptor::kSchemaVersion ||
            desc.urma_api_version != nativeApiVersion() ||
            desc.urma_abi_size != nativeSegmentDescriptorSize() ||
            !decode(rails_, desc.hex, kSegmentV1, values))
            return invalid();
        std::vector<RemoteSegment> remote(values.size());
        for (size_t i = 0; i < remote.size(); ++i) {
            auto& r = remote[i];
            r.segment = values[i];
            if (!r.segment.len ||
                r.segment.len > UINT64_MAX - r.segment.ubva.va)
                return invalid();
            r.token.token = opts.token;
            r.flag.bs.access = accessMask(opts.access);
            r.flag.bs.cacheable =
                opts.cacheable ? URMA_CACHEABLE : URMA_NON_CACHEABLE;
            r.flag.bs.mapping = URMA_SEG_NOMAP;
        }
        auto seg = std::make_shared<Segment<ub::RemoteSegment>>();
        seg->owner = context_;
        seg->desc = desc;
        seg->handle = context_->device->importSegment(std::move(remote));
        if (!seg->handle) return Status::RdmaError("RM import failed");
        out = std::move(seg);
        return Status::OK();
    }
    template <class Base>
    Status release(std::shared_ptr<Base>& ptr) {
        auto s = std::dynamic_pointer_cast<Segment<Base>>(ptr);
        if (!s || !s->handle || s->owner != context_) return invalid();
        if (context_->device->releaseSegment(s->handle)) return busy();
        s->handle = nullptr;
        s->owner.reset();
        ptr.reset();
        return Status::OK();
    }
    Status unregisterLocalSegment(ub::LocalSegmentPtr& ptr) override {
        return release(ptr);
    }
    Status unimportRemoteSegment(ub::RemoteSegmentPtr& ptr) override {
        return release(ptr);
    }
    Status createJetty(const ub::ContextPtr& ctx, const ub::JfcPtr& ptr,
                       const ub::JettyOptions&, ub::JettyPtr& out) override {
        std::lock_guard lock(mutex_);
        auto q = std::dynamic_pointer_cast<Queue>(ptr);
        if (!context_ || ctx != context_ || !q || q->owner != context_ ||
            next_id_ == UINT32_MAX)
            return invalid();
        auto j = std::make_shared<Jetty>();
        j->queue = std::move(q);
        j->number = ++next_id_;
        out = std::move(j);
        return Status::OK();
    }
    Status exportJettyContext(const ub::JettyPtr& ptr,
                              std::string& out) override {
        std::lock_guard lock(mutex_);
        if (!lookup(ptr)) return invalid();
        out = encode(rails_, context_->device->jettyIds(), kJettyV1);
        return out.empty() ? invalid() : Status::OK();
    }
    Status bindJetty(const ub::JettyPtr& ptr,
                     const ub::RemoteJettyInfo& remote) override {
        std::lock_guard lock(mutex_);
        auto j = lookup(ptr);
        std::vector<urma_jetty_id_t> ids;
        if (!j || j->target ||
            remote.transport_mode != ub::TransportMode::kRm ||
            !decode(rails_, remote.context, kJettyV1, ids))
            return invalid();
        std::vector<Peer> peers(ids.size());
        for (size_t i = 0; i < ids.size(); ++i) {
            if (!ids[i].id) return invalid();
            peers[i].jetty.type = URMA_JETTY;
            peers[i].jetty.trans_mode = URMA_TM_RM;
            peers[i].jetty.jetty_id = ids[i];
            peers[i].token.token = remote.token;
        }
        j->target = context_->device->importJetty(std::move(peers));
        if (!j->target) return Status::RdmaError("RM target import failed");
        j->stopped = false;
        return Status::OK();
    }
    Status unbindJetty(const ub::JettyPtr& ptr) override {
        std::lock_guard lock(mutex_);
        auto j = lookup(ptr);
        if (!j) return invalid();
        if (j->pending ||
            (j->target && context_->device->unimportJetty(j->target)))
            return busy();
        j->target = nullptr;
        return Status::OK();
    }
    Status resetJetty(const ub::JettyPtr& ptr) override {
        return unbindJetty(ptr);
    }
    Status deleteJetty(ub::JettyPtr& ptr) override {
        std::lock_guard lock(mutex_);
        auto j = lookup(ptr);
        if (!j) return invalid();
        if (j->target || j->pending) return busy();
        j->queue.reset();
        ptr.reset();
        return Status::OK();
    }

    // TENT has already chosen offsets and a completion token. Each accepted
    // WorkRequest maps to exactly one logical WR, even on a multi-rail device.
    Status post(const ub::JettyPtr& ptr,
                const std::vector<ub::WorkRequest>& work,
                size_t& posted) override {
        posted = 0;
        std::lock_guard lock(mutex_);
        auto j = lookup(ptr);
        if (!j || !j->target || j->stopped) return invalid();
        for (const auto& w : work) {
            auto l = std::dynamic_pointer_cast<Segment<ub::LocalSegment>>(
                w.local_segment);
            auto r = std::dynamic_pointer_cast<Segment<ub::RemoteSegment>>(
                w.remote_segment);
            if (!l || !r || l->owner != context_ || r->owner != context_ ||
                !w.length || w.length > UINT32_MAX || !w.token ||
                (w.operation != ub::Operation::READ &&
                 w.operation != ub::Operation::WRITE))
                return invalid();
            uint32_t length = static_cast<uint32_t>(w.length);
            urma_sge_t local{w.local_address, length, l->handle, nullptr};
            urma_sge_t remote{w.remote_address, length, r->handle, nullptr};
            bool read = w.operation == ub::Operation::READ;
            urma_jfs_wr_t wr{}, *bad{};
            wr.opcode = read ? URMA_OPC_READ : URMA_OPC_WRITE;
            wr.rw.src = {read ? &remote : &local, 1};
            wr.rw.dst = {read ? &local : &remote, 1};
            wr.user_ctx = w.token;
            wr.flag.bs.complete_enable = 1;
            wr.tjetty = j->target;
            if (!pending_.emplace(w.token, j).second) return invalid();
            if (context_->device->postJettySendWr(&wr, &bad)) {
                pending_.erase(w.token);
                return Status::RdmaError("RM work request rejected");
            }
            ++j->pending;
            ++posted;
        }
        return Status::OK();
    }

    // A single device fans in the physical CQEs. Deliver each logical
    // completion only to the JFC associated with its originating Jetty.
    Status progress() {
        std::array<urma_cr_t, 32> records{};
        int n = context_->device->pollJfc(records.size(), records.data());
        if (n < 0) return Status::RdmaError("RM poll failed");
        for (int i = 0; i < n; ++i) {
            const auto& cr = records[i];
            auto it = pending_.find(cr.user_ctx);
            if (it == pending_.end()) continue;
            auto& j = *it->second;
            j.queue->ready.push_back({classify(cr.status), int(cr.status),
                                      cr.user_ctx, cr.completion_len, j.id()});
            --j.pending;
            pending_.erase(it);
        }
        return Status::OK();
    }
    Status poll(const ub::JfcPtr& ptr, size_t limit,
                std::vector<ub::Completion>& out) override {
        std::lock_guard lock(mutex_);
        out.clear();
        auto q = std::dynamic_pointer_cast<Queue>(ptr);
        if (!context_ || !q || q->owner != context_ || !limit) return invalid();
        if (q->ready.empty()) {
            auto status = progress();
            if (!status.ok()) return status;
        }
        while (out.size() < limit && !q->ready.empty()) {
            out.push_back(q->ready.front());
            q->ready.pop_front();
        }
        return Status::OK();
    }
    Status quiesceJetty(const ub::JettyPtr& ptr, uint32_t timeout_ms,
                        std::vector<ub::Completion>& out) override {
        out.clear();
        auto deadline = Clock::now() + std::chrono::milliseconds(timeout_ms);
        std::unique_lock lock(mutex_);
        auto j = lookup(ptr);
        if (!j) return invalid();
        j->stopped = true;
        // A failed drain leaves the target and segments pinned. A timeout
        // alone is never evidence that the old DMA has finished.
        while (j->pending) {
            auto status = progress();
            if (!status.ok()) return status;
            if (!j->pending) break;
            if (Clock::now() >= deadline) return busy();
            lock.unlock();
            std::this_thread::sleep_for(std::chrono::microseconds(50));
            lock.lock();
            if (!j->queue) return invalid();
        }
        auto& ready = j->queue->ready;
        for (auto it = ready.begin(); it != ready.end();) {
            if (it->local_jetty_id == j->id()) {
                out.push_back(*it);
                it = ready.erase(it);
            } else
                ++it;
        }
        return Status::OK();
    }
};
}  // namespace

std::shared_ptr<tent::ub::UrmaAdapter> makeTentAdapter(
    tent::ub::DeviceInfo logical, std::vector<Rail> rails, Options options) {
    return std::make_shared<Adapter>(std::move(logical), std::move(rails),
                                     std::move(options));
}
}  // namespace mooncake::ub_reliability
