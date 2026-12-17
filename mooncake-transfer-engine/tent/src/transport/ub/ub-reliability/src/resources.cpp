// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "internal.h"

#include <algorithm>
#include <utility>

namespace mooncake::ub_reliability {

bool Lane::create(size_t count) {
    slots.reserve(count + 1);
    idle = count;
    retired = 0;
    service_edges = false;
    cursor = 0;
    auto* ctx = rail.context.get();
    jfc = urma_create_jfc(ctx, &rail.jfc);
    if (!jfc) return false;
    rail.jfr.jfc = jfc;
    jfr = urma_create_jfr(ctx, &rail.jfr);
    if (!jfr) return false;
    auto& cfg = rail.jetty;
    cfg.flag.bs.share_jfr = 1;
    cfg.shared.jfr = jfr;
    cfg.shared.jfc = jfc;
    cfg.jfs_cfg.jfc = jfc;
    for (size_t i = 0; i <= count; ++i) {
        auto physical = cfg;
        if (i) physical.id = 0;
        auto* jetty = urma_create_jetty(ctx, &physical);
        if (!jetty) return false;
        slots.push_back({jetty});
    }
    return true;
}

void SendSlot::beginFlush() {
    if (!jetty || flushing) return;
    urma_jetty_attr_t attr{};
    attr.mask = JETTY_STATE;
    attr.state = URMA_JETTY_STATE_ERROR;
    flushing = urma_modify_jetty(jetty, &attr) == URMA_SUCCESS;
}

// Only a retired exclusive member or probe uses this fence. Its sole
// owner has already failed. A software flush record cannot prove success.
bool SendSlot::drainSq() {
    if (fenced) return true;
    if (!flushing || !flush_done) return false;
    urma_cr_t record{};
    if (urma_flush_jetty(jetty, 1, &record) != 0) return false;
    fenced = true;
    return true;
}

bool SendSlot::destroyRetired() {
    if (!jetty) return true;
    beginFlush();
    if (outstanding || !flushing || !drainSq()) return false;
    if (!reset) {
        urma_jetty_attr_t attr{};
        attr.mask = JETTY_STATE;
        attr.state = URMA_JETTY_STATE_RESET;
        if (urma_modify_jetty(jetty, &attr)) return false;
        reset = true;
    }
    if (urma_delete_jetty(jetty)) return false;
    jetty = nullptr;
    return true;
}

void Lane::marker(const urma_cr_t& cr) {
    if (cr.status != URMA_CR_WR_FLUSH_ERR_DONE || cr.flag.bs.s_r) return;
    for (auto& slot : slots)
        if (slot.jetty && slot.flushing &&
            slot.jetty->jetty_id.id == cr.local_id)
            slot.flush_done = true;
}

void Lane::flush() {
    for (auto& slot : slots)
        if (slot.outstanding) slot.beginFlush();
    if (receives && !rx_error) {
        urma_jfr_attr_t attr{};
        attr.mask = JFR_STATE;
        attr.state = URMA_JFR_STATE_ERROR;
        rx_error = urma_modify_jfr(jfr, &attr) == URMA_SUCCESS;
    }
}

int Lane::release() {
    // Release runs only with no business or probe WR remaining. There is
    // no external poller to consume the final retirement markers here.
    if (sends || receives) return EBUSY;
    bool pending_flush = false;
    for (auto& slot : slots) {
        if (!slot.retired || !slot.jetty || slot.fenced) continue;
        slot.beginFlush();
        pending_flush = true;
    }
    if (pending_flush) {
        urma_cr_t records[32]{};
        int n = urma_poll_jfc(jfc, 32, records);
        for (int i = 0; i < n; ++i) marker(records[i]);
    }
    while (!slots.empty()) {
        if (slots.back().retired && !slots.back().destroyRetired())
            return EBUSY;
        if (slots.back().jetty && urma_delete_jetty(slots.back().jetty))
            return EBUSY;
        slots.pop_back();
    }
    if (jfr && urma_delete_jfr(jfr)) return EBUSY;
    jfr = nullptr;
    if (jfc && urma_delete_jfc(jfc)) return EBUSY;
    jfc = nullptr;
    return 0;
}

int Device::Impl::release() {
    for (auto& lane : lanes) {
        if (lane.probe && lane.probe->release()) return EBUSY;
        if (lane.release()) return EBUSY;
    }
    for (auto& [key, target] : targets)
        if (target->release()) return EBUSY;
    for (auto& [key, seg] : segments)
        if (seg->release()) return EBUSY;
    targets.clear();
    segments.clear();
    lanes.clear();
    closed = true;
    return 0;
}

Device::Device(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

std::unique_ptr<Device> Device::create(std::vector<Rail> rails,
                                       Options options) {
    if (rails.empty() || !options.logical_id ||
        (options.pool_enabled && !options.send_jettys_per_rail))
        return {};
    if (options.probe_interval.count() < 0 ||
        options.probe_timeout.count() <= 0 ||
        options.probe_backoff_max < options.probe_interval ||
        options.refill_interval.count() < 0)
        return {};
    auto impl = std::make_unique<Impl>();
    impl->options = std::move(options);
    impl->lanes.reserve(rails.size());
    for (auto& rail : rails) {
        if (!rail.context || !rail.id || !rail.jfc.depth || !rail.jfr.depth ||
            !rail.jetty.jfs_cfg.depth || rail.jetty.jetty_grp ||
            rail.jfr.trans_mode != URMA_TM_RM ||
            rail.jetty.jfs_cfg.trans_mode != URMA_TM_RM ||
            !impl->engine.publishPath(
                {rail.id, 1, 1, true, PathHealth::kEligible})) {
            impl->release();
            return {};
        }
        impl->lanes.emplace_back();
        impl->lanes.back().rail = std::move(rail);
        auto& lane = impl->lanes.back();
        if (impl->options.native_probe)
            lane.probe = std::make_unique<ProbeChannel>();
        const auto members =
            impl->options.pool_enabled ? impl->options.send_jettys_per_rail : 0;
        impl->send_capacity +=
            members ? members : lane.rail.jetty.jfs_cfg.depth;
        if (!lane.create(members) ||
            (lane.probe && !lane.probe->init(lane.rail))) {
            impl->release();
            return {};
        }
    }
    const auto initial = impl->selectPath(false);
    if (!initial) {
        impl->release();
        return {};
    }
    impl->active = *initial;
    return std::unique_ptr<Device>(new Device(std::move(impl)));
}

std::vector<urma_jetty_id_t> Device::jettyIds() const {
    std::lock_guard guard(impl_->lock);
    std::vector<urma_jetty_id_t> ids;
    if (!impl_->stopping)
        for (auto& lane : impl_->lanes) {
            if (lane.slots.empty()) return {};
            ids.push_back(lane.slots.front().jetty->jetty_id);
        }
    return ids;
}

namespace {
// Record ownership before the first native allocation. A failed cleanup is
// retained for close() to retry and never exposed as a usable handle.
template <class Table, class Destroy, class Create>
auto acquire(Table& table, size_t count, Destroy destroy, Create create) ->
    typename Table::key_type {
    using Entry = typename Table::mapped_type::element_type;
    auto entry = std::make_shared<Entry>();
    entry->destroy = destroy;
    entry->physical.reserve(count);
    auto key = &entry->logical;
    table.emplace(key, entry);
    for (size_t i = 0; i < count; ++i) {
        auto* handle = create(i);
        if (!handle) {
            if (!entry->release()) table.erase(key);
            return nullptr;
        }
        entry->physical.push_back(handle);
    }
    return key;
}

template <class Table>
int drop(Table& table, typename Table::key_type key) {
    auto it = table.find(key);
    if (it == table.end()) return EINVAL;
    if (it->second.use_count() != 1) return EBUSY;
    int rc = it->second->release();
    if (!rc) table.erase(it);
    return rc;
}
}  // namespace

urma_target_jetty_t* Device::importJetty(std::vector<Peer> peers) {
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping || peers.size() != impl_->lanes.size()) return nullptr;
    if (impl_->options.native_probe) {
        for (const auto& peer : peers)
            if (!peer.probe_segment.ubva.va || peer.probe_segment.len < 1)
                return nullptr;
    }
    auto* handle =
        acquire(impl_->targets, peers.size(), urma_unimport_jetty,
                [&](size_t i) -> urma_target_jetty_t* {
                    auto& peer = peers[i];
                    if (peer.jetty.type != URMA_JETTY ||
                        peer.jetty.trans_mode != URMA_TM_RM)
                        return nullptr;
                    return urma_import_jetty(impl_->lanes[i].rail.context.get(),
                                             &peer.jetty, &peer.token);
                });
    if (handle) {
        auto& target = *impl_->targets.at(handle);
        for (size_t i = 0; i < peers.size(); ++i)
            target.edges.push_back(impl_->lanes[i].edgeFor(peers[i]));
        handle->id = peers.front().jetty.jetty_id;
        handle->trans_mode = URMA_TM_RM;
        handle->type = URMA_JETTY;
    }
    return handle;
}

int Device::unimportJetty(urma_target_jetty_t* target) {
    std::lock_guard guard(impl_->lock);
    int rc = drop(impl_->targets, target);
    if (!rc)
        for (auto& lane : impl_->lanes) lane.service_edges = true;
    return rc;
}

urma_target_seg_t* Device::registerSegment(
    std::vector<urma_seg_cfg_t> configs) {
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping || configs.size() != impl_->lanes.size())
        return nullptr;
    auto* handle = acquire(impl_->segments, configs.size(), urma_unregister_seg,
                           [&](size_t i) -> urma_target_seg_t* {
                               auto& cfg = configs[i];
                               if (!cfg.len || cfg.va != configs.front().va ||
                                   cfg.len != configs.front().len)
                                   return nullptr;
                               return urma_register_seg(
                                   impl_->lanes[i].rail.context.get(), &cfg);
                           });
    if (handle) handle->seg = impl_->segments.at(handle)->physical.front()->seg;
    return handle;
}

std::vector<urma_seg_t> Device::descriptors(urma_target_seg_t* local) const {
    std::lock_guard guard(impl_->lock);
    std::vector<urma_seg_t> out;
    auto it = impl_->segments.find(local);
    if (it != impl_->segments.end() && !it->second->closing &&
        it->second->destroy == urma_unregister_seg) {
        for (auto* seg : it->second->physical) out.push_back(seg->seg);
    }
    return out;
}

urma_target_seg_t* Device::importSegment(std::vector<RemoteSegment> remote) {
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping || remote.size() != impl_->lanes.size()) return nullptr;
    auto* handle = acquire(
        impl_->segments, remote.size(), urma_unimport_seg,
        [&](size_t i) -> urma_target_seg_t* {
            auto& r = remote[i];
            if (!r.segment.len || r.segment.len != remote.front().segment.len)
                return nullptr;
            return urma_import_seg(impl_->lanes[i].rail.context.get(),
                                   &r.segment, &r.token, r.address, r.flag);
        });
    if (handle) handle->seg = remote.front().segment;
    return handle;
}

int Device::releaseSegment(urma_target_seg_t* segment) {
    std::lock_guard guard(impl_->lock);
    return drop(impl_->segments, segment);
}

}  // namespace mooncake::ub_reliability
