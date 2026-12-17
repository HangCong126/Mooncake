// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "install.h"
#include <mutex>

#if defined(TENT_HAS_REAL_URMA) && TENT_HAS_REAL_URMA
#include "adapter.h"
#include <glog/logging.h>
#endif

namespace mooncake::tent::ub {
#if defined(TENT_HAS_REAL_URMA) && TENT_HAS_REAL_URMA
// One advertised target per physical rail. All pooled adapters in this
// process share the limit, including partially installed adapters.
struct ReliabilityBinding::TargetReservation {
    inline static std::mutex lock;
    inline static size_t limit{}, used{};
    size_t count{};

    Status acquire(const InstallPlan& plan) {
        std::lock_guard guard(lock);
        if (used && plan.max_targets != limit)
            return Status::InvalidArgument(
                "Inconsistent max_target_jetties_per_node across active UB "
                "transports");
        if (used + plan.selected.size() > plan.max_targets)
            return Status::InvalidArgument(
                "UB max_target_jetties_per_node exhausted");
        limit = plan.max_targets;
        count = plan.selected.size();
        used += count;
        return Status::OK();
    }

    ~TargetReservation() {
        std::lock_guard guard(lock);
        used -= count;
    }
};

// Aliases the provider's owning ContextPtr. Keep all native types inside
// this bridge and the provider implementation.
std::shared_ptr<urma_context_t> borrowRmContext(const ContextPtr&);

namespace {
ub_reliability::Rail makeRail(uint32_t id, const ContextPtr& ctx) {
    ub_reliability::Rail r;
    r.id = id;
    r.context = borrowRmContext(ctx);
    const auto& caps = ctx->deviceInfo().capabilities;
    const JfcOptions cq;
    const JettyOptions tx;
    r.jfc.depth = std::min(cq.depth, caps.max_jfc_depth);
    r.jfr.depth = std::min(cq.receiver_depth, caps.max_jfr_depth);
    r.jfr.trans_mode = URMA_TM_RM;
    r.jfr.token_value.token = cq.token;
    r.jfr.min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER;
    r.jfr.max_sge = 1;
    auto& sq = r.jetty.jfs_cfg;
    sq.trans_mode = URMA_TM_RM;
    sq.max_sge = sq.max_rsge = 1;
    sq.depth = std::min(tx.depth, caps.max_jetty_depth);
    sq.priority = tx.priority;
    sq.rnr_retry = tx.rnr_retry;
    sq.err_timeout = tx.error_timeout;
    return r;
}
}  // namespace
#endif

Status ReliabilityBinding::install(const Config& config, UbParams& params,
                                   const std::set<std::string>& topology,
                                   std::vector<DeviceInfo>& snapshot,
                                   std::shared_ptr<UrmaAdapter>& adapter) {
    InstallPlan plan;
    CHECK_STATUS(planInstallation(config, params, snapshot, topology, plan));
    if (!plan.reliable()) {
        if (plan.physical_only) snapshot = std::move(plan.selected);
        return Status::OK();
    }
#if defined(TENT_HAS_REAL_URMA) && TENT_HAS_REAL_URMA
    if (plan.pool) {
        targets = std::make_shared<TargetReservation>();
        CHECK_STATUS(targets->acquire(plan));
    }
    std::vector<ub_reliability::Rail> rails;
    physical.reserve(plan.selected.size());
    for (const auto& d : plan.selected) {
        physical.emplace_back();
        CHECK_STATUS(adapter->openContext(d, params.bonding, physical.back()));
        const auto& ctx = physical.back();
        if (!ctx || !ctx->valid() || !ctx->deviceInfo().active ||
            ctx->deviceInfo().native_device_name != d.native_device_name ||
            ctx->deviceInfo().eid != d.eid ||
            ctx->deviceInfo().eid_index != d.eid_index ||
            ctx->deviceInfo().native_device_path != d.native_device_path ||
            ctx->deviceInfo().capabilities.transport_modes !=
                d.capabilities.transport_modes)
            return Status::DeviceNotFound(
                "Physical RM port changed during installation: " +
                d.topology_name);
        auto rail = makeRail(rails.size() + 1, ctx);
        if (!rail.context)
            return Status::InvalidArgument(
                "Expected native physical RM Context");
        rails.push_back(std::move(rail));
    }
    // Anchor the logical NIC at a real topology entry already visible to
    // TENT. Only this context is advertised; physical ports stay private.
    auto logical = plan.selected.front();
    logical.native_device_name = "reliable_dev";
    ub_reliability::Options options;
    options.pool_enabled = plan.pool;
    options.send_jettys_per_rail = plan.members;
    options.native_probe = plan.probe;
    options.send_timeout = std::chrono::milliseconds(params.slice_timeout_ms);
    options.probe_interval = std::chrono::milliseconds(plan.interval_ms);
    options.probe_timeout = std::chrono::milliseconds(plan.timeout_ms);
    options.probe_backoff_max = std::chrono::milliseconds(plan.backoff_ms);
    options.probe_retire_interval = plan.retire_interval;
    options.refill_interval = std::chrono::milliseconds(plan.refill_ms);
    std::vector<std::vector<std::string>> adjacent;
    for (const auto& port : plan.ports) adjacent.push_back(port.remote_eids);
    auto next = ub_reliability::makeTentAdapter(logical, std::move(rails),
                                                options, std::move(adjacent));
    CHECK_STATUS(next->initialize());
    provider = std::move(adapter);
    adapter = std::move(next);
    params.device_filter = {logical.topology_name};
    snapshot = {logical};
    LOG(INFO) << "UB reliable_dev physical_ports=" << physical.size()
              << " jetty_pool=" << plan.pool << " probe=" << plan.probe;
    return Status::OK();
#else
    return Status::NotImplemented(
        "UB reliability requires the native URMA provider with Jetty drain "
        "support");
#endif
}

Status ReliabilityBinding::release(std::shared_ptr<UrmaAdapter>& adapter) {
    if (provider) {
        CHECK_STATUS(adapter->shutdown());
        adapter = std::move(provider);
    }
    while (!physical.empty()) {
        if (physical.back())
            CHECK_STATUS(adapter->closeContext(physical.back()));
        physical.pop_back();
    }
    targets.reset();
    return adapter->shutdown();
}
}  // namespace mooncake::tent::ub
