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
std::shared_ptr<urma_context_t> borrowRmContext(const ContextPtr&, uint32_t&);

namespace {
ub_reliability::Rail makeRail(uint32_t id, const ContextPtr& ctx) {
    ub_reliability::Rail r;
    r.id = id;
    uint32_t priority{};
    r.context = borrowRmContext(ctx, priority);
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
    sq.max_sge = 1;
    sq.max_rsge = 0;
    sq.depth = std::min(tx.depth, caps.max_jetty_depth);
    sq.priority = priority;
    sq.rnr_retry = tx.rnr_retry;
    sq.err_timeout = 0;
    return r;
}
}  // namespace
#endif

Status ReliabilityBinding::install(const Config& config, UbParams& params,
                                   const std::set<std::string>& topology,
                                   std::vector<DeviceInfo>& snapshot,
                                   std::shared_ptr<UrmaAdapter>& adapter) {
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
    DeviceInfo logical;

    std::map<std::string, uint32_t> groups;
    physical.reserve(plan.selected.size());
    for (const auto& d : plan.selected) {
        physical.emplace_back();
        auto opened = adapter->openContext(d, params.bonding, physical.back());
        if (!opened.ok()) {
            if (!plan.ports.empty() || physical.back()) return opened;
            physical.pop_back();
            LOG(WARNING) << "Disable UB device " << d.topology_name << ": "
                         << opened.ToString();
            continue;
        }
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
        rail.device_group =
            groups.emplace(d.native_device_path, groups.size()).first->second;
        if (rails.empty()) logical = d;
        // Publish the most restrictive nonzero native limits. TENT alone
        // owns the slice size and splitting policy.
        auto include_limit = [](uint32_t& limit, uint32_t n) {
            if (n && (!limit || n < limit)) limit = n;
        };
        const auto& caps = ctx->deviceInfo().capabilities;
        include_limit(logical.capabilities.max_read_size, caps.max_read_size);
        include_limit(logical.capabilities.max_write_size, caps.max_write_size);
        if (plan.probe && !plan.probe_filter.empty()) {
            rail.probe_enabled =
                std::any_of(plan.probe_filter.begin(), plan.probe_filter.end(),
                            [&](const auto& name) {
                                return name == d.native_device_name ||
                                       name == d.topology_name ||
                                       name == d.native_device_name + ":eid" +
                                                   std::to_string(d.eid_index);
                            });
        }
        if (plan.verbose &&
            (!plan.dump_limit || rails.size() < plan.dump_limit))
            LOG(INFO) << "UB physical port " << d.topology_name
                      << " eid=" << d.eid;
        params.physical_names.push_back(d.topology_name);
        rails.push_back(std::move(rail));
    }
    // Anchor the logical NIC at a real topology entry already visible to
    // TENT. Only this context is advertised; physical ports stay private.
    if (rails.empty())
        return Status::DeviceNotFound("No physical RM Context opened");
    // TENT queues are logical fan-in views. Native JFC counts are checked
    // per physical device in selectPorts, never against the first NIC again.
    logical.capabilities.max_jfc = 0;
    params.reliable_device = true;
    if (!plan.pool) params.task_max_inflight_attempts = 0;
    logical.native_device_name = "reliable_dev";
    ub_reliability::Options options;
    options.pool_enabled = plan.pool;
    options.require_same_eid_scope = plan.require_scope;
    options.native_descriptors = true;
    options.jfc_reserve = plan.pool ? plan.credit_reserve : 0;
    options.probe_depth = plan.probe_depth;
    options.source_page_size = plan.source_page_size;
    options.refill_extra = plan.refill_extra;
    options.replacement_reserve = plan.replacement_reserve;
    options.drain_batch = plan.drain_batch;
    options.refill_backoff_max = std::chrono::milliseconds(plan.cooldown_ms);
    options.stop_timeout = std::chrono::milliseconds(plan.stop_ms);
    options.claim = plan.claim;
    options.require_peer_ports = plan.require_peer_ports;
    options.post_rejection_cap = plan.post_rejection_cap;
    options.peer_budget = plan.peer_budget;
    options.background_maintenance = true;
    options.quarantine_budget = plan.quarantine_budget;
    options.tombstone_budget = plan.tombstone_budget;
    options.send_jettys_per_rail = plan.members;
    options.native_probe = plan.probe;
    options.send_timeout = std::chrono::milliseconds(params.slice_timeout_ms);
    options.probe_interval = std::chrono::milliseconds(plan.interval_ms);
    options.probe_timeout = std::chrono::milliseconds(plan.timeout_ms);
    options.probe_backoff_max = std::chrono::milliseconds(plan.backoff_ms);
    options.probe_retire_interval = plan.retire_interval;
    options.refill_interval = std::chrono::milliseconds(plan.refill_ms);
    auto next = ub_reliability::makeTentAdapter(
        logical, std::move(rails), options, {},
        plan.enforce_adjacency ? plan.graphs
                               : std::vector<InstallPlan::PeerGraph>{});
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
