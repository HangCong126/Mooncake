// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ub/workers.h"
#include "tent/transport/ub/workers_internal.h"
#include "tent/transport/ub/endpoint.h"
#include "tent/transport/ub/jetty_lane_service.h"

#include <array>
#include <limits>
#include <span>

namespace mooncake::tent::ub {
namespace {

uint64_t deadlineAfter(uint64_t now_ns, uint64_t timeout_ns) {
    return timeout_ns > std::numeric_limits<uint64_t>::max() - now_ns
               ? std::numeric_limits<uint64_t>::max()
               : now_ns + timeout_ns;
}
constexpr uint64_t kTimedDeferNs = 10'000'000ULL;
}  // namespace

Status UbWorkers::routeTransfer(const PendingSlice& pending, Route& route,
                                std::shared_ptr<UbEndpoint>& endpoint,
                                UbPostPath& path, QuotaReservation& reservation,
                                DeferPlan& plan, UbPathVersion& path_version,
                                bool& table_only) {
    const auto& table = route.metadata->ready_paths;
    const uint64_t endpoint_epoch =
        ready_path_epoch_.load(std::memory_order_acquire);
    const uint64_t peer_endpoint_epoch =
        route.metadata->peer_ready_epoch->load(std::memory_order_acquire);
    const uint64_t health_epoch =
        probe_manager_ ? probe_manager_->routingEpoch() : 0;
    const uint64_t now = steadyNowNs();
    const auto length = pending.slice->spec().length;
    const auto publication_revision =
        route.adjacency_snapshot
            ? route.adjacency_snapshot->publication_revision
            : 0;
    const auto graph =
        table->find(route.local_location, pending.device_mask,
                    pending.target_id, endpoint_epoch, health_epoch, now,
                    publication_revision, peer_endpoint_epoch);
    if (graph && !route.adjacency().peer_eid_unmatched) {
        const auto inspect = [&](size_t begin, size_t count,
                                 ub_reliability::core::PathFacts* out) {
            constexpr auto batch = ub_reliability::core::PathRouter::kBatch;
            std::array<UbPostPath, batch> paths;
            std::array<QuotaAvailability, batch> capacity;
            std::array<double, batch> bandwidth;
            for (size_t i = 0; i < count; ++i) {
                const auto& edge = graph->edges[begin + i];
                paths[i] = edge.path;
                auto& facts = out[i];
                const auto owner = edge.endpoint.lock();
                facts.stale =
                    !owner || !owner->ready() || !owner->context()->active();
                if (facts.stale) continue;

                const auto& key = edge.probe_key;
                facts.reachable =
                    !route.adjacency().enforced ||
                    (!param_error_edges_.invalid(key) &&
                     route.adjacency().check(edge.path.local_topology_id,
                                             edge.path.remote_device_id) ==
                         AdjacencyDecision::kAllowed);
                if (!facts.reachable) {
                    facts.stale = true;
                    continue;
                }
                UbPathLoad load{};
                const auto state =
                    path_registry_->readReadyLoad(edge.version, load);
                facts.stale = state == UbPathReadResult::kStale;
                facts.healthy =
                    state == UbPathReadResult::kReady &&
                    (!probe_manager_ ||
                     (key.valid()
                          ? probe_manager_->businessPathUsable(key)
                          : probe_manager_->businessPathUsable(edge.path)));
                const auto pool = owner->context()->pooledSendPool();
                facts.leaseable =
                    !pool || pool->mayLease(edge.version.key.pool);
                facts.ordinal = edge.rail_index;
                facts.period = edge.rail_count;
                facts.score = UbPathSelectionScore{
                    .topology_rank = edge.topology_rank,
                    .path_inflight_wrs = load.path_wrs,
                    .path_inflight_bytes = load.path_bytes,
                    .local_topology_id = edge.path.local_topology_id,
                    .remote_device_id = edge.path.remote_device_id,
                    .target_inflight_wrs = load.target_wrs,
                    .target_inflight_bytes = load.target_bytes};
            }
            quota_->readAvailability(std::span(paths).first(count), length,
                                     std::span(capacity).first(count));
            rail_monitor_->readBandwidth(std::span(paths).first(count), now,
                                         std::span(bandwidth).first(count));
            for (size_t i = 0; i < count; ++i) {
                auto& score = out[i].score;
                score.quota_available = capacity[i].can_acquire;
                score.normalized_inflight = capacity[i].normalized_inflight;
                score.normalized_quota_wrs =
                    capacity[i].normalized_outstanding_wrs;
                score.has_bandwidth_sample = bandwidth[i] >= 0.0;
                score.ewma_bandwidth_bytes_per_second = bandwidth[i];
            }
        };
        bool expired = false;
        const auto decision = ub_reliability::core::PathRouter::select(
            graph->edges.size(), pending.slice->snapshot().retry_count, inspect,
            [&](size_t index) {
                const auto& edge = graph->edges[index];
                auto owner = edge.endpoint.lock();
                if (!owner || !owner->ready() || !owner->context()->active()) {
                    expired = true;
                    return false;
                }
                auto ticket = quota_->tryAcquire(edge.path, length);
                if (!ticket) return false;
                endpoint = std::move(owner);
                reservation = *ticket;
                return true;
            });
        if (decision.stale || expired) table->invalidate(graph);
        if (decision.index) {
            const auto& edge = graph->edges[*decision.index];
            path = edge.path;
            path_version = edge.version;
            ready_path_selections_.fetch_add(1, std::memory_order_relaxed);
            table_only = true;
            return Status::OK();
        }
        using ub_reliability::core::Blocked;
        if (!expired && !decision.stale && decision.blocked != Blocked::kNone) {
            plan.reason = decision.blocked == Blocked::kQuota
                              ? DeferReason::kQuota
                          : decision.blocked == Blocked::kPool
                              ? DeferReason::kPoolIdle
                              : DeferReason::kPathUnavailable;
            plan.expire_ns = deadlineAfter(now, kTimedDeferNs);
            table_only = true;
            return Status::TooManyRequests(
                "reliable_dev paths are temporarily unavailable");
        }
    }

    ReliableRoute prepared;
    auto status = resolveRoute(pending, route, endpoint, path, reservation,
                               &plan, &path_version, &prepared);
    if (!prepared.edges.empty()) {
        prepared.locality = route.local_location;
        prepared.device_mask = pending.device_mask;
        prepared.peer = pending.target_id;
        prepared.endpoint_epoch = endpoint_epoch;
        prepared.peer_endpoint_epoch = peer_endpoint_epoch;
        prepared.health_epoch = health_epoch;
        prepared.publication_revision = publication_revision;
        table->publish(std::make_shared<ReliableRoute>(std::move(prepared)));
        ready_path_builds_.fetch_add(1, std::memory_order_relaxed);
    }
    return status;
}

std::shared_ptr<SendJettyPool> UbWorkers::pooledPoolFor(
    const std::shared_ptr<UbEndpoint>& endpoint) const {
    if (!endpoint) return nullptr;
    const auto& context = endpoint->context();
    return context ? context->pooledSendPool() : nullptr;
}

bool UbWorkers::poolCandidateUsable(
    const std::shared_ptr<UbEndpoint>& endpoint) const {
    const auto pool = pooledPoolFor(endpoint);
    // Not pooled: the legacy path has no pool resource to pre-filter.
    return !pool || pool->mayLease(poolKeyFor(endpoint));
}

PoolKey UbWorkers::poolKeyFor(const std::shared_ptr<UbEndpoint>& endpoint) {
    if (!endpoint) return PoolKey{};
    uint64_t context_incarnation = 0;
    if (const auto& context = endpoint->context()) {
        context_incarnation = context->incarnation();
    }
    const auto& options = endpoint->jettyOptions();
    // JettyOptions carries "is this RM?" in two spellings and a caller is
    // allowed to set only one of them, so the key must be derived from the same
    // predicate the adapter uses for the native decision (urma_adapter.h
    // isReliableMessage/nativeTransportMode). Reading transport_mode directly
    // made a trans_mode-only caller lease from an RC bucket while createJetty
    // built an RM Jetty, so pre-fill and business traffic could never meet.
    // S2-1: the single shared constructor keeps the install-time pre-fill key
    // and the business/Poller lease key identical by construction.
    return makePoolKey(context_incarnation,
                       nativeTransportMode(isReliableMessage(options)),
                       options.priority);
}

UbWorkers::ClaimDecision UbWorkers::claimPost(
    const std::shared_ptr<SendJettyPool>& pool, const PoolKey& pool_key,
    const AttemptKey& attempt, const LeaseWithCredit& leased,
    const UbPostPath& path, const ProbePathKey& probe_key,
    uint64_t fault_epoch_snapshot) {
    // The PLM fault epoch compared here is part of the claim *decision*, not an
    // observation: a path isolated after the pre-lease snapshot must reject
    // this attempt (the caller rolls back and re-plans).
    // `post_on_isolated_path_` only observes the inherent window between this
    // claim and the native post call; it is not the isolation check itself.
    //
    // W3g R-1. Two independent inputs decide whether the WR may be posted:
    //   1. the pool's synchronized verdict (stopping / member / generation /
    //      error epoch), authoritative for the leased resource;
    //   2. the PLM fault-epoch scalar compared against the pre-lease sample,
    //      which stays a separate read because the pool must not call the PLM
    //      while holding its lock (W3g D-4).
    // Both are lock-free from this thread's perspective and allocation-free;
    // this runs between the last rollback point and the native post.
    std::optional<uint64_t> current_epoch;
    if (probe_manager_ != nullptr) {
        current_epoch = probe_key.valid()
                            ? probe_manager_->businessFaultEpoch(probe_key)
                            : probe_manager_->businessFaultEpoch(path);
    }
    if (!params_.claim.enabled) {
        // D-9 rollback lever: the pre-W3g recheck only. Counted so a config
        // accidentally left off is visible in the periodic summary.
        claim_disabled_.fetch_add(1, std::memory_order_relaxed);
    }
    const LaneClaimResult evaluated = evaluateJettyLaneClaim(
        pool, pool_key, attempt, leased, fault_epoch_snapshot, current_epoch,
        params_.claim.enabled);
    ClaimDecision decision;
    decision.closed = evaluated.closed;
    decision.path_epoch_changed = evaluated.path_epoch_changed;
    return decision;
}

}  // namespace mooncake::tent::ub
