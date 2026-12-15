// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Internal data-path state shared by UbWorkers and its TENT pooled adapter
// (tent/src/transport/ub/pooled/). These are the owner-side records the
// TENT adapter reads and releases; the host-neutral reliability contract lives
// in pooled_host_api.h and must never include this header.

#ifndef TENT_TRANSPORT_UB_WORKERS_INTERNAL_H_
#define TENT_TRANSPORT_UB_WORKERS_INTERNAL_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "ub_reliability/completion_record.h"
#include "ub_reliability/workers.h"

#include "ub_reliability/types.h"

namespace mooncake::tent::ub {

struct UbWorkers::ReadyPath {
    std::weak_ptr<UbEndpoint> endpoint;
    UbPostPath path;
    UbPathVersion version;
    ProbePathKey probe_key;
    size_t topology_rank;
    size_t rail_index;
    size_t rail_count;
};

struct UbWorkers::ReliableRoute
    : ub_reliability::ReadyPaths<ReadyPath>::Graph {};

struct UbWorkers::RouteMetadata {
    struct AdjacencySnapshot {
        uint64_t publication_revision;
        AdjacencyView view;
    };

    UbBufferMetadata buffer;
    mutable std::atomic<std::shared_ptr<const AdjacencySnapshot>> adjacency;
    uint64_t probe_peer_id{LOCAL_SEGMENT_ID};
    std::unordered_map<NicId, std::string> remote_eids;
    std::vector<NicId> remote_devices;
    std::unique_ptr<ub_reliability::ReadyPaths<ReadyPath>> ready_paths;
    // All buffer and locality graphs for one peer share its endpoint epoch.
    std::shared_ptr<const std::atomic<uint64_t>> peer_ready_epoch;
};

struct UbWorkers::Route {
    SegmentDescRef pin;
    BufferDesc* remote_buffer{nullptr};
    // Shared only while the immutable segment snapshot is pinned.
    std::shared_ptr<const RouteMetadata> metadata;
    // Match the declared port inventory once per remote snapshot and peer
    // publication. Each slice holds the immutable view while selecting a path.
    std::shared_ptr<const RouteMetadata::AdjacencySnapshot> adjacency_snapshot;
    const AdjacencyView& adjacency() const {
        static const AdjacencyView unrestricted;
        return adjacency_snapshot ? adjacency_snapshot->view : unrestricted;
    }
    // Synthetic peer id for the probe graph; peer not declared when zero.
    uint64_t probe_peer_id{LOCAL_SEGMENT_ID};
    // Local buffer location, resolved once per slice. A buffer whose
    // registration resolved to one concrete location makes this a cached
    // string, so the posting path issues no NUMA probe per slice.
    std::string local_location{kWildcardLocation};
};

// Owner-side half of a completion record (design §5.3). The shared kernel
// holds identity and one-shot facts; everything below belongs to the business
// data path and never leaks into the gate.
struct UbWorkers::BusinessRecord {
    CompletionRecord core;
    PendingSlice pending;
    // Full business identity: slice settlement needs it, and the gate's
    // attempt_key is only an observability/claiming scalar.
    UbAttemptToken attempt;
    UbPostPath path;
    ProbePathKey probe_key;
    std::shared_ptr<UbEndpoint> endpoint;
    LocalSegmentPtr local_segment;
    RemoteSegmentPtr remote_segment;
    QuotaReservation quota;
    uint64_t posted_ns{0};
    uint64_t deadline_ns{0};
    // F6c: the deadline above came from Request::deadline_ns (it was earlier
    // than posted + slice_timeout), so the fence is executing the request
    // deadline rather than a WR budget overrun.
    bool deadline_from_request{false};

    // ---- W3 pooled ownership (design §5.1) --------------------------------
    // nullptr means the W2 legacy path: nothing below is touched, and the
    // member-return code never runs (D-2 mode gate).
    std::shared_ptr<SendJettyPool> pool;
    // Handed over exactly once to returnOnce()/retireFaulted() from the
    // settlement path. A lease still valid at destruction is a responsibility
    // leak and the pool quarantines the member (diagnostic, not a release
    // path).
    SliceJettyLease lease;
    // Identity of the leased member for the lane-scoped drain query. The lease
    // itself is handed over on the finalize path, so the lane is snapshotted
    // here while the lease is still valid.
    PoolLaneKey pooled_lane{};
    // S1-1: immutable identity snapshot of the leased member, saved before
    // the record is published. The timeout scan uses it to start the
    // two-phase retirement (beginAsyncRetire) without touching the lease,
    // which the completion path may hand over concurrently.
    PooledLeaseIdentity pooled_identity{};
    // Context incarnation of the leased member. The lane ledger spans all
    // Contexts, so pooled_lane.lane_generation alone is ambiguous (INV-ID-3).
    uint64_t context_incarnation{0};
    size_t credit_jfc_index{0};
    uint64_t credit_token{0};
    // The claim anchor: snapshotted before the lease, compared after it, and
    // written into core.fault_epoch so business evidence is generation-mapped
    // (design §5.1/§10.4).
    uint64_t fault_epoch_snapshot{0};
    // True while this record owns one task-level K slot (D-6).
    bool attempt_slot_held{false};
    // C04: the path-registry load charge this WR holds. Move-only and released
    // on destruction, i.e. at the same point as the quota release in
    // onOwners(). Invalid on RC / unpooled RM, where PathLoadLedger is used.
    UbPathLoadCharge path_charge;

    // ---- Pooled reliability core integration --------------------------------
    // Non-zero only for attempts owned by ub_reliability::PooledReliability.
    // The core token is distinct from the native completion token above; the
    // TENT adapter keeps the two namespaces separate so a core token can never
    // alias a legacy or probe token.
    uint64_t pooled_core_token{0};
    // Keeps the TentPooledPlane attempt context alive while the record owns
    // the lease.
    std::shared_ptr<void> pooled_host_attempt;
    // Evidence bookkeeping the host keeps next to the core's attempt table:
    // whether a real completion was observed, whether the deadline scan
    // marked this attempt as timed out, and the one-shot flags the old gate
    // used to count.
    std::atomic<bool> pooled_terminal_seen{false};
    std::atomic<bool> pooled_timeout_marked{false};
    std::atomic<bool> pooled_notaccepted_conflict{false};
    std::atomic<bool> pooled_fault_reported{false};
    std::atomic<bool> pooled_settled{false};
};

}  // namespace mooncake::tent::ub

#endif  // TENT_TRANSPORT_UB_WORKERS_INTERNAL_H_
