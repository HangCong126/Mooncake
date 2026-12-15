// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// TENT host adapter for the host-neutral pooled reliability core
// (ub_reliability::PooledReliability).
//
// Layering contract:
//   * the portable core (pooled_host_api.h) owns path eligibility/ranking,
//     attempt registration, post ordering, completion evidence aggregation,
//     fence decisions and lease settlement verdicts. It has no TENT types;
//   * this adapter owns every TENT concept: ready-path publication, quota /
//     outstanding / K-slot / pool lease acquisition, PLM epoch claim, native
//     WR post, completion dispatch into the core, asynchronous jetty drain
//     and applying the returned Settlement to the native pool, slice and
//     event diagnostics;
//   * UbWorkers drives this class from its pooled data-path branches and is a
//     friend so the adapter can reach the native resources it manages.
//
// One instance is owned by UbWorkers and lives for the whole workers lifetime:
// the core must stay alive until every open attempt has settled.

#ifndef TENT_TRANSPORT_UB_POOLED_TENT_POOLED_PLANE_H_
#define TENT_TRANSPORT_UB_POOLED_TENT_POOLED_PLANE_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

#include "ub_reliability/pooled_host_api.h"
#include "ub_reliability/workers_internal.h"

namespace mooncake::tent::ub {

class UbWorkers;

class TentPooledPlane final : public ub_reliability::PooledHost {
   public:
    explicit TentPooledPlane(UbWorkers& workers);
    ~TentPooledPlane() override;

    TentPooledPlane(const TentPooledPlane&) = delete;
    TentPooledPlane& operator=(const TentPooledPlane&) = delete;

    // One pooled attempt as seen by the host adapter. Allocated per submit;
    // referenced by Lease::pin (core attempt copy) and, once the record is
    // published, by BusinessRecord::pooled_host_attempt.
    struct Attempt {
        UbWorkers::PendingSlice pending;
        UbWorkers::Route route;
        std::shared_ptr<UbEndpoint> endpoint;
        UbPostPath path;
        ProbePathKey probe_key;
        QuotaReservation reservation;
        LocalSegmentRef local;
        ImportedSegmentRef remote;
        UbAttemptToken attempt{};
        UbPathVersion path_version;
        UbWorkers::DeferEpochs epochs{};
        size_t worker_index{0};
        size_t length{0};

        // ---- lease / claim (tryLease + claimPost callbacks) ---------------
        PoolKey pool_key{};
        AttemptKey attempt_key{};
        uint64_t fault_epoch_snapshot{0};
        uint64_t host_attempt_id{0};
        std::shared_ptr<SendJettyPool> pool;
        LeaseWithCredit leased;
        bool has_lease{false};
        bool k_slot_held{false};
        enum class LeaseFailure : uint8_t {
            kNone = 0,
            kTaskPermit,    // K slot exhausted (capacity pressure)
            kCapacity,      // pool/credit capacity miss (defer)
            kPoolStopping,  // pool is stopping (cancel the slice)
            kHardError,     // real lease error (consume retry)
        };
        LeaseFailure lease_failure{LeaseFailure::kNone};
        Status lease_status;
        UbWorkers::ClaimDecision claim{};
        bool claim_evaluated{false};
        // Set once releaseUnused() has completed the rollback, so submitPooled
        // does not undo the same resources twice.
        bool rolled_back{false};

        // ---- record created inside post() ----------------------------------
        // Set for both the published and the pre-post-failure record so the
        // posting thread can settle the attempt as soon as submit returns.
        std::weak_ptr<UbWorkers::BusinessRecord> record_ref;
        std::shared_ptr<UbWorkers::BusinessRecord> unpublished_record;
        enum class PrePostFailure : uint8_t {
            kNone = 0,
            kChargeDeferred,  // path-registry charge deferred/not eligible
            kChargeError,     // path-registry charge hard error
            kCommitCanceled,  // slice cancellation won tryCommitPost
        };
        PrePostFailure pre_post{PrePostFailure::kNone};
        Status pre_post_status;
    };

    // ---- driven by UbWorkers ----------------------------------------------
    // Replaces the inline pooled tail of processPending: builds the host
    // Request/Candidate, publishes the verified path and enters the core via
    // submit(). Failure paths reproduce the legacy rollback/defer decisions.
    void submitPooled(const UbWorkers::PendingSlice& pending,
                      size_t worker_index, const UbWorkers::Route& route,
                      const std::shared_ptr<UbEndpoint>& endpoint,
                      const UbPostPath& path, const ProbePathKey& probe_key,
                      const QuotaReservation& reservation,
                      const LocalSegmentRef& local,
                      const ImportedSegmentRef& remote,
                      const UbAttemptToken& attempt,
                      const UbPathVersion& path_version);

    // Business CQE for a pooled record: enter/exit the core handler bracket,
    // feed the completion evidence and advance settlement/fence.
    bool handleCompletion(
        const std::shared_ptr<UbWorkers::BusinessRecord>& record,
        const Completion& completion, uint64_t cqe_seen_ns);

    // Deadline scan / shutdown: mark timeout evidence and request the
    // provider-verifiable fence through the core.
    void markTimeout(const std::shared_ptr<UbWorkers::BusinessRecord>& record,
                     bool retry_fence);

    // JettyDrainController published the hardware fence proof for this lane.
    void onFenceProven(
        const std::shared_ptr<UbWorkers::BusinessRecord>& record);

    // Shutdown bottom-out after all posting/polling threads joined and the
    // native fences already succeeded.
    void settleShutdown(
        const std::shared_ptr<UbWorkers::BusinessRecord>& record);

    void beginStop();
    [[nodiscard]] uint64_t openAttempts() const;
    [[nodiscard]] uint64_t lateCompletions() const;

    // Path publication. Ready-path selection verifies the physical edge; the
    // adapter publishes the same pair to the portable core so the core's own
    // eligibility/ranking sees the current health and generation.
    void publishEligible(const UbPostPath& path);
    void publishFaulted(const UbPostPath& path);

    // Stable host path identity: one PathId per physical (local NIC, remote
    // segment, remote device) path; endpoint_generation is the core generation
    // so a new endpoint incarnation invalidates in-flight attempts of the old.
    [[nodiscard]] static bool pathIdFor(const UbPostPath& path,
                                        ub_reliability::PathId& out);

    // ---- ub_reliability::PooledHost ---------------------------------------
    std::optional<ub_reliability::Lease> tryLease(
        const ub_reliability::Candidate& path,
        const ub_reliability::Request& request) override;
    bool claimPost(const ub_reliability::Candidate& path,
                   const ub_reliability::Lease& lease) override;
    ub_reliability::PostAcceptance post(
        ub_reliability::AttemptToken token,
        const ub_reliability::Candidate& path,
        const ub_reliability::Request& request,
        const ub_reliability::Lease& lease) override;
    void releaseUnused(ub_reliability::Lease lease) override;
    bool requestFence(ub_reliability::AttemptToken token,
                      const ub_reliability::Lease& lease) override;

   private:
    enum class SettleCause : uint8_t { kNormal = 0, kFenceProof, kShutdown };

    [[nodiscard]] Attempt* attemptOf(const ub_reliability::Lease& lease) const;

    // Runs core.tryFinalize and, when the attempt is already decidable, applies
    // the returned Settlement; otherwise requests a fence if the core reports
    // one is needed.
    void finalizeRecord(const std::shared_ptr<UbWorkers::BusinessRecord>& record,
                        SettleCause cause);

    void applySettlement(const std::shared_ptr<UbWorkers::BusinessRecord>& record,
                         ub_reliability::Settlement&& settlement,
                         SettleCause cause);

    void reportFaultOnce(UbWorkers::BusinessRecord& record, FaultKind kind);

    UbWorkers& workers_;
    ub_reliability::PooledReliability core_;
    std::atomic<uint64_t> next_host_attempt_id_{1};
    // Serializes evidence_epoch allocation with publication so two posting
    // threads cannot publish the same PathId out of epoch order.
    std::mutex publish_mutex_;
    uint64_t next_evidence_epoch_{1};
};

}  // namespace mooncake::tent::ub

#endif  // TENT_TRANSPORT_UB_POOLED_TENT_POOLED_PLANE_H_
