// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// TENT host adapter for ub_reliability::PooledReliability.
//
// Every pooled attempt enters the portable core through PooledReliability::
// submit(). The core owns path eligibility/ranking, attempt registration,
// post ordering, completion evidence aggregation, fence decisions and the
// final lease disposition. This file owns the TENT resources the core talks
// to: quota/outstanding/K slot/credit/Jetty lease acquisition, the PLM claim,
// the real URMA post, completion dispatch, the asynchronous jetty drain and
// applying the returned Settlement to the native pool/slice/rail state.

#include "tent_pooled_plane.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <limits>
#include <optional>
#include <string>
#include <utility>

#include <glog/logging.h>
#include "mooncake_logging.h"
#include "transfer_spdiag.h"

#include "ub_reliability/endpoint.h"
#include "ub_reliability/path_registry.h"
#include "ub_reliability/task_trace.h"

namespace mooncake::tent::ub {
namespace {

constexpr uint64_t kTimedDeferNs = 10'000'000ULL;

uint64_t deadlineAfter(uint64_t now_ns, uint64_t timeout_ns) {
    return timeout_ns > std::numeric_limits<uint64_t>::max() - now_ns
               ? std::numeric_limits<uint64_t>::max()
               : now_ns + timeout_ns;
}

bool retryablePostStatus(const Status& status) {
    return status.IsDeviceNotFound() || status.IsNeedsRefreshCache() ||
           status.IsRpcServiceError() || status.IsInternalError() ||
           status.IsRdmaError();
}

ub_reliability::PostAcceptance toCoreAcceptance(PostAcceptance acceptance) {
    switch (acceptance) {
        case PostAcceptance::kNotAccepted:
            return ub_reliability::PostAcceptance::kNotAccepted;
        case PostAcceptance::kAccepted:
            return ub_reliability::PostAcceptance::kAccepted;
        case PostAcceptance::kUnknown:
            return ub_reliability::PostAcceptance::kUnknown;
    }
    return ub_reliability::PostAcceptance::kUnknown;
}

PostAcceptance fromCoreAcceptance(ub_reliability::PostAcceptance acceptance) {
    switch (acceptance) {
        case ub_reliability::PostAcceptance::kNotAccepted:
            return PostAcceptance::kNotAccepted;
        case ub_reliability::PostAcceptance::kAccepted:
            return PostAcceptance::kAccepted;
        case ub_reliability::PostAcceptance::kUnknown:
            return PostAcceptance::kUnknown;
    }
    return PostAcceptance::kUnknown;
}

thread_local std::shared_ptr<TentPooledPlane::Attempt> g_submit_attempt;

// Brackets a native post with the core handler reference plus the legacy
// CompletionRecord handler_refs bit, so a timeout scan defers a record whose
// post has not returned yet (D-7) and settlement waits for the post stack.
class CoreHandlerScope {
   public:
    CoreHandlerScope(ub_reliability::PooledReliability& core, uint64_t token,
                     std::atomic<int32_t>& refs)
        : core_(core), token_(token), refs_(refs) {
        refs_.fetch_add(1, std::memory_order_acq_rel);
        core_.onHandlerEnter(token_);
    }
    ~CoreHandlerScope() {
        core_.onHandlerExit(token_);
        refs_.fetch_sub(1, std::memory_order_acq_rel);
    }
    CoreHandlerScope(const CoreHandlerScope&) = delete;
    CoreHandlerScope& operator=(const CoreHandlerScope&) = delete;

   private:
    ub_reliability::PooledReliability& core_;
    uint64_t token_;
    std::atomic<int32_t>& refs_;
};

}  // namespace

TentPooledPlane::TentPooledPlane(UbWorkers& workers) : workers_(workers) {}

TentPooledPlane::~TentPooledPlane() = default;

bool TentPooledPlane::pathIdFor(const UbPostPath& path,
                                ub_reliability::PathId& out) {
    if (path.local_topology_id < 0 || path.remote_device_id < 0 ||
        path.endpoint_generation == 0) {
        return false;
    }
    uint64_t id = 0xcbf29ce484222325ULL;
    const auto mix = [&id](uint64_t value) {
        id ^= value;
        id *= 0x100000001b3ULL;
    };
    mix(static_cast<uint64_t>(
        static_cast<uint32_t>(path.local_topology_id)));
    mix(static_cast<uint64_t>(path.remote_segment_id));
    mix(static_cast<uint64_t>(static_cast<uint32_t>(path.remote_device_id)));
    if (id == 0) id = 1;
    out = id;
    return true;
}

void TentPooledPlane::publishEligible(const UbPostPath& path) {
    ub_reliability::PathId id = 0;
    if (!pathIdFor(path, id)) return;
    std::lock_guard<std::mutex> lock(publish_mutex_);
    ub_reliability::PathPublication publication;
    publication.id = id;
    publication.generation = path.endpoint_generation;
    publication.evidence_epoch = next_evidence_epoch_++;
    publication.verified_physical = true;
    publication.health = ub_reliability::PathHealth::kEligible;
    (void)core_.publishPath(publication);
}

void TentPooledPlane::publishFaulted(const UbPostPath& path) {
    ub_reliability::PathId id = 0;
    if (!pathIdFor(path, id)) return;
    std::lock_guard<std::mutex> lock(publish_mutex_);
    ub_reliability::PathPublication publication;
    publication.id = id;
    publication.generation = path.endpoint_generation;
    publication.evidence_epoch = next_evidence_epoch_++;
    publication.verified_physical = true;
    publication.health = ub_reliability::PathHealth::kFaulted;
    (void)core_.publishPath(publication);
}

TentPooledPlane::Attempt* TentPooledPlane::attemptOf(
    const ub_reliability::Lease& lease) const {
    if (!lease.pin) return nullptr;
    return static_cast<Attempt*>(lease.pin.get());
}

void TentPooledPlane::submitPooled(
    const UbWorkers::PendingSlice& pending, size_t worker_index,
    const UbWorkers::Route& route, const std::shared_ptr<UbEndpoint>& endpoint,
    const UbPostPath& path, const ProbePathKey& probe_key,
    const QuotaReservation& reservation, const LocalSegmentRef& local,
    const ImportedSegmentRef& remote, const UbAttemptToken& attempt,
    const UbPathVersion& path_version) {
    const size_t length = pending.slice ? pending.slice->spec().length : 0;
    auto pool = workers_.pooledPoolFor(endpoint);
    if (!pool) {
        // Defensive: the caller only reaches the pooled branch with a pool.
        endpoint->releaseOutstanding(length);
        (void)workers_.quota_->release(reservation);
        return;
    }

    auto context = std::make_shared<Attempt>();
    Attempt& a = *context;
    a.pending = pending;
    a.route = route;
    a.endpoint = endpoint;
    a.path = path;
    a.probe_key = probe_key;
    a.reservation = reservation;
    a.local = local;
    a.remote = remote;
    a.attempt = attempt;
    a.path_version = path_version;
    a.worker_index = worker_index;
    a.length = length;
    a.pool = pool;
    a.epochs = workers_.readDeferEpochs();
    a.host_attempt_id =
        next_host_attempt_id_.fetch_add(1, std::memory_order_relaxed);
    a.fault_epoch_snapshot =
        workers_.probe_manager_ == nullptr
            ? 0
            : (a.probe_key.valid()
                   ? workers_.probe_manager_->businessFaultEpoch(a.probe_key)
                   : workers_.probe_manager_->businessFaultEpoch(a.path));
    a.pool_key = path_version.key.pool.valid() ? path_version.key.pool
                                               : UbWorkers::poolKeyFor(endpoint);
    a.attempt_key = AttemptKey{
        reinterpret_cast<uint64_t>(pending.task.get()), attempt.slice_id,
        attempt.attempt};

    // Publish the verified physical path before entering the core so its own
    // eligibility and generation checks see the current endpoint incarnation.
    publishEligible(path);
    ub_reliability::Candidate candidate;
    if (pathIdFor(path, candidate.id)) {
        candidate.generation = path.endpoint_generation;
        // TENT already selected and scored the path; the core ranking only
        // needs a comparable score when several candidates are offered.
        candidate.score = ub_reliability::PathScore{};
    }

    ub_reliability::Request request;
    request.host_attempt_id = a.host_attempt_id;
    request.length = length;
    request.operation = pending.opcode == Request::READ
                            ? ub_reliability::Operation::kRead
                            : ub_reliability::Operation::kWrite;
    request.host_cookie = &a;
    // TENT's provider contract treats a successful CQE without a byte count
    // as a full-length completion (makeWrFacts only fails a reported
    // contradiction), so the core uses the matching length policy.
    request.length_policy =
        ub_reliability::LengthPolicy::kSuccessImpliesFullLength;

    std::array<ub_reliability::Candidate, 1> candidates{candidate};
    g_submit_attempt = context;
    ub_reliability::SubmitResult result =
        core_.submit(candidates, request, *this);
    g_submit_attempt.reset();

    if (result.code == ub_reliability::SubmitCode::kSubmitted) {
        std::shared_ptr<UbWorkers::BusinessRecord> record;
        if (a.unpublished_record) {
            record = std::move(a.unpublished_record);
            a.unpublished_record.reset();
        } else {
            record = a.record_ref.lock();
        }
        if (record) finalizeRecord(record, SettleCause::kNormal);
        return;
    }

    if (a.rolled_back) {
        // releaseUnused() already performed the full rollback/defer decision.
        return;
    }

    // The core did not reach a post for this attempt. Undo the resources
    // acquired before submit() in reverse order.
    if (a.k_slot_held) {
        a.k_slot_held = false;
        if (a.pending.task) a.pending.task->releaseAttemptSlot();
    }
    endpoint->releaseOutstanding(length);
    if (a.reservation.valid()) (void)workers_.quota_->release(a.reservation);

    switch (a.lease_failure) {
        case Attempt::LeaseFailure::kTaskPermit:
            (void)pending.slice->deferAttempt(attempt);
            workers_.deferPending(pending, DeferReason::kTaskPermit,
                                  a.epochs.task_permit);
            return;
        case Attempt::LeaseFailure::kCapacity:
            (void)pending.slice->deferAttempt(attempt);
            workers_.deferPending(
                pending, DeferReason::kPoolIdle, a.epochs.pool_idle,
                deadlineAfter(steadyNowNs(), kTimedDeferNs));
            return;
        case Attempt::LeaseFailure::kPoolStopping:
            (void)pending.slice->requestCancellation();
            return;
        case Attempt::LeaseFailure::kHardError: {
            const auto resolution = pending.slice->resolveAttempt(
                attempt, FAILED, 0, retryablePostStatus(a.lease_status));
            if (resolution == UbAttemptResolution::kRetryScheduled) {
                workers_.enqueueRetry(pending);
            }
            return;
        }
        case Attempt::LeaseFailure::kNone:
            break;
    }
    if (result.code == ub_reliability::SubmitCode::kStopping) {
        workers_.pool_stop_rejections_.fetch_add(1,
                                                 std::memory_order_relaxed);
        (void)pending.slice->requestCancellation();
        return;
    }
    // No candidate was eligible in the core (path generation moved or the
    // publication raced a stop): re-plan the slice like a path miss.
    (void)pending.slice->deferAttempt(attempt);
    workers_.deferPending(
        pending, DeferReason::kPathUnavailable, a.epochs.path,
        deadlineAfter(steadyNowNs(), kTimedDeferNs));
}

std::optional<ub_reliability::Lease> TentPooledPlane::tryLease(
    const ub_reliability::Candidate& path,
    const ub_reliability::Request& request) {
    (void)path;
    auto* a = static_cast<Attempt*>(request.host_cookie);
    if (a == nullptr || !a->pool) return std::nullopt;

    // ④ K (D-6): task-level concurrency ticket. Exhaustion is capacity
    // pressure, never a failure.
    if (a->pending.task && !a->pending.task->tryAcquireAttemptSlot()) {
        workers_.task_K_wait_.fetch_add(1, std::memory_order_relaxed);
        a->lease_failure = Attempt::LeaseFailure::kTaskPermit;
        return std::nullopt;
    }
    a->k_slot_held = a->pending.task != nullptr;

    a->fault_epoch_snapshot =
        workers_.probe_manager_ == nullptr
            ? 0
            : (a->probe_key.valid()
                   ? workers_.probe_manager_->businessFaultEpoch(a->probe_key)
                   : workers_.probe_manager_->businessFaultEpoch(a->path));

    workers_.pool_lease_attempts_.fetch_add(1, std::memory_order_relaxed);
    SpDiag::PerfPoint lease_point(PerfKey::SD_TENT_POOL_LEASE,
                                  SpDiag::PerfLevel::MODULE);
    lease_point.Start();
    LeaseWithCredit leased;
    const Status lease_status =
        a->pool->tryLease(a->pool_key, a->attempt_key, leased);
    lease_point.End(lease_status.ok() ? 0 : -1);
    if (!lease_status.ok()) {
        a->lease_status = lease_status;
        if (a->k_slot_held) {
            a->k_slot_held = false;
            if (a->pending.task) a->pending.task->releaseAttemptSlot();
        }
        if (lease_status.IsTooManyRequests()) {
            if (a->pool->stopping()) {
                a->lease_failure = Attempt::LeaseFailure::kPoolStopping;
                workers_.pool_stop_rejections_.fetch_add(
                    1, std::memory_order_relaxed);
            } else {
                a->lease_failure = Attempt::LeaseFailure::kCapacity;
                workers_.pool_lease_misses_.fetch_add(
                    1, std::memory_order_relaxed);
            }
        } else {
            a->lease_failure = Attempt::LeaseFailure::kHardError;
            workers_.pool_hard_errors_.fetch_add(1,
                                                 std::memory_order_relaxed);
        }
        return std::nullopt;
    }

    a->leased = std::move(leased);
    a->has_lease = true;
    a->lease_failure = Attempt::LeaseFailure::kNone;

    ub_reliability::Lease out;
    out.pin = g_submit_attempt;
    out.context_incarnation =
        a->endpoint && a->endpoint->context()
            ? a->endpoint->context()->incarnation()
            : 0;
    out.lane_generation = a->leased.lease.lane().lane_generation;
    return out;
}

bool TentPooledPlane::claimPost(const ub_reliability::Candidate& path,
                                const ub_reliability::Lease& lease) {
    (void)path;
    auto* a = attemptOf(lease);
    if (a == nullptr || !a->pool) return false;

    const UbWorkers::ClaimDecision claim = workers_.claimPost(
        a->pool, a->pool_key, a->attempt_key, a->leased, a->path, a->probe_key,
        a->fault_epoch_snapshot);
    a->claim = claim;
    a->claim_evaluated = true;
    if (claim.claimed()) return true;

    switch (claim.closed) {
        case ClaimClosed::kPoolStopping:
            workers_.claim_rejected_stopping_.fetch_add(
                1, std::memory_order_relaxed);
            break;
        case ClaimClosed::kMemberRetired:
            workers_.claim_rejected_member_.fetch_add(1,
                                                      std::memory_order_relaxed);
            break;
        case ClaimClosed::kGenerationMoved:
            workers_.claim_rejected_generation_.fetch_add(
                1, std::memory_order_relaxed);
            break;
        case ClaimClosed::kErrorEpochMoved:
            workers_.claim_rejected_error_epoch_.fetch_add(
                1, std::memory_order_relaxed);
            break;
        case ClaimClosed::kNone:
            break;
    }
    if (claim.path_epoch_changed) {
        workers_.claim_after_isolation_.fetch_add(1,
                                                  std::memory_order_relaxed);
    }
    return false;
}

void TentPooledPlane::releaseUnused(ub_reliability::Lease lease) {
    auto* a = attemptOf(lease);
    if (a == nullptr || a->rolled_back) return;
    a->rolled_back = true;

    if (a->pool && a->has_lease) {
        if (auto credits = a->pool->creditLedger()) {
            credits->release(a->leased.jfc_index,
                             a->leased.jfc_credit_token);
        }
        (void)a->pool->returnOnce(std::move(a->leased.lease),
                                  /*gate_passed=*/true);
        a->has_lease = false;
        workers_.pooled_return_.fetch_add(1, std::memory_order_relaxed);
    }
    if (a->k_slot_held) {
        a->k_slot_held = false;
        if (a->pending.task) a->pending.task->releaseAttemptSlot();
    }
    if (a->endpoint) a->endpoint->releaseOutstanding(a->length);
    if (a->reservation.valid()) {
        (void)workers_.quota_->release(a->reservation);
    }
    if (!a->pending.slice) return;
    // The legacy claim-rejection path always re-planned the slice even when
    // the pool had started stopping; only a lease refusal cancelled it. Keep
    // that distinction instead of conflating both rollbacks.
    if (!a->claim_evaluated && a->pool && a->pool->stopping()) {
        workers_.pool_stop_rejections_.fetch_add(1,
                                                 std::memory_order_relaxed);
        (void)a->pending.slice->requestCancellation();
        return;
    }
    (void)a->pending.slice->deferAttempt(a->attempt);
    workers_.deferPending(
        a->pending, DeferReason::kPathUnavailable, a->epochs.path,
        deadlineAfter(steadyNowNs(), kTimedDeferNs));
}

ub_reliability::PostAcceptance TentPooledPlane::post(
    ub_reliability::AttemptToken token, const ub_reliability::Candidate& path,
    const ub_reliability::Request& request,
    const ub_reliability::Lease& lease) {
    (void)request;
    auto* a = attemptOf(lease);
    if (a != nullptr &&
        (a->pool == nullptr || a->pre_post != Attempt::PrePostFailure::kNone)) {
        return ub_reliability::PostAcceptance::kNotAccepted;
    }
    // The request path is the one selected by TENT; verify identity against
    // the leased context so a stale callback can never borrow another
    // attempt's record.
    if (a == nullptr || !a->endpoint || !a->pending.slice) {
        return ub_reliability::PostAcceptance::kNotAccepted;
    }
    (void)path;

    const size_t length = a->length;
    auto record = workers_.makeRecord(a->pending, a->endpoint, a->path,
                                      a->probe_key, a->reservation, a->local,
                                      a->remote, a->attempt);
    record->pool = a->pool;
    record->pooled_lane = a->leased.lease.lane();
    record->pooled_identity = a->leased.identity;
    record->lease = std::move(a->leased.lease);
    a->has_lease = false;
    record->credit_jfc_index = a->leased.jfc_index;
    record->credit_token = a->leased.jfc_credit_token;
    record->fault_epoch_snapshot = a->fault_epoch_snapshot;
    record->attempt_slot_held = true;
    a->k_slot_held = false;
    record->core.fault_epoch = a->fault_epoch_snapshot;
    record->pooled_core_token = token;
    record->pooled_host_attempt = lease.pin;
    a->unpublished_record = record;
    a->record_ref = record;

    // C04: take the path-layer charge before the commit linearization point.
    if (workers_.path_registry_ != nullptr &&
        a->path_version.key.pool.valid()) {
        UbPathLoadCharge charge;
        UbPathChargeDisposition disposition =
            UbPathChargeDisposition::kNotEligible;
        const Status charge_status = workers_.path_registry_->tryCharge(
            a->path_version, length, 1, charge, disposition);
        if (!charge_status.ok() ||
            disposition != UbPathChargeDisposition::kCharged) {
            a->pre_post_status = charge_status;
            a->pre_post = charge_status.ok()
                              ? Attempt::PrePostFailure::kChargeDeferred
                              : Attempt::PrePostFailure::kChargeError;
            return ub_reliability::PostAcceptance::kNotAccepted;
        }
        record->path_charge = std::move(charge);
    }

    if (!a->pending.slice->tryCommitPost(a->attempt, record->posted_ns)) {
        a->pre_post = Attempt::PrePostFailure::kCommitCanceled;
        return ub_reliability::PostAcceptance::kNotAccepted;
    }
    record->core.post_claimed.store(true, std::memory_order_release);

    WorkRequest work = workers_.makeWorkRequest(
        a->pending, a->route, record->core.token, a->local, a->remote);
    {
        // D-7: hold a handler reference across publication and the native post
        // so the timeout scan cannot mark this record before post returned,
        // and an inline CQE cannot settle before post-side facts are stored.
        CoreHandlerScope handler_scope(core_, token,
                                       record->core.handler_refs);
        // Publish the record before the native call: an inline CQE may arrive
        // before postOne returns and must find it in the registry.
        {
            std::lock_guard<std::mutex> lock(workers_.records_mutex_);
            workers_.records_.emplace(record->core.token, record);
            if (record->pool && record->pooled_lane.lane_generation != 0) {
                if (record->context_incarnation == 0) {
                    workers_.pooled_lane_ref_unmapped_.fetch_add(
                        1, std::memory_order_relaxed);
                } else {
                    ++workers_.pooled_lane_refs_[LaneRefKey{
                        record->context_incarnation,
                        record->pooled_lane.lane_generation}];
                }
            }
        }
        workers_.gate_ctx_.stats.record_published.fetch_add(
            1, std::memory_order_relaxed);
        if (!record->path_charge.valid()) {
            workers_.path_load_.onPublish(a->path, length);
        }

        const auto member = record->lease.member();
        JettyPtr jetty = member ? member->jetty : nullptr;
        size_t posted_count = 0;
        PostAcceptance acceptance = PostAcceptance::kNotAccepted;
        Status status;
        workers_.last_post_ns_.store(record->posted_ns,
                                     std::memory_order_relaxed);
        if (!jetty) {
            status = Status::InternalError(
                "UB pooled send Jetty is unavailable" LOC_MARK);
        } else if (a->endpoint->rmMode()) {
            const size_t target_slot =
                a->worker_index % std::max<size_t>(1, a->endpoint->jettyCount());
            work.target = a->endpoint->rmTarget(target_slot);
            if (!work.target) {
                status = Status::InternalError(
                    "UB RM endpoint has no imported target for this "
                    "slot" LOC_MARK);
            }
        }
        if (status.ok() && jetty) {
            const PostResult posted = workers_.adapter_->postOne(jetty, work);
            status = posted.status;
            posted_count = posted.posted_count;
            acceptance = posted.acceptance;
        }
        if (a->pending.task && a->pending.task->traceEnabled()) {
            a->pending.slice->notePostReturned(steadyNowNs());
        }
        workers_.logChipBinding(a->pending, a->route, a->worker_index, a->path,
                                work, jetty, posted_count, status);
        if (posted_count > 1) {
            LOG_EVERY_N(WARNING, 100)
                << "UB adapter reported an impossible posted_count "
                << posted_count << " for one WR; token " << record->core.token
                << " drains until a fence proves responsibility";
        }
        if (acceptance == PostAcceptance::kAccepted) {
            workers_.rail_monitor_->registerPath(a->path);
            if (!status.ok()) {
                LOG_EVERY_N(WARNING, 1000)
                    << "UB post returned an error after accepting the WR: "
                    << status.ToString();
            }
        } else if (acceptance == PostAcceptance::kUnknown) {
            LOG_EVERY_N(WARNING, 100)
                << "UB post acceptance is unknown; retaining WR owners until a "
                   "CQE or fence settles token "
                << record->core.token;
        }
        if (workers_.probe_manager_ != nullptr) {
            const uint64_t current =
                a->probe_key.valid()
                    ? workers_.probe_manager_->businessFaultEpoch(a->probe_key)
                    : workers_.probe_manager_->businessFaultEpoch(a->path);
            if (current != a->fault_epoch_snapshot) {
                workers_.post_on_isolated_path_.fetch_add(
                    1, std::memory_order_relaxed);
            }
        }
        // Post-side facts for diagnostics and the retry policy. The core
        // records its own acceptance when post() returns.
        record->core.acceptance.store(
            fromCoreAcceptance(toCoreAcceptance(acceptance)),
            std::memory_order_relaxed);
        record->core.posted_bytes =
            acceptance == PostAcceptance::kAccepted ? length : 0;
        record->core.post_retryable = retryablePostStatus(status);
        record->core.post_returned.store(true, std::memory_order_release);
        return toCoreAcceptance(acceptance);
    }
}

bool TentPooledPlane::requestFence(ub_reliability::AttemptToken token,
                                   const ub_reliability::Lease& lease) {
    (void)token;
    auto* a = attemptOf(lease);
    if (a == nullptr) return false;
    auto record = a->record_ref.lock();
    if (!record) record = a->unpublished_record;
    if (!record || !record->pool || !record->pooled_identity.valid()) {
        return false;
    }
    const Status begun = record->pool->beginAsyncRetire(
        record->pooled_identity, "slice timeout");
    if (!begun.ok()) {
        workers_.pooled_async_retire_rejected_.fetch_add(
            1, std::memory_order_relaxed);
        LOG_EVERY_N(WARNING, 100)
            << "UB pooled timeout isolated after async retire rejection; "
               "responsibility retained until completion/shutdown: "
            << begun.ToString();
        return false;
    }
    workers_.pooled_async_retire_submitted_.fetch_add(
        1, std::memory_order_relaxed);
    return true;
}

bool TentPooledPlane::handleCompletion(
    const std::shared_ptr<UbWorkers::BusinessRecord>& record,
    const Completion& completion, uint64_t cqe_seen_ns) {
    (void)cqe_seen_ns;
    if (!record || record->pooled_core_token == 0) return false;
    if (record->pooled_settled.load(std::memory_order_acquire)) {
        // The CQE arrived after another thread disposed of the record while
        // the poller still held its registry lookup: a duplicate, not a new
        // attempt event.
        workers_.gate_ctx_.stats.duplicate_cr.fetch_add(
            1, std::memory_order_relaxed);
        return true;
    }

    const uint64_t token = record->pooled_core_token;
    record->core.handler_refs.fetch_add(1, std::memory_order_acq_rel);
    if (record->pooled_settled.load(std::memory_order_acquire)) {
        record->core.handler_refs.fetch_sub(1, std::memory_order_acq_rel);
        workers_.gate_ctx_.stats.duplicate_cr.fetch_add(
            1, std::memory_order_relaxed);
        return true;
    }
    core_.onHandlerEnter(token);

    const bool first =
        !record->pooled_terminal_seen.exchange(true, std::memory_order_acq_rel);
    WrFacts facts = workers_.makeWrFacts(completion, record.get());
    if (facts.outcome == CompletionOutcome::kLengthMismatch) {
        workers_.gate_ctx_.stats.completion_length_mismatch.fetch_add(
            1, std::memory_order_relaxed);
        LOG(WARNING)
            << "UB completion length mismatch: token=" << record->core.token
            << " completed_bytes=" << completion.completed_bytes
            << " requested=" << record->pending.slice->spec().length
            << "; failing the attempt closed and retiring the member";
    }
    const bool success = facts.outcome == CompletionOutcome::kSuccess;
    if (first) {
        if (!record->core.post_returned.load(std::memory_order_acquire)) {
            // Benign: the CQE legally beats the blocking post call.
            workers_.gate_ctx_.stats.early_cqe.fetch_add(
                1, std::memory_order_relaxed);
        }
        record->core.terminal = facts;
        if (!success) {
            record->core.fault_seen.store(true, std::memory_order_release);
            record->core.orphan_reason.store(
                RecordDropReason::kCompletionError,
                std::memory_order_relaxed);
            core_.reportFault(token);
        }
        record->core.wr_terminal.store(true, std::memory_order_release);
        if (record->core.post_returned.load(std::memory_order_acquire) &&
            record->core.acceptance.load(std::memory_order_relaxed) ==
                PostAcceptance::kNotAccepted &&
            !record->pooled_notaccepted_conflict.exchange(
                true, std::memory_order_acq_rel)) {
            workers_.gate_ctx_.stats.not_accepted_with_completion.fetch_add(
                1, std::memory_order_relaxed);
            record->core.orphan_reason.store(
                RecordDropReason::kCompletionError,
                std::memory_order_relaxed);
        }
        std::optional<uint64_t> completed_length;
        if (success && facts.completed_bytes != 0) {
            completed_length = facts.completed_bytes;
        }
        core_.onCompletion(token, success, completed_length);
    } else {
        // The legacy gate ignores a duplicate CQE (cr_claimed already won) and
        // settles on the first one. Do not feed it into the core: a second
        // completion would turn a normal attempt into a fence-required one.
        workers_.gate_ctx_.stats.duplicate_cr.fetch_add(
            1, std::memory_order_relaxed);
        LOG_EVERY_N(WARNING, 1000)
            << "UB duplicate completion ignored: token=" << record->core.token
            << " path=" << recordPathText(record->core.path)
            << " generation=" << record->core.jetty_generation;
    }

    core_.onHandlerExit(token);
    record->core.handler_refs.fetch_sub(1, std::memory_order_acq_rel);
    finalizeRecord(record, SettleCause::kNormal);
    return true;
}

void TentPooledPlane::markTimeout(
    const std::shared_ptr<UbWorkers::BusinessRecord>& record,
    bool retry_fence) {
    (void)retry_fence;
    if (!record || record->pooled_core_token == 0) return;
    if (record->pooled_settled.load(std::memory_order_acquire)) return;
    const uint64_t token = record->pooled_core_token;
    if (!record->pooled_timeout_marked.exchange(true,
                                                std::memory_order_acq_rel)) {
        record->core.timed_out.store(true, std::memory_order_release);
        // A deadline is a fault for the core: it makes the accepted attempt
        // fence-eligible so the provider can prove old DMA stopped.
        core_.reportFault(token);
    }
    (void)core_.requestFence(token, *this);
}

void TentPooledPlane::onFenceProven(
    const std::shared_ptr<UbWorkers::BusinessRecord>& record) {
    if (!record || record->pooled_core_token == 0) return;
    if (record->pooled_settled.load(std::memory_order_acquire)) return;
    record->core.fence_proven.store(true, std::memory_order_release);
    core_.onFence(record->pooled_core_token);
    finalizeRecord(record, SettleCause::kFenceProof);
}

void TentPooledPlane::settleShutdown(
    const std::shared_ptr<UbWorkers::BusinessRecord>& record) {
    if (!record || record->pooled_core_token == 0) return;
    if (record->pooled_settled.load(std::memory_order_acquire)) return;
    record->core.fence_proven.store(true, std::memory_order_release);
    record->core.orphan_reason.store(RecordDropReason::kShutdown,
                                     std::memory_order_relaxed);
    core_.onFence(record->pooled_core_token);
    finalizeRecord(record, SettleCause::kShutdown);
}

void TentPooledPlane::beginStop() { core_.beginStop(); }

uint64_t TentPooledPlane::openAttempts() const {
    return core_.openAttempts().size();
}

uint64_t TentPooledPlane::lateCompletions() const {
    return core_.lateCompletions();
}

void TentPooledPlane::finalizeRecord(
    const std::shared_ptr<UbWorkers::BusinessRecord>& record,
    SettleCause cause) {
    if (!record || record->pooled_core_token == 0) return;
    if (record->pooled_settled.load(std::memory_order_acquire)) return;
    if (record->core.handler_refs.load(std::memory_order_acquire) != 0) return;

    const uint64_t token = record->pooled_core_token;
    const bool pool_open = record->pool && !record->pool->stopping();
    auto settlement = core_.tryFinalize(token, pool_open);
    if (settlement) {
        applySettlement(record, std::move(*settlement), cause);
        return;
    }

    if (cause == SettleCause::kNormal &&
        record->core.post_returned.load(std::memory_order_acquire) &&
        record->core.wr_terminal.load(std::memory_order_acquire) &&
        !record->core.timed_out.load(std::memory_order_acquire) &&
        record->core.acceptance.load(std::memory_order_relaxed) !=
            PostAcceptance::kAccepted) {
        // The WR ended but acceptance is not proven: only a fence may release.
        workers_.gate_ctx_.stats.gate_blocked_by_acceptance.fetch_add(
            1, std::memory_order_relaxed);
    }
    // Fence scheduling: a deadline marked while the native post was still in
    // flight could not request the fence yet (the core only fences a returned
    // post), and the scan never revisits a record already marked timed out.
    // Retry here once the post is back. A contradictory CQE after a definite
    // zero acceptance settles fail-closed through the fence as well. Plain
    // unknown acceptance still keeps the legacy "drains until deadline scan"
    // timing.
    const bool timed_out =
        record->core.timed_out.load(std::memory_order_acquire) ||
        record->pooled_timeout_marked.load(std::memory_order_acquire);
    const bool contradictory_not_accepted =
        record->pooled_terminal_seen.load(std::memory_order_acquire) &&
        record->core.post_returned.load(std::memory_order_acquire) &&
        record->core.acceptance.load(std::memory_order_relaxed) ==
            PostAcceptance::kNotAccepted;
    if ((timed_out || contradictory_not_accepted) &&
        core_.needsFence(token)) {
        (void)core_.requestFence(token, *this);
    }
}

void TentPooledPlane::reportFaultOnce(UbWorkers::BusinessRecord& record,
                                      FaultKind kind) {
    if (record.pooled_fault_reported.exchange(true,
                                              std::memory_order_acq_rel)) {
        return;
    }
    record.core.owner = &record;
    record.core.fault_reported.store(true, std::memory_order_release);
    workers_.onFault(record.core, kind);
}

void TentPooledPlane::applySettlement(
    const std::shared_ptr<UbWorkers::BusinessRecord>& record,
    ub_reliability::Settlement&& settlement, SettleCause cause) {
    if (!record) return;
    if (record->pooled_settled.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    auto* a = attemptOf(settlement.lease);

    const bool pre_post =
        a != nullptr && a->pre_post != Attempt::PrePostFailure::kNone;
    const bool not_executed =
        settlement.execution == ub_reliability::Execution::kNotExecuted;
    // The shutdown bottom-out always takes the finalize exit, matching
    // gate::onUnposted, even for an attempt that never crossed the boundary.
    const bool not_accepted =
        not_executed && cause != SettleCause::kShutdown;
    const bool timeout_marked =
        record->pooled_timeout_marked.load(std::memory_order_acquire);
    const bool terminal_seen =
        record->pooled_terminal_seen.load(std::memory_order_acquire);
    const bool success =
        settlement.execution == ub_reliability::Execution::kSucceeded &&
        !timeout_marked;

    if (cause != SettleCause::kNormal) {
        record->core.fence_proven.store(true, std::memory_order_release);
    }
    if (cause == SettleCause::kShutdown) {
        record->core.orphan_reason.store(RecordDropReason::kShutdown,
                                         std::memory_order_relaxed);
    } else if (not_executed) {
        record->core.orphan_reason.store(RecordDropReason::kNotAccepted,
                                         std::memory_order_relaxed);
    } else if (timeout_marked) {
        record->core.orphan_reason.store(RecordDropReason::kTimeout,
                                         std::memory_order_relaxed);
    } else if (terminal_seen && !record->core.terminal.success()) {
        record->core.orphan_reason.store(RecordDropReason::kCompletionError,
                                         std::memory_order_relaxed);
    }

    if (pre_post) {
        // The attempt never crossed the native boundary: hand the member and
        // every reservation back, then apply the legacy pre-post decision.
        // Clear the path first so releaseOwnerResources does not balance the
        // legacy path ledger for a record that was never published.
        record->path = UbPostPath{};
        workers_.releaseOwnerResources(*record, OwnerDisposition::kReturn);
        record->local_segment.reset();
        record->remote_segment.reset();
        record->endpoint.reset();
        if (a != nullptr && a->pending.slice) {
            switch (a->pre_post) {
                case Attempt::PrePostFailure::kChargeDeferred:
                    (void)a->pending.slice->deferAttempt(a->attempt);
                    workers_.deferPending(
                        a->pending, DeferReason::kPathUnavailable,
                        a->epochs.path,
                        deadlineAfter(steadyNowNs(), kTimedDeferNs));
                    break;
                case Attempt::PrePostFailure::kChargeError: {
                    const auto resolution = a->pending.slice->resolveAttempt(
                        a->attempt, FAILED, 0,
                        retryablePostStatus(a->pre_post_status));
                    if (resolution == UbAttemptResolution::kRetryScheduled) {
                        workers_.enqueueRetry(a->pending);
                    }
                    break;
                }
                case Attempt::PrePostFailure::kCommitCanceled:
                case Attempt::PrePostFailure::kNone:
                    break;
            }
        }
        record->pooled_host_attempt.reset();
        return;
    }

    if (record->core.post_returned.load(std::memory_order_acquire) &&
        record->core.acceptance.load(std::memory_order_relaxed) ==
            PostAcceptance::kNotAccepted &&
        terminal_seen &&
        !record->pooled_notaccepted_conflict.exchange(
            true, std::memory_order_acq_rel)) {
        workers_.gate_ctx_.stats.not_accepted_with_completion.fetch_add(
            1, std::memory_order_relaxed);
        record->core.orphan_reason.store(RecordDropReason::kCompletionError,
                                         std::memory_order_relaxed);
    }

    // Published attempt: resolve the logical verdict the way the completion
    // gate did, so delivery keeps the same wire semantics.
    LogicalOutcome outcome = LogicalOutcome::kPending;
    bool retryable = false;
    if (timeout_marked) {
        outcome = LogicalOutcome::kTimeout;
    } else if (not_accepted) {
        outcome = LogicalOutcome::kCanceled;
    } else if (cause == SettleCause::kShutdown && !terminal_seen) {
        outcome = LogicalOutcome::kFailed;
    } else if (success && terminal_seen) {
        outcome = LogicalOutcome::kCompleted;
    } else if (terminal_seen) {
        outcome = record->core.terminal.outcome == CompletionOutcome::kTimeout
                      ? LogicalOutcome::kTimeout
                      : LogicalOutcome::kFailed;
    } else {
        // Fence without a completion proves responsibility ended, not that
        // the WR executed: a deadline-style timeout.
        outcome = LogicalOutcome::kTimeout;
    }
    if (cause == SettleCause::kShutdown) {
        // gate::onUnposted never retries an attempt dropped by shutdown.
        retryable = false;
    } else if (outcome == LogicalOutcome::kCanceled) {
        retryable = record->core.post_retryable;
    } else {
        retryable = gate::logicalRetryable(record->core, outcome,
                                           workers_.gate_ctx_.retry_timeout_write);
    }
    record->core.settle_claimed.store(true, std::memory_order_relaxed);
    record->core.logical_outcome = outcome;
    record->core.logical_retryable = retryable;
    workers_.gate_ctx_.stats.record_settled.fetch_add(
        1, std::memory_order_relaxed);
    workers_.onSettle(record->core, outcome);

    OwnerDisposition disposition = OwnerDisposition::kFinalize;
    if (not_accepted) {
        disposition = OwnerDisposition::kReject;
        workers_.gate_ctx_.stats.record_rejected.fetch_add(
            1, std::memory_order_relaxed);
    } else if (success && settlement.lease_disposition ==
                              ub_reliability::LeaseDisposition::kReturn) {
        disposition = OwnerDisposition::kReturn;
        workers_.gate_ctx_.stats.record_returned.fetch_add(
            1, std::memory_order_relaxed);
    } else {
        workers_.gate_ctx_.stats.record_finalized.fetch_add(
            1, std::memory_order_relaxed);
    }

    if (cause != SettleCause::kShutdown && !success && !not_accepted) {
        const FaultKind kind =
            timeout_marked
                ? FaultKind::kTimeout
                : ((!terminal_seen) ? FaultKind::kTimeout
                                    : FaultKind::kCompletionError);
        reportFaultOnce(*record, kind);
    } else if (not_accepted &&
               record->core.wr_terminal.load(std::memory_order_acquire)) {
        // Contradictory completion after definite zero acceptance.
        reportFaultOnce(*record, FaultKind::kCompletionError);
    }

    workers_.releaseOwnerResources(*record, disposition);

    if (success) {
        workers_.recordSuccessEvidence(*record);
    } else if (not_accepted) {
        workers_.rail_monitor_->recordError(record->path, steadyNowNs());
        if (workers_.endpoint_retirer_) {
            workers_.endpoint_retirer_(record->endpoint);
        }
    }

    const bool traced = ubTaskTraceClocksEnabled() && record->pending.task &&
                        record->pending.task->traceEnabled();
    if (traced) record->pending.slice->noteRailRecorded(steadyNowNs());
    record->local_segment.reset();
    record->remote_segment.reset();
    record->endpoint.reset();
    workers_.eraseRecord(record->core.token, record.get());
    workers_.deliverSettlement(*record);
    record->pooled_host_attempt.reset();
}

}  // namespace mooncake::tent::ub
