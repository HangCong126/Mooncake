// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "ub_reliability/jetty_lane_service.h"

#include <utility>

namespace mooncake::tent::ub {

LaneClaimResult evaluateJettyLaneClaim(
    const std::shared_ptr<SendJettyPool>& pool, const PoolKey& pool_key,
    const AttemptKey& attempt_key, const LeaseWithCredit& leased,
    uint64_t fault_epoch_snapshot,
    std::optional<uint64_t> current_fault_epoch, bool claim_enabled) {
    LaneClaimResult result;
    if (current_fault_epoch && *current_fault_epoch != fault_epoch_snapshot) {
        result.path_epoch_changed = true;
    }
    if (!claim_enabled) {
        if (pool && pool->stopping()) result.closed = ClaimClosed::kPoolStopping;
        return result;
    }
    if (!pool) return result;
    ClaimRequest request;
    request.attempt = attempt_key;
    request.lane_generation = leased.lease.lane().lane_generation;
    request.error_epoch_snapshot = leased.error_epoch;
    request.member = leased.lease.member().get();
    result.closed = pool->tryClaimPost(pool_key, attempt_key, request).closed;
    return result;
}

JettyLaneState* JettyLaneService::stateOf(
    const mooncake::ub_reliability::Lease& lease) noexcept {
    return static_cast<JettyLaneState*>(lease.lane_context);
}

JettyLaneState* JettyLaneService::stateOf(
    const mooncake::ub_reliability::Request& request) noexcept {
    return static_cast<JettyLaneState*>(request.lane_context);
}

std::optional<mooncake::ub_reliability::Lease> JettyLaneService::tryLease(
    const mooncake::ub_reliability::Candidate& path,
    const mooncake::ub_reliability::Request& request) {
    (void)path;
    JettyLaneState* state = stateOf(request);
    if (state == nullptr || !state->pool) return std::nullopt;

    if (state->acquire_permit && !state->acquire_permit()) {
        state->failure = JettyLaneState::Failure::kTaskPermit;
        if (state->on_lease_failure) {
            state->on_lease_failure(state->failure, Status::OK(),
                                    state->pool->stopping());
        }
        return std::nullopt;
    }
    state->permit_held = static_cast<bool>(state->acquire_permit);

    state->fault_epoch_snapshot =
        state->current_fault_epoch ? state->current_fault_epoch() : 0;
    if (state->on_lease_attempt) state->on_lease_attempt();

    LeaseWithCredit leased;
    const Status lease_status =
        state->pool->tryLease(state->pool_key, state->attempt_key, leased);
    if (state->on_lease_end) state->on_lease_end(lease_status);
    if (!lease_status.ok()) {
        state->lease_status = lease_status;
        if (state->permit_held) {
            state->permit_held = false;
            if (state->release_permit) state->release_permit();
        }
        const bool stopping = state->pool->stopping();
        if (lease_status.IsTooManyRequests()) {
            state->failure = stopping
                                 ? JettyLaneState::Failure::kPoolStopping
                                 : JettyLaneState::Failure::kCapacity;
        } else {
            state->failure = JettyLaneState::Failure::kHardError;
        }
        if (state->on_lease_failure) {
            state->on_lease_failure(state->failure, lease_status, stopping);
        }
        return std::nullopt;
    }

    state->leased = std::move(leased);
    state->identity = state->leased.identity;
    state->has_lease = true;
    state->failure = JettyLaneState::Failure::kNone;

    mooncake::ub_reliability::Lease out;
    out.pin = state->owner_pin;
    out.lane_context = state;
    out.context_incarnation = state->context_incarnation;
    out.lane_generation = state->leased.lease.lane().lane_generation;
    return out;
}

bool JettyLaneService::claimPost(
    const mooncake::ub_reliability::Candidate& path,
    const mooncake::ub_reliability::Lease& lease) {
    (void)path;
    JettyLaneState* state = stateOf(lease);
    if (state == nullptr || !state->pool) return false;

    std::optional<uint64_t> current_epoch;
    if (state->current_fault_epoch) {
        current_epoch = state->current_fault_epoch();
    }
    const LaneClaimResult claim = evaluateJettyLaneClaim(
        state->pool, state->pool_key, state->attempt_key, state->leased,
        state->fault_epoch_snapshot, current_epoch, state->claim_enabled);
    state->claim_evaluated = true;
    state->claim_closed = claim.closed;
    state->path_epoch_changed = claim.path_epoch_changed;
    if (!state->claim_enabled && state->on_claim_disabled) {
        state->on_claim_disabled();
    }
    if (state->on_claim_result) {
        state->on_claim_result(claim.closed, claim.path_epoch_changed);
    }
    return claim.claimed();
}

void JettyLaneService::releaseUnused(
    mooncake::ub_reliability::Lease lease) {
    JettyLaneState* state = stateOf(lease);
    if (state == nullptr || state->released) return;
    state->released = true;

    if (state->pool && state->has_lease) {
        if (auto credits = state->pool->creditLedger()) {
            credits->release(state->leased.jfc_index,
                             state->leased.jfc_credit_token);
        }
        (void)state->pool->returnOnce(std::move(state->leased.lease),
                                      /*gate_passed=*/true);
        state->has_lease = false;
        if (state->on_unused_return) state->on_unused_return();
    }
    if (state->permit_held) {
        state->permit_held = false;
        if (state->release_permit) state->release_permit();
    }
}

bool JettyLaneService::requestFence(
    mooncake::ub_reliability::AttemptToken token,
    const mooncake::ub_reliability::Lease& lease) {
    (void)token;
    JettyLaneState* state = stateOf(lease);
    if (state == nullptr || !state->pool || !state->identity.valid()) {
        return false;
    }
    const Status begun =
        state->pool->beginAsyncRetire(state->identity, "slice timeout");
    state->retire_status = begun;
    state->retire_requested = begun.ok();
    if (state->on_retire_result) state->on_retire_result(begun.ok(), begun);
    return begun.ok();
}

}  // namespace mooncake::tent::ub
