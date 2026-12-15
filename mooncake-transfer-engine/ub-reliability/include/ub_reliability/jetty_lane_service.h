// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Module-owned pooled send-lane service.
//
// The pooled send Jetty stack (SendJettyPool), shared-JFC credit ledger,
// post-right claim and provider-verifiable async drain are reliability-module
// capabilities. This service implements ub_reliability::PooledLanePool on top
// of them. A transport host only binds one JettyLaneState per attempt and
// performs its own native WR post; it never reimplements pooling, credit
// release, claim gating or lane retirement.

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>

#include "ub_reliability/pooled_host_api.h"
#include "ub_reliability/send_jetty_pool.h"
#include "ub_reliability/status.h"

namespace mooncake::tent::ub {

// Per-attempt binding the host adapter fills before entering the core. The
// core carries a pointer to it through Request::lane_context and
// Lease::lane_context; owner_pin keeps the host attempt context alive while
// the core holds the lease.
struct JettyLaneState {
    std::shared_ptr<SendJettyPool> pool;
    PoolKey pool_key{};
    AttemptKey attempt_key{};
    uint64_t context_incarnation{0};
    uint64_t fault_epoch_snapshot{0};

    LeaseWithCredit leased;
    PooledLeaseIdentity identity{};
    bool has_lease{false};
    bool permit_held{false};
    bool released{false};

    enum class Failure : uint8_t {
        kNone = 0,
        kTaskPermit,    // host admission permit exhausted (capacity pressure)
        kCapacity,      // pool/credit capacity miss (defer)
        kPoolStopping,  // pool is stopping (cancel the attempt)
        kHardError,     // real lease error (consume retry)
    };
    Failure failure{Failure::kNone};
    Status lease_status;

    ClaimClosed claim_closed{ClaimClosed::kNone};
    bool claim_evaluated{false};
    bool path_epoch_changed{false};
    bool claim_enabled{true};
    bool retire_requested{false};
    Status retire_status;

    // Keeps the host attempt context alive through Lease::pin.
    std::shared_ptr<void> owner_pin;
    // Host admission permit (for example TENT's task-level K slot).
    std::function<bool()> acquire_permit;
    std::function<void()> release_permit;
    // Current host path fault epoch; sampled before the lease and compared at
    // claim time.
    std::function<uint64_t()> current_fault_epoch;
    // Observation hooks so the host adapter keeps its counters and logs
    // without owning any pooling decision.
    std::function<void()> on_lease_attempt;
    std::function<void(const Status&)> on_lease_end;
    std::function<void(Failure, const Status&, bool)> on_lease_failure;
    std::function<void()> on_claim_disabled;
    std::function<void(ClaimClosed, bool)> on_claim_result;
    std::function<void()> on_unused_return;
    std::function<void(bool, const Status&)> on_retire_result;
};

struct LaneClaimResult {
    ClaimClosed closed{ClaimClosed::kNone};
    bool path_epoch_changed{false};

    [[nodiscard]] bool claimed() const noexcept {
        return closed == ClaimClosed::kNone && !path_epoch_changed;
    }
};

// Shared claim decision: host epoch comparison plus the pool's synchronized
// verdict. When claim_enabled is false only the stop check and epoch compare
// run (the historical rollback lever).
[[nodiscard]] LaneClaimResult evaluateJettyLaneClaim(
    const std::shared_ptr<SendJettyPool>& pool, const PoolKey& pool_key,
    const AttemptKey& attempt_key, const LeaseWithCredit& leased,
    uint64_t fault_epoch_snapshot,
    std::optional<uint64_t> current_fault_epoch, bool claim_enabled);

class JettyLaneService final : public mooncake::ub_reliability::PooledLanePool {
   public:
    static JettyLaneState* stateOf(
        const mooncake::ub_reliability::Lease& lease) noexcept;
    static JettyLaneState* stateOf(
        const mooncake::ub_reliability::Request& request) noexcept;

    std::optional<mooncake::ub_reliability::Lease> tryLease(
        const mooncake::ub_reliability::Candidate& path,
        const mooncake::ub_reliability::Request& request) override;
    bool claimPost(const mooncake::ub_reliability::Candidate& path,
                   const mooncake::ub_reliability::Lease& lease) override;
    void releaseUnused(mooncake::ub_reliability::Lease lease) override;
    bool requestFence(mooncake::ub_reliability::AttemptToken token,
                      const mooncake::ub_reliability::Lease& lease) override;
};

}  // namespace mooncake::tent::ub
