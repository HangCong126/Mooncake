// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "ub_reliability/pooled_host_api.h"

#include <memory>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace rel = mooncake::ub_reliability;

namespace {

void expect(bool condition) {
    if (!condition) throw std::runtime_error("pooled host API assertion failed");
}

struct FakeHost;

// Module-owned lane service stand-in: lease, claim, return and fence live
// here, not on PooledHost.
struct FakeLanePool final : rel::PooledLanePool {
    explicit FakeLanePool(FakeHost& owner) : host(owner) {}

    std::optional<rel::Lease> tryLease(const rel::Candidate& path,
                                       const rel::Request&) override;
    bool claimPost(const rel::Candidate&, const rel::Lease&) override;
    void releaseUnused(rel::Lease lease) override;
    bool requestFence(rel::AttemptToken token,
                      const rel::Lease& lease) override;

    FakeHost& host;
};

struct FakeHost final : rel::PooledHost {
    explicit FakeHost(rel::PooledReliability& owner)
        : owner(owner), lane(*this) {}

    rel::PostAcceptance post(rel::AttemptToken token, const rel::Candidate&,
                             const rel::Request& request,
                             const rel::Lease&) override {
        ++posts;
        if (inline_completion) {
            owner.onCompletion(token, true, request.length);
        }
        return acceptance;
    }

    void abandonAttempt(const rel::Request& request) override {
        (void)request;
        ++abandoned_attempts;
    }

    rel::PooledReliability& owner;
    FakeLanePool lane;
    rel::PostAcceptance acceptance{rel::PostAcceptance::kAccepted};
    rel::PathId deny_path{0};
    bool inline_completion{false};
    bool fault_during_lease{false};
    bool claim_ok{true};
    bool fence_schedules{true};
    int lease_calls{0};
    int posts{0};
    int unused_releases{0};
    int abandoned_attempts{0};
    int fence_requests{0};
};

std::optional<rel::Lease> FakeLanePool::tryLease(const rel::Candidate& path,
                                                 const rel::Request&) {
    ++host.lease_calls;
    if (host.deny_path == path.id) return std::nullopt;
    if (host.fault_during_lease) {
        expect(host.owner.publishPath({path.id, path.generation, 2, true,
                                       rel::PathHealth::kFaulted}));
    }
    return rel::Lease{std::make_shared<int>(1), nullptr, 9, 1};
}

bool FakeLanePool::claimPost(const rel::Candidate&, const rel::Lease&) {
    return host.claim_ok;
}

void FakeLanePool::releaseUnused(rel::Lease lease) {
    expect(lease.pin != nullptr);
    ++host.unused_releases;
}

bool FakeLanePool::requestFence(rel::AttemptToken token,
                                const rel::Lease& lease) {
    expect(lease.valid());
    ++host.fence_requests;
    if (host.fence_schedules) host.owner.onFence(token);
    return host.fence_schedules;
}

rel::Candidate candidate(rel::PathId id, uint64_t generation = 1) {
    rel::Candidate result;
    result.id = id;
    result.generation = generation;
    return result;
}

void testPhysicalGateAndSelectedPath() {
    rel::PooledReliability core;
    expect(!core.publishPath({1, 1, 1, false,
                              rel::PathHealth::kEligible}));
    expect(core.publishPath({1, 1, 1, true,
                             rel::PathHealth::kEligible}));
    expect(core.publishPath({2, 1, 1, true,
                             rel::PathHealth::kEligible}));
    expect(!core.publishPath({2, 1, 1, true,
                              rel::PathHealth::kFaulted}));
    FakeHost host(core);
    host.inline_completion = true;
    auto selected = candidate(2);
    auto result = core.submit(selected, {11, 64, rel::Operation::kSend},
                              host.lane, host);
    expect(result.code == rel::SubmitCode::kSubmitted && result.path == 2);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kSucceeded &&
           settled->lease_disposition == rel::LeaseDisposition::kReturn &&
           settled->responsibility_ended);
    expect(host.posts == 1);
    host.deny_path = 2;
    expect(core.submit(selected, {23, 64, rel::Operation::kSend}, host.lane,
                       host)
               .code == rel::SubmitCode::kUnavailable);
    expect(host.posts == 1 && host.lease_calls == 2);
    expect(core.submit(candidate(3), {24, 64, rel::Operation::kSend},
                       host.lane, host)
               .code == rel::SubmitCode::kUnavailable);
    expect(host.lease_calls == 2);
}

void testUnknownAndStopRequireFence() {
    rel::PooledReliability core;
    expect(core.publishPath({7, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.acceptance = rel::PostAcceptance::kUnknown;
    auto path = candidate(7);
    auto result = core.submit(path,
                              {12, 512, rel::Operation::kWrite}, host.lane, host);
    expect(result.code == rel::SubmitCode::kSubmitted);
    expect(core.needsFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    core.beginStop();
    expect(core.openAttempts().size() == 1);
    expect(core.requestFence(result.token));
    expect(host.fence_requests == 1);
    auto settled = core.tryFinalize(result.token, false);
    expect(settled && settled->execution == rel::Execution::kUnknown &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire &&
           settled->responsibility_ended);
    expect(core.openAttempts().empty());
    core.onCompletion(result.token, true, 512);
    expect(core.lateCompletions() == 1);
    expect(core.submit(path,
                       {13, 1, rel::Operation::kRead}, host.lane, host)
               .code == rel::SubmitCode::kStopping);
}

void testContradictionAndDuplicate() {
    rel::PooledReliability core;
    expect(core.publishPath({8, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.acceptance = rel::PostAcceptance::kNotAccepted;
    auto path = candidate(8);
    auto result = core.submit(path,
                              {14, 8, rel::Operation::kRead}, host.lane, host);
    core.onCompletion(result.token, true, 8);
    expect(core.needsFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    expect(core.requestFence(result.token));
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kUnknown &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);

    host.acceptance = rel::PostAcceptance::kAccepted;
    result = core.submit(path,
                         {15, 8, rel::Operation::kRead}, host.lane, host);
    core.onCompletion(result.token, true, 8);
    core.onCompletion(result.token, true, 8);
    expect(core.needsFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    expect(core.requestFence(result.token));
    settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kUnknown &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);
}

void testRollbackAndPathFault() {
    rel::PooledReliability core;
    expect(core.publishPath({9, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    auto path = candidate(9);
    host.acceptance = rel::PostAcceptance::kNotAccepted;
    auto result = core.submit(path,
                              {16, 32, rel::Operation::kSend}, host.lane, host);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kNotExecuted &&
           settled->lease_disposition == rel::LeaseDisposition::kReturn);

    host.acceptance = rel::PostAcceptance::kAccepted;
    host.inline_completion = true;
    result = core.submit(path,
                         {17, 32, rel::Operation::kSend}, host.lane, host);
    expect(core.publishPath({9, 1, 2, true,
                             rel::PathHealth::kFaulted}));
    settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kSucceeded &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);
    expect(core.submit(path, {25, 32, rel::Operation::kSend}, host.lane,
                       host)
               .code == rel::SubmitCode::kUnavailable);
    expect(core.publishPath({9, 2, 3, true,
                             rel::PathHealth::kEligible}));
    expect(core.submit(path, {26, 32, rel::Operation::kSend}, host.lane,
                       host)
               .code == rel::SubmitCode::kUnavailable);
    path.generation = 2;
    result = core.submit(path, {27, 32, rel::Operation::kSend}, host.lane,
                         host);
    expect(result.code == rel::SubmitCode::kSubmitted);
    expect(core.tryFinalize(result.token, true).has_value());
}

void testFaultBetweenSelectionAndPost() {
    rel::PooledReliability core;
    expect(core.publishPath({10, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.fault_during_lease = true;
    auto path = candidate(10);
    auto result = core.submit(path,
                              {18, 1, rel::Operation::kRead}, host.lane, host);
    expect(result.code == rel::SubmitCode::kUnavailable && host.posts == 0 &&
           host.unused_releases == 1);
}

void testFenceRetryAndHandlerLifetime() {
    rel::PooledReliability core;
    expect(core.publishPath({11, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.acceptance = rel::PostAcceptance::kUnknown;
    host.fence_schedules = false;
    auto path = candidate(11);
    auto result = core.submit(path,
                              {19, 4, rel::Operation::kWrite}, host.lane, host);
    core.onHandlerEnter(result.token);
    expect(!core.tryFinalize(result.token, true));
    expect(!core.requestFence(result.token));
    expect(host.fence_requests == 1);
    host.fence_schedules = true;
    expect(core.requestFence(result.token));
    expect(host.fence_requests == 2);
    expect(!core.tryFinalize(result.token, true));
    core.onHandlerExit(result.token);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->responsibility_ended &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);
}

void testUnreportedLengthNeedsProviderProof() {
    rel::PooledReliability core;
    expect(core.publishPath({12, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    auto path = candidate(12);
    auto result = core.submit(path,
                              {20, 4096, rel::Operation::kRead}, host.lane, host);
    core.onCompletion(result.token, true, std::nullopt);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kFailed &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);

    rel::Request proven{21, 4096, rel::Operation::kRead};
    proven.length_policy = rel::LengthPolicy::kSuccessImpliesFullLength;
    result = core.submit(path, proven, host.lane, host);
    core.onCompletion(result.token, true, std::nullopt);
    settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kSucceeded &&
           settled->lease_disposition == rel::LeaseDisposition::kReturn);
}

void testClaimFailureReleasesSelectedLane() {
    rel::PooledReliability core;
    expect(core.publishPath({13, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.claim_ok = false;
    const auto result = core.submit(candidate(13),
                                    {22, 64, rel::Operation::kWrite},
                                    host.lane, host);
    expect(result.code == rel::SubmitCode::kUnavailable);
    expect(host.lease_calls == 1 && host.posts == 0 &&
           host.unused_releases == 1 && host.abandoned_attempts == 1);
}

}  // namespace

int main() {
    testPhysicalGateAndSelectedPath();
    testUnknownAndStopRequireFence();
    testContradictionAndDuplicate();
    testRollbackAndPathFault();
    testFaultBetweenSelectionAndPost();
    testFenceRetryAndHandlerLifetime();
    testUnreportedLengthNeedsProviderProof();
    testClaimFailureReleasesSelectedLane();
}
