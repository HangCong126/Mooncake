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

    rel::PooledLanePool* lanePoolFor(const rel::Candidate&,
                                     const rel::Request&) override {
        return &lane;
    }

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

rel::Candidate candidate(rel::PathId id, uint64_t generation = 1,
                         size_t rank = 0) {
    rel::Candidate result;
    result.id = id;
    result.generation = generation;
    result.score.quota_available = true;
    result.score.topology_rank = rank;
    return result;
}

void testPhysicalGateAndRanking() {
    rel::PooledReliability core;
    expect(!core.publishPath({1, 1, 1, false,
                              rel::PathHealth::kEligible}));
    expect(core.publishPath({1, 1, 1, true,
                             rel::PathHealth::kEligible}));
    expect(core.publishPath({2, 1, 1, true,
                             rel::PathHealth::kEligible}));
    expect(!core.publishPath({2, 1, 1, true,
                              rel::PathHealth::kFaulted}));
    std::vector<rel::Candidate> choices{candidate(1, 1, 4),
                                         candidate(2, 1, 0),
                                         candidate(3)};
    auto ranked = core.rankPaths(choices);
    expect(ranked.size() == 2 && ranked[0].id == 2 && ranked[1].id == 1);
    FakeHost host(core);
    host.deny_path = 2;
    host.inline_completion = true;
    auto result = core.submit(choices, {11, 64, rel::Operation::kSend}, host);
    expect(result.code == rel::SubmitCode::kSubmitted && result.path == 1);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kSucceeded &&
           settled->lease_disposition == rel::LeaseDisposition::kReturn &&
           settled->responsibility_ended);
    expect(host.posts == 1);
}

void testUnknownAndStopRequireFence() {
    rel::PooledReliability core;
    expect(core.publishPath({7, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.acceptance = rel::PostAcceptance::kUnknown;
    auto path = candidate(7);
    auto result = core.submit(std::span(&path, 1),
                              {12, 512, rel::Operation::kWrite}, host);
    expect(result.code == rel::SubmitCode::kSubmitted);
    expect(core.needsFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    core.beginStop();
    expect(core.openAttempts().size() == 1);
    expect(core.requestFence(result.token, host));
    expect(host.fence_requests == 1);
    auto settled = core.tryFinalize(result.token, false);
    expect(settled && settled->execution == rel::Execution::kUnknown &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire &&
           settled->responsibility_ended);
    expect(core.openAttempts().empty());
    core.onCompletion(result.token, true, 512);
    expect(core.lateCompletions() == 1);
    expect(core.submit(std::span(&path, 1),
                       {13, 1, rel::Operation::kRead}, host)
               .code == rel::SubmitCode::kStopping);
}

void testContradictionAndDuplicate() {
    rel::PooledReliability core;
    expect(core.publishPath({8, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.acceptance = rel::PostAcceptance::kNotAccepted;
    auto path = candidate(8);
    auto result = core.submit(std::span(&path, 1),
                              {14, 8, rel::Operation::kRead}, host);
    core.onCompletion(result.token, true, 8);
    expect(core.needsFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    expect(core.requestFence(result.token, host));
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kUnknown &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);

    host.acceptance = rel::PostAcceptance::kAccepted;
    result = core.submit(std::span(&path, 1),
                         {15, 8, rel::Operation::kRead}, host);
    core.onCompletion(result.token, true, 8);
    core.onCompletion(result.token, true, 8);
    expect(core.needsFence(result.token));
    expect(!core.tryFinalize(result.token, true));
    expect(core.requestFence(result.token, host));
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
    auto result = core.submit(std::span(&path, 1),
                              {16, 32, rel::Operation::kSend}, host);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kNotExecuted &&
           settled->lease_disposition == rel::LeaseDisposition::kReturn);

    host.acceptance = rel::PostAcceptance::kAccepted;
    host.inline_completion = true;
    result = core.submit(std::span(&path, 1),
                         {17, 32, rel::Operation::kSend}, host);
    expect(core.publishPath({9, 1, 2, true,
                             rel::PathHealth::kFaulted}));
    settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kSucceeded &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);
    expect(core.rankPaths(std::span(&path, 1)).empty());
    expect(core.publishPath({9, 2, 3, true,
                             rel::PathHealth::kEligible}));
    expect(core.rankPaths(std::span(&path, 1)).empty());
    path.generation = 2;
    expect(core.rankPaths(std::span(&path, 1)).size() == 1);
}

void testFaultBetweenSelectionAndPost() {
    rel::PooledReliability core;
    expect(core.publishPath({10, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.fault_during_lease = true;
    auto path = candidate(10);
    auto result = core.submit(std::span(&path, 1),
                              {18, 1, rel::Operation::kRead}, host);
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
    auto result = core.submit(std::span(&path, 1),
                              {19, 4, rel::Operation::kWrite}, host);
    core.onHandlerEnter(result.token);
    expect(!core.tryFinalize(result.token, true));
    expect(!core.requestFence(result.token, host));
    expect(host.fence_requests == 1);
    host.fence_schedules = true;
    expect(core.requestFence(result.token, host));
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
    auto result = core.submit(std::span(&path, 1),
                              {20, 4096, rel::Operation::kRead}, host);
    core.onCompletion(result.token, true, std::nullopt);
    auto settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kFailed &&
           settled->lease_disposition == rel::LeaseDisposition::kRetire);

    rel::Request proven{21, 4096, rel::Operation::kRead};
    proven.length_policy = rel::LengthPolicy::kSuccessImpliesFullLength;
    result = core.submit(std::span(&path, 1), proven, host);
    core.onCompletion(result.token, true, std::nullopt);
    settled = core.tryFinalize(result.token, true);
    expect(settled && settled->execution == rel::Execution::kSucceeded &&
           settled->lease_disposition == rel::LeaseDisposition::kReturn);
}

void testAbandonStopsCandidateFallback() {
    rel::PooledReliability core;
    expect(core.publishPath({13, 1, 1, true,
                             rel::PathHealth::kEligible}));
    expect(core.publishPath({14, 1, 1, true,
                             rel::PathHealth::kEligible}));
    FakeHost host(core);
    host.claim_ok = false;
    std::vector<rel::Candidate> paths{candidate(13, 1, 0),
                                       candidate(14, 1, 1)};
    const auto result = core.submit(paths,
                                    {22, 64, rel::Operation::kWrite}, host);
    expect(result.code == rel::SubmitCode::kUnavailable);
    expect(host.lease_calls == 1 && host.posts == 0 &&
           host.unused_releases == 1 && host.abandoned_attempts == 1);
}

}  // namespace

int main() {
    testPhysicalGateAndRanking();
    testUnknownAndStopRequireFence();
    testContradictionAndDuplicate();
    testRollbackAndPathFault();
    testFaultBetweenSelectionAndPost();
    testFenceRetryAndHandlerLifetime();
    testUnreportedLengthNeedsProviderProof();
    testAbandonStopsCandidateFallback();
}
