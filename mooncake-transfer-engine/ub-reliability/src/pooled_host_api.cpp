// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "ub_reliability/pooled_host_api.h"

#include <algorithm>
#include <utility>

namespace mooncake::ub_reliability {

bool PooledReliability::publishPath(const PathPublication& path) {
    if (path.id == 0 || path.generation == 0 || path.evidence_epoch == 0 ||
        !path.verified_physical) {
        return false;
    }
    std::lock_guard lock(mutex_);
    if (stopping_) return false;
    auto existing = paths_.find(path.id);
    if (existing != paths_.end() &&
        (path.generation < existing->second.generation ||
         (path.generation == existing->second.generation &&
          path.evidence_epoch <= existing->second.evidence_epoch))) {
        return false;
    }
    const bool replaced_generation =
        existing != paths_.end() &&
        path.generation != existing->second.generation;
    paths_[path.id] = path;
    if (path.health == PathHealth::kFaulted) {
        for (auto& [token, attempt] : attempts_) {
            (void)token;
            if (attempt.path == path.id) attempt.faulted = true;
        }
    } else if (replaced_generation) {
        // A new target generation never rehabilitates an old in-flight WR.
        for (auto& [token, attempt] : attempts_) {
            (void)token;
            if (attempt.path == path.id &&
                attempt.path_generation != path.generation) {
                attempt.faulted = true;
            }
        }
    }
    return true;
}

bool PooledReliability::eligible(const Candidate& path) const {
    const auto it = paths_.find(path.id);
    return it != paths_.end() && it->second.verified_physical &&
           it->second.health == PathHealth::kEligible &&
           it->second.generation == path.generation;
}

std::vector<Candidate> PooledReliability::rankPaths(
    std::span<const Candidate> candidates) const {
    std::vector<Candidate> ranked;
    {
        std::lock_guard lock(mutex_);
        if (stopping_) return ranked;
        ranked.reserve(candidates.size());
        for (const auto& candidate : candidates) {
            if (eligible(candidate)) ranked.push_back(candidate);
        }
    }
    std::sort(ranked.begin(), ranked.end(), [](const Candidate& lhs,
                                                 const Candidate& rhs) {
        if (betterPathScore(lhs.score, rhs.score)) return true;
        if (betterPathScore(rhs.score, lhs.score)) return false;
        return lhs.id < rhs.id;
    });
    return ranked;
}

SubmitResult PooledReliability::submit(std::span<const Candidate> candidates,
                                       const Request& request,
                                       PooledHost& host) {
    if (request.host_attempt_id == 0) return {};
    auto ranked = rankPaths(candidates);
    for (const auto& path : ranked) {
        {
            std::lock_guard lock(mutex_);
            if (stopping_) return {SubmitCode::kStopping, 0, 0};
        }
        PooledLanePool* lane_pool = host.lanePoolFor(path, request);
        if (lane_pool == nullptr) continue;
        auto leased = lane_pool->tryLease(path, request);
        if (!leased) continue;
        if (!leased->valid()) {
            lane_pool->releaseUnused(std::move(*leased));
            host.abandonAttempt(request);
            return {SubmitCode::kUnavailable, 0, 0};
        }
        bool still_eligible = false;
        {
            std::lock_guard lock(mutex_);
            still_eligible = !stopping_ && eligible(path);
        }
        if (!still_eligible) {
            lane_pool->releaseUnused(std::move(*leased));
            host.abandonAttempt(request);
            return {SubmitCode::kUnavailable, 0, 0};
        }
        if (!lane_pool->claimPost(path, *leased)) {
            lane_pool->releaseUnused(std::move(*leased));
            host.abandonAttempt(request);
            return {SubmitCode::kUnavailable, 0, 0};
        }
        AttemptToken token = 0;
        Lease post_lease;
        {
            std::lock_guard lock(mutex_);
            if (!stopping_ && eligible(path)) {
                token = next_token_++;
                Attempt attempt;
                attempt.request = request;
                attempt.path = path.id;
                attempt.path_generation = path.generation;
                attempt.lease = std::move(*leased);
                attempt.lane_pool = lane_pool;
                post_lease = attempt.lease;
                attempts_.emplace(token, std::move(attempt));
            }
        }
        if (token == 0) {
            lane_pool->releaseUnused(std::move(*leased));
            host.abandonAttempt(request);
            return {SubmitCode::kUnavailable, 0, 0};
        }
        // Registration precedes native post, so an inline CQE finds its token.
        PostAcceptance acceptance = PostAcceptance::kUnknown;
        try {
            acceptance = host.post(token, path, request, post_lease);
        } catch (...) {
            // A throwing post gives no trustworthy acceptance evidence.
        }
        {
            std::lock_guard lock(mutex_);
            auto it = attempts_.find(token);
            if (it != attempts_.end()) {
                it->second.post_returned = true;
                it->second.acceptance = acceptance;
            }
        }
        return {SubmitCode::kSubmitted, token, path.id};
    }
    std::lock_guard lock(mutex_);
    return {stopping_ ? SubmitCode::kStopping : SubmitCode::kUnavailable, 0, 0};
}

void PooledReliability::onCompletion(AttemptToken token, bool success,
                                     std::optional<uint64_t> completed_length) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it == attempts_.end()) {
        ++late_completions_;
        return;
    }
    auto& attempt = it->second;
    ++attempt.completions;
    if (attempt.completions == 1) {
        attempt.success = success;
        attempt.completed_length = completed_length;
    }
}

void PooledReliability::onFence(AttemptToken token) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it != attempts_.end()) it->second.fenced = true;
}

void PooledReliability::onHandlerEnter(AttemptToken token) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it != attempts_.end()) ++it->second.handlers;
}

void PooledReliability::onHandlerExit(AttemptToken token) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it != attempts_.end() && it->second.handlers > 0) {
        --it->second.handlers;
    }
}

void PooledReliability::reportFault(AttemptToken token) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it != attempts_.end()) it->second.faulted = true;
}

bool PooledReliability::needsFence(AttemptToken token) const {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it == attempts_.end()) return false;
    return needsFenceLocked(it->second);
}

bool PooledReliability::needsFenceLocked(const Attempt& a) const {
    if (!a.post_returned || a.fenced) return false;
    if (a.acceptance == PostAcceptance::kNotAccepted && a.completions == 0)
        return false;
    if (a.acceptance == PostAcceptance::kAccepted && a.completions == 1)
        return false;
    return a.acceptance != PostAcceptance::kAccepted || a.completions > 1 ||
           a.faulted || stopping_;
}

bool PooledReliability::requestFence(AttemptToken token, PooledHost& host) {
    (void)host;
    Lease lease;
    PooledLanePool* lane_pool = nullptr;
    {
        std::lock_guard lock(mutex_);
        auto it = attempts_.find(token);
        if (it == attempts_.end() || it->second.fence_requested ||
            !needsFenceLocked(it->second) || it->second.lane_pool == nullptr) {
            return false;
        }
        it->second.fence_requested = true;
        lease = it->second.lease;
        lane_pool = it->second.lane_pool;
    }
    bool scheduled = false;
    try {
        scheduled = lane_pool->requestFence(token, lease);
    } catch (...) {
        // The host did not confirm scheduling; allow a later retry.
    }
    if (!scheduled) {
        std::lock_guard lock(mutex_);
        auto it = attempts_.find(token);
        if (it != attempts_.end() && !it->second.fenced) {
            it->second.fence_requested = false;
        }
    }
    return scheduled;
}

std::optional<Settlement> PooledReliability::tryFinalize(AttemptToken token,
                                                          bool pool_open) {
    std::lock_guard lock(mutex_);
    auto it = attempts_.find(token);
    if (it == attempts_.end()) return std::nullopt;
    auto& a = it->second;
    if (!a.post_returned || a.handlers != 0) return std::nullopt;

    Settlement settlement;
    settlement.token = token;
    settlement.host_attempt_id = a.request.host_attempt_id;
    settlement.path = a.path;
    const bool completed_once = a.completions == 1;
    const bool valid_success =
        completed_once && a.success &&
        (a.completed_length ? *a.completed_length == a.request.length
                            : a.request.length_policy ==
                                  LengthPolicy::kSuccessImpliesFullLength);
    if (a.acceptance == PostAcceptance::kNotAccepted &&
        a.completions == 0) {
        settlement.execution = Execution::kNotExecuted;
        settlement.responsibility_ended = true;
        if (!a.faulted && pool_open && !stopping_) {
            settlement.lease_disposition = LeaseDisposition::kReturn;
        }
    } else if (a.acceptance == PostAcceptance::kAccepted && completed_once) {
        settlement.execution = valid_success ? Execution::kSucceeded
                                             : Execution::kFailed;
        settlement.responsibility_ended = true;
        if (valid_success && !a.faulted && pool_open && !stopping_) {
            settlement.lease_disposition = LeaseDisposition::kReturn;
        }
    } else {
        // Unknown acceptance, duplicate/contradictory CQE, or no CQE while
        // draining all require a provider-proven fence before ownership moves.
        if (!a.fenced) return std::nullopt;
        settlement.execution = Execution::kUnknown;
        settlement.responsibility_ended = true;
    }
    settlement.lease = std::move(a.lease);
    attempts_.erase(it);
    return settlement;
}

void PooledReliability::beginStop() {
    std::lock_guard lock(mutex_);
    stopping_ = true;
}

std::vector<AttemptToken> PooledReliability::openAttempts() const {
    std::lock_guard lock(mutex_);
    std::vector<AttemptToken> tokens;
    tokens.reserve(attempts_.size());
    for (const auto& [token, attempt] : attempts_) {
        (void)attempt;
        tokens.push_back(token);
    }
    return tokens;
}

uint64_t PooledReliability::lateCompletions() const {
    std::lock_guard lock(mutex_);
    return late_completions_;
}

}  // namespace mooncake::ub_reliability
