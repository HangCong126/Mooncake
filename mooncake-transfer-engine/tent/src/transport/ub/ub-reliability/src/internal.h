// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "ub_reliability/device.h"

#include <deque>
#include <unordered_map>

namespace mooncake::ub_reliability {

using Clock = std::chrono::steady_clock;

struct SendSlot {
    urma_jetty_t* jetty{};
    size_t outstanding{};
    bool flushing{};
};

struct Lane {
    Rail rail;
    urma_jfc_t* jfc{};
    urma_jfr_t* jfr{};
    std::vector<SendSlot> slots;
    size_t cursor{};
    bool eligible{true};
    bool draining{};
    bool awaiting_peer{};
    uint64_t generation{1};
    bool rx_error{};
    uint64_t epoch{1};
    size_t sends{}, receives{};

    bool create(size_t count);
    int release();
    void flush();
};

template <class T>
struct Mapping {
    T logical{};
    std::vector<T*> physical;
    int (*destroy)(T*);
    bool closing{};

    int release() {
        closing = true;
        while (!physical.empty()) {
            int rc = destroy(physical.back());
            if (rc) return rc;
            physical.pop_back();
        }
        return 0;
    }
};

using Segment = Mapping<urma_target_seg_t>;
using Target = Mapping<urma_target_jetty_t>;

struct Pending : std::enable_shared_from_this<Pending> {
    bool receive{}, via_jfr{}, notify{}, done{}, pooled{};
    size_t slot{};
    size_t index{};
    AttemptToken token{};
    uint64_t cookie{};
    uint64_t bytes{};
    Clock::time_point posted{};
    urma_jfs_wr_t tx{};
    urma_jfr_wr_t rx{};
    urma_cr_t cr{};
    std::vector<urma_sge_t> src, dst;
    std::shared_ptr<Target> target;
    std::vector<std::shared_ptr<Segment>> segments;
    int result{};
};

struct Device::Impl final : PooledHost, PooledLanePool {
    mutable std::mutex lock;
    Options options;
    std::vector<Lane> lanes;
    size_t active{};
    bool needs_peer_confirmation{};
    bool ordered{}, stopping{}, closed{};
    uint64_t peer_epoch{}, sequence{};
    Clock::time_point next_probe{};
    PooledReliability engine;

    std::unordered_map<urma_target_seg_t*, std::shared_ptr<Segment>> segments;
    std::unordered_map<urma_target_jetty_t*, std::shared_ptr<Target>> targets;
    std::unordered_map<AttemptToken, std::shared_ptr<Pending>> pending;
    std::deque<std::shared_ptr<Pending>> sends, receives;
    bool prefer_recv{};

    int release();
    int mapSgl(Pending& p, urma_sg_t& sg, std::vector<urma_sge_t>& copy,
               bool remote, uint64_t& total);
    int prepare(Pending& p, const urma_jfs_wr_t* tx, const urma_jfr_wr_t* rx);
    std::optional<size_t> selectPath(bool peer_handshake) const;
    int submit(const urma_jfs_wr_t* tx, const urma_jfr_wr_t* rx, bool via_jfr);
    template <class Wr>
    int chain(Wr* wr, Wr** bad, bool via_jfr);
    void fault(size_t index);
    void progress();
    void complete(size_t index, const urma_cr_t& cr);
    void settle(AttemptToken token);
    void stop();

    std::optional<Lease> tryLease(const Candidate&, const Request&) override;
    bool claimPost(const Candidate&, const Lease&) override;
    void releaseUnused(Lease) override;
    bool requestFence(AttemptToken, const Lease&) override;
    PostAcceptance post(AttemptToken, const Candidate&, const Request&,
                        const Lease&) override;
    void abandonAttempt(const Request&) override {}
};

}  // namespace mooncake::ub_reliability
