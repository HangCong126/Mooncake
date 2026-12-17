// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "edge_invalid_tracker.h"
#include <array>
#include <algorithm>
#include <tuple>
#include "ub_reliability/device.h"

#include <cstdlib>
#include <deque>
#include <condition_variable>
#include <thread>
#include <unordered_map>

namespace mooncake::ub_reliability {

using Clock = std::chrono::steady_clock;

struct SendSlot {
    urma_jetty_t* jetty{};
    size_t outstanding{};
    bool flushing{};
    bool retired{}, flush_done{}, fenced{}, reset{};
    void beginFlush();
    bool drainSq();
    bool destroyRetired();
    bool quarantined{};
};

// Shared by logical Jettys bound to the same remote path. A failed local
// send slot and a failed path have separate lifetimes.
struct TargetLoad {
    uint64_t wrs{}, bytes{};
};

// The declared topology identifies a connection by local rail and remote
// EID. Rebinding a Jetty must not reset an invalidated connection.
struct DeclaredEdge {
    PathId local;
    std::array<uint8_t, 16> remote;
    bool valid() const { return local != 0; }
    bool operator<(const DeclaredEdge& other) const {
        return std::tie(local, remote) < std::tie(other.local, other.remote);
    }
};

enum class ProbePost { kStarted, kRetry, kRejected };

struct Edge {
    std::shared_ptr<TargetLoad> load;
    Peer peer;
    bool verify{}, isolated{};
    uint64_t failures{};
    uint32_t rejections{};
    Clock::time_point next{}, forget_after{};
    uint64_t wrs{}, bytes{};
    double bandwidth{-1};
    void reject(ProbePost result, Clock::time_point now,
                const Options& options);
    void observe(urma_cr_status_t status, Clock::time_point now,
                 const Options& options);
};

struct ProbeChannel;

struct Lane {
    Rail rail;
    urma_jfc_t* jfc{};
    urma_jfr_t* jfr{};
    std::vector<SendSlot> slots;
    size_t cursor{};
    size_t drain_cursor{};
    size_t idle{}, retired{}, quarantined{}, desired{}, serving{};
    Clock::time_point refill_at{};
    std::chrono::milliseconds backoff{};
    bool needsRefill() const { return retired || serving < desired; }
    bool service_edges{};
    std::vector<std::shared_ptr<Edge>> edges;
    // Slot zero publishes the receive area. Extra send channels are lazy.
    std::vector<std::unique_ptr<ProbeChannel>> probes;
    bool probing() const;
    std::shared_ptr<Edge> edgeFor(const Peer& peer);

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
    void marker(const urma_cr_t& cr);
};

// Independent JFC and receive resources. No probe consumes a business
// credit, uses an application address, or appears in the user's CQ.
struct ProbeChannel {
    Lane port;
    std::unique_ptr<void, decltype(&std::free)> memory{nullptr, std::free};
    urma_token_id_t* local_token{};
    urma_target_seg_t* local{};
    urma_target_seg_t* remote{};
    urma_target_jetty_t* target{};
    std::shared_ptr<Edge> edge;
    uint64_t token{};
    bool in_flight{}, reset{}, ambiguous{};
    Clock::time_point deadline{};
    urma_sge_t src{}, dst{};
    urma_jfs_wr_t wr{};

    bool init(const Rail& rail, const Options& opts);
    ProbePost start(const std::shared_ptr<Edge>& path, Clock::time_point now,
                    const Options& options, urma_target_seg_t* source);
    void poll(Clock::time_point now, const Options& options, bool stopping);
    int releaseRemote();
    int release();
};

template <class T>
struct Mapping {
    T logical{};
    std::vector<T*> physical;
    std::vector<size_t> lanes;
    std::vector<urma_token_id_t*> tokens;
    uint64_t incarnation{};
    int (*destroy)(T*);
    bool closing{};

    int release() {
        closing = true;
        while (!physical.empty()) {
            int rc = destroy(physical.back());
            if (rc) return rc;
            physical.pop_back();
        }
        while (!tokens.empty()) {
            if (urma_free_token_id(tokens.back()) != URMA_SUCCESS) return EBUSY;
            tokens.pop_back();
        }
        return 0;
    }
};

using Segment = Mapping<urma_target_seg_t>;
struct Target : Mapping<urma_target_jetty_t> {
    std::vector<std::shared_ptr<Edge>> edges;
};

struct Pending : std::enable_shared_from_this<Pending> {
    bool rejected{};
    bool receive{}, via_jfr{}, notify{}, done{}, routed{}, failed{}, unknown{};
    size_t route{};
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
    std::unique_ptr<ParamErrorEdgeTracker<DeclaredEdge>> param_errors;
    static DeclaredEdge key(PathId local, const Edge& edge) {
        DeclaredEdge result{local, {}};
        const auto& bytes = edge.peer.jetty.jetty_id.eid.raw;
        static_assert(sizeof(bytes) == sizeof(result.remote));
        std::copy_n(bytes, result.remote.size(), result.remote.begin());
        return result;
    }
    bool blocked(PathId local, const Edge& edge) const {
        return edge.isolated ||
               (param_errors && param_errors->invalid(key(local, edge)));
    }

    std::vector<Lane> lanes;
    size_t active{};
    bool needs_peer_confirmation{};
    bool ordered{}, stopping{}, closed{};
    uint64_t peer_epoch{}, sequence{};
    size_t rotation{};
    size_t probe_cursor{};
    // Valid only while chain() holds the device lock.
    const std::vector<uint8_t>* posting_ranks{};
    size_t send_capacity{};
    size_t businessDepth(const Lane& l) const {
        return l.rail.jfc.depth -
               (options.pool_enabled ? options.jfc_reserve : 0);
    }
    size_t routed_pending{}, failed_pending{};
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
    int chooseReadWritePath(const Target& target, size_t start,
                            const std::vector<size_t>& rejected,
                            size_t& index) const;
    void failAttempt(Pending& p, bool verify);
    void servicePaths(Clock::time_point now);
    int submit(const urma_jfs_wr_t* tx, const urma_jfr_wr_t* rx, bool via_jfr);
    template <class Wr>
    int chain(Wr* wr, Wr** bad, bool via_jfr,
              const std::vector<uint8_t>* ranks = nullptr);
    void fault(size_t index);
    int pollLane(size_t index);
    void progress();
    void maintain();
    void repair(Lane& lane);
    void refill(Lane& lane, Clock::time_point now);
    std::condition_variable wake;
    std::thread maintenance;
    ~Impl() {
        if (maintenance.joinable()) maintenance.join();
    }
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
