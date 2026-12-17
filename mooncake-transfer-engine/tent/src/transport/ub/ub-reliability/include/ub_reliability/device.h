// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cerrno>
#include <chrono>
#include <functional>
#include <memory>
#include <vector>

#include <urma_api.h>
#include "ub_reliability/pooled_host_api.h"

namespace mooncake::ub_reliability {

// One verified physical rail per entry. Descriptors exchanged with the peer
// must be in the same rail order. The context is pinned until close succeeds.
struct Rail {
    PathId id{};
    std::shared_ptr<urma_context_t> context;
    urma_jfc_cfg_t jfc{};
    urma_jfr_cfg_t jfr{};
    urma_jetty_cfg_t jetty{};
    // Lower ranks are preferred at bootstrap and during failover.
    size_t topology_rank{};
};

struct Options {
    uint32_t logical_id{1};
    // Per rail, in addition to the stable advertised Jetty for ordered I/O.
    uint16_t send_jettys_per_rail{6};
    std::chrono::milliseconds send_timeout{0};
    std::chrono::milliseconds probe_interval{1000};
    // Optional host probe, called only on verification/recovery. Return the
    // native probe CQE, never a business CQE or a boolean health snapshot.
    std::function<urma_cr_status_t(PathId)> probe;
    // True ONLY after provider proof that no DMA or CQE can follow on either
    // queue. A timer or a successful modify-to-error is not such proof.
    std::function<bool(PathId, urma_jetty_t*, urma_jfr_t*, urma_jfc_t*)>
        drained;
    // Publish a dedicated remote-write probe area. TENT selects this using
    // transports/ub/probe/enabled. Native callers exchange probeSegments() in
    // the same rail order as jettyIds().
    bool native_probe{false};
    std::chrono::milliseconds probe_timeout{1000};
    std::chrono::milliseconds probe_backoff_max{30000};
    uint32_t probe_retire_interval{8};  // Repeated local access failures.
    // For independent, signalled reads and writes with unique cookies.
    // TENT matches tokens individually. Native callers retain FIFO by default.
    bool unordered_pool_completions{false};
    // Probe-only RM sends directly through each rail's advertised Jetty.
    bool pool_enabled{true};
    std::chrono::milliseconds refill_interval{50};
};

enum class PathState {
    kReady,
    kFaulted,
    kDraining,
    kRetired,
    kAwaitingPeer,
    kMissing
};

struct Peer {
    urma_rjetty_t jetty{};
    urma_token_t token{};
    urma_seg_t probe_segment{};
};

struct RemoteSegment {
    urma_seg_t segment{};
    urma_token_t token{};
    urma_import_seg_flag_t flag{};
    uint64_t address{};
};

// One ordered logical RM Jetty, shared receive queue and completion queue.
// Use one instance per independent socket/qpair. The host owns bootstrap and
// buffers. Methods are serialized. Do not destroy before close() succeeds.
class Device final {
   public:
    static std::unique_ptr<Device> create(std::vector<Rail> rails,
                                          Options options = {});
    ~Device();
    Device(const Device&) = delete;
    Device& operator=(const Device&) = delete;

    std::vector<urma_jetty_id_t> jettyIds() const;
    std::vector<urma_seg_t> probeSegments() const;
    urma_target_jetty_t* importJetty(std::vector<Peer> peers);
    int unimportJetty(urma_target_jetty_t* target);
    urma_target_seg_t* registerSegment(std::vector<urma_seg_cfg_t> configs);
    std::vector<urma_seg_t> descriptors(urma_target_seg_t* local) const;
    urma_target_seg_t* importSegment(std::vector<RemoteSegment> remote);
    int releaseSegment(urma_target_seg_t* segment);

    // bad_wr points into the caller's chain. Only the prefix before it was
    // consumed. Ambiguous posts are owned by the device until settled.
    int postJettySendWr(urma_jfs_wr_t* wr, urma_jfs_wr_t** bad_wr);
    int postJettyRecvWr(urma_jfr_wr_t* wr, urma_jfr_wr_t** bad_wr);
    int postJfrWr(urma_jfr_wr_t* wr, urma_jfr_wr_t** bad_wr);
    int pollJfc(int count, urma_cr_t* records);

    PathId activePath() const;
    PathState pathState(PathId id) const;
    // Peer-scoped availability is independent of local queue health.
    PathState pathState(PathId id, urma_target_jetty_t* target) const;
    int reportFault(PathId id);
    // Explicit local availability notifications are distinct from remote
    // path probes. A drained or retired queue requires rebuild/activation.
    int reportRecovery(PathId id);
    // Once drained, release old target handles, rebuild the local queues,
    // exchange jettyIds again and import fresh peer descriptors before
    // activate.
    int rebuildPath(PathId id);
    // Zero while draining or if no path can be proposed. Exchange the
    // module's proposal with the peer before moving an ordered connection.
    PathId proposedPath() const;
    // Confirm the agreed proposal after both sides quiesce the old epoch.
    // Any other healthy ID is rejected with ESTALE. Repost receives once.
    int activate(PathId id, uint64_t peer_epoch);
    void beginStop();
    // EBUSY while completions remain. Continue polling, then retry close.
    int close();

   private:
    struct Impl;
    explicit Device(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::ub_reliability
