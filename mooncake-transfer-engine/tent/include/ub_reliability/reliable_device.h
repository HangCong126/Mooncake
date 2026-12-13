// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace mooncake::ub_reliability {

inline constexpr char kDeviceName[] = "reliable_dev";

struct DeviceStats {
    uint64_t ready_selections{0};
    uint64_t graph_builds{0};
};

// Lexicographic path score. Capacity is a hard preference, topology locality
// remains the primary policy choice, and live pressure breaks ties before
// learned bandwidth. The deterministic tail makes concurrent workers agree on
// an order while retry_order rotates otherwise-equivalent rails on retry.
struct PathScore {
    bool quota_available{false};
    size_t topology_rank{std::numeric_limits<size_t>::max()};
    double normalized_inflight{1.0};
    double normalized_quota_wrs{1.0};
    // W3 D-11 renamed these from endpoint_outstanding_{wrs,bytes}: the value no
    // longer comes from the endpoint (which resets on every generation change)
    // but from the per-path in-flight ledger. The rename makes the source
    // change impossible to miss in review.
    uint64_t path_inflight_wrs{0};
    uint64_t path_inflight_bytes{0};
    bool has_bandwidth_sample{false};
    double ewma_bandwidth_bytes_per_second{-1.0};
    size_t retry_order{0};
    int local_topology_id{-1};
    int remote_device_id{-1};
    // C04: aggregated in-flight load of every path in this process that
    // references the same imported target. Populated from the path registry
    // for pooled RM only; zero everywhere else, so the legacy ordering is
    // unchanged. Declared last so the existing positional initializers stay
    // valid.
    uint64_t target_inflight_wrs{0};
    uint64_t target_inflight_bytes{0};
};

[[nodiscard]] inline bool betterPathScore(
    const PathScore& lhs, const PathScore& rhs) noexcept {
    if (lhs.quota_available != rhs.quota_available) return lhs.quota_available;
    if (lhs.topology_rank != rhs.topology_rank)
        return lhs.topology_rank < rhs.topology_rank;
    if (lhs.normalized_inflight != rhs.normalized_inflight)
        return lhs.normalized_inflight < rhs.normalized_inflight;
    if (lhs.normalized_quota_wrs != rhs.normalized_quota_wrs)
        return lhs.normalized_quota_wrs < rhs.normalized_quota_wrs;
    if (lhs.path_inflight_wrs != rhs.path_inflight_wrs) {
        return lhs.path_inflight_wrs < rhs.path_inflight_wrs;
    }
    if (lhs.path_inflight_bytes != rhs.path_inflight_bytes) {
        return lhs.path_inflight_bytes < rhs.path_inflight_bytes;
    }
    // C04: aggregate pressure of every path sharing the same imported target,
    // applied after the path's own pressure and before learned bandwidth.
    if (lhs.target_inflight_wrs != rhs.target_inflight_wrs) {
        return lhs.target_inflight_wrs < rhs.target_inflight_wrs;
    }
    if (lhs.target_inflight_bytes != rhs.target_inflight_bytes) {
        return lhs.target_inflight_bytes < rhs.target_inflight_bytes;
    }
    if (lhs.has_bandwidth_sample != rhs.has_bandwidth_sample)
        return lhs.has_bandwidth_sample;
    if (lhs.has_bandwidth_sample && lhs.ewma_bandwidth_bytes_per_second !=
                                        rhs.ewma_bandwidth_bytes_per_second) {
        return lhs.ewma_bandwidth_bytes_per_second >
               rhs.ewma_bandwidth_bytes_per_second;
    }
    if (lhs.retry_order != rhs.retry_order)
        return lhs.retry_order < rhs.retry_order;
    if (lhs.local_topology_id != rhs.local_topology_id)
        return lhs.local_topology_id < rhs.local_topology_id;
    return lhs.remote_device_id < rhs.remote_device_id;
}

// Each host populates its own edge handles. The graph owns neither a host
// endpoint nor a native handle. The host evaluates live gates before post.
template <typename Edge>
class ReadyPaths {
   public:
    struct Graph {
        std::string locality;
        uint64_t device_mask{0};
        uint64_t peer{0};
        uint64_t endpoint_epoch{0};
        uint64_t health_epoch{0};
        uint64_t publication_revision{0};
        uint64_t peer_endpoint_epoch{0};
        uint64_t refresh_at_ns{0};
        std::vector<Edge> edges;
    };

    [[nodiscard]] std::shared_ptr<const Graph> find(
        std::string_view locality, uint64_t device_mask, uint64_t peer,
        uint64_t endpoint_epoch, uint64_t health_epoch, uint64_t now_ns,
        uint64_t publication_revision = 0,
        uint64_t peer_endpoint_epoch = 0) const {
        auto graph = slots_[slot(locality, device_mask, peer)].load(
            std::memory_order_acquire);
        if (!graph || graph->locality != locality ||
            graph->device_mask != device_mask || graph->peer != peer ||
            graph->endpoint_epoch != endpoint_epoch ||
            graph->health_epoch != health_epoch ||
            graph->publication_revision != publication_revision ||
            graph->peer_endpoint_epoch != peer_endpoint_epoch ||
            (graph->refresh_at_ns != 0 && now_ns >= graph->refresh_at_ns)) {
            return {};
        }
        return graph;
    }

    void publish(std::shared_ptr<const Graph> graph) {
        auto& target = slots_[slot(graph->locality, graph->device_mask,
                                   graph->peer)];
        target.store(std::move(graph), std::memory_order_release);
    }

    void invalidate(std::shared_ptr<const Graph> graph) {
        auto& target = slots_[slot(graph->locality, graph->device_mask,
                                   graph->peer)];
        // A different worker may already have published a replacement.
        target.compare_exchange_strong(graph, {}, std::memory_order_acq_rel);
    }

    // Evaluate each ready edge once. A warm submission needs neither a
    // candidate array nor a sort to identify the lowest-pressure edge.
    template <typename Choice, typename Evaluate, typename Better>
    [[nodiscard]] static std::optional<Choice> select(const Graph& graph,
                                                      Evaluate evaluate,
                                                      Better better) {
        std::optional<Choice> best;
        for (const auto& edge : graph.edges) {
            auto candidate = evaluate(edge);
            if (candidate && (!best || better(*candidate, *best))) {
                best = std::move(candidate);
            }
        }
        return best;
    }

   private:
    static constexpr size_t kSlots = 4;

    static size_t slot(std::string_view locality, uint64_t mask, uint64_t peer) {
        const size_t key = std::hash<std::string_view>{}(locality);
        return (key ^ std::hash<uint64_t>{}(mask) ^
                (std::hash<uint64_t>{}(peer) << 1)) % kSlots;
    }

    std::array<std::atomic<std::shared_ptr<const Graph>>, kSlots> slots_{};
};

}  // namespace mooncake::ub_reliability
