// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "ub_reliability/core/path_score.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace mooncake::tent::ub {

inline constexpr char kDeviceName[] = "reliable_dev";

struct DeviceStats {
    uint64_t ready_selections{0};
    uint64_t graph_builds{0};
};

using ub_reliability::core::PathScore;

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

   private:
    static constexpr size_t kSlots = 4;

    static size_t slot(std::string_view locality, uint64_t mask, uint64_t peer) {
        const size_t key = std::hash<std::string_view>{}(locality);
        return (key ^ std::hash<uint64_t>{}(mask) ^
                (std::hash<uint64_t>{}(peer) << 1)) % kSlots;
    }

    std::array<std::atomic<std::shared_ptr<const Graph>>, kSlots> slots_{};
};

}  // namespace mooncake::tent::ub
