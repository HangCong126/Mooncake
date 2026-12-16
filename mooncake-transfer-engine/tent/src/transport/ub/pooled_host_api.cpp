// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

// TENT adapter. A path identity survives endpoint replacement, but a lease
// is valid only for the endpoint generation that was published with it.
#include "tent/transport/ub/pooled_plane.h"

namespace mooncake::tent::ub {

bool PooledPlane::pathIdFor(const UbPostPath& path, pooled::PathId& out) {
    if (path.local_topology_id < 0 || path.remote_device_id < 0 ||
        path.endpoint_generation == 0) {
        return false;
    }
    uint64_t id = 0xcbf29ce484222325ULL;
    const auto mix = [&id](uint64_t value) {
        id ^= value;
        id *= 0x100000001b3ULL;
    };
    mix(static_cast<uint64_t>(static_cast<uint32_t>(path.local_topology_id)));
    mix(static_cast<uint64_t>(path.remote_segment_id));
    mix(static_cast<uint64_t>(static_cast<uint32_t>(path.remote_device_id)));
    if (id == 0) id = 1;
    out = id;
    return true;
}

void PooledPlane::publishEligible(const UbPostPath& path) {
    pooled::PathId id = 0;
    if (!pathIdFor(path, id)) return;
    (void)core_.observePath({id, path.endpoint_generation},
                            pooled::PathHealth::kEligible);
}

void PooledPlane::publishFaulted(const UbPostPath& path) {
    pooled::PathId id = 0;
    if (!pathIdFor(path, id)) return;
    (void)core_.observePath({id, path.endpoint_generation},
                            pooled::PathHealth::kFaulted);
}

}  // namespace mooncake::tent::ub
