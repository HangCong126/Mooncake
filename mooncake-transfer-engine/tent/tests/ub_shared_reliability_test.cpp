// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <type_traits>

#include "tent/transport/ub/pooled_plane.h"
#include "ub_reliability/pooled_host_api.h"

namespace {
namespace rel = mooncake::ub_reliability;
namespace ub = mooncake::tent::ub;

static_assert(
    std::is_same_v<ub::pooled::PooledReliability, rel::PooledReliability>);
static_assert(std::is_base_of_v<rel::PooledHost, ub::PooledPlane>);
static_assert(std::is_base_of_v<rel::PooledLanePool, ub::JettyLaneService>);

// Use the actual TENT adapter to publish paths and reject a lease via
// the standalone API. No native context or URMA device is needed.
TEST(UbSharedReliabilityTest, StablePathAndHostLifetime) {
    ub::UbPostPath path{};
    path.local_topology_id = 2;
    path.remote_device_id = 4;
    path.endpoint_generation = 5;
    rel::PathId id{};
    ASSERT_TRUE(ub::PooledPlane::pathIdFor(path, id));
    rel::PooledReliability engine;
    ASSERT_TRUE(engine.observePath({id, 5}, rel::PathHealth::kEligible));

    path.endpoint_generation = 6;
    rel::PathId replacement{};
    ASSERT_TRUE(ub::PooledPlane::pathIdFor(path, replacement));
    ASSERT_EQ(id, replacement);
    ASSERT_TRUE(
        engine.observePath({replacement, 6}, rel::PathHealth::kEligible));
    EXPECT_FALSE(engine.observePath({id, 5}, rel::PathHealth::kEligible));

    auto attempt = std::make_shared<ub::PooledPlane::Attempt>();
    attempt->lane.owner_pin = attempt;
    std::weak_ptr<void> owner = attempt;
    ub::JettyLaneService lanes;
    rel::Request request{1, 8, rel::Operation::kWrite, attempt.get(),
                         &attempt->lane};
    EXPECT_FALSE(lanes.tryLease({replacement, 6}, request));
    attempt.reset();
    EXPECT_TRUE(owner.expired());
    EXPECT_TRUE(engine.openAttempts().empty());
}
}  // namespace
