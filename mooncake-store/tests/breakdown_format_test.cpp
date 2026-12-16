// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>

#include <string>

#include "breakdown_format.h"
#include "request_timing.h"

namespace mooncake {
namespace {

TEST(QueryTimingStash, AccumulatesAcrossRerouteCalls) {
    RequestTimingStash stash;
    EXPECT_EQ(SnapshotQueryTiming(stash).route_us, 0);
    // Client::Query may call GetReplicaList twice (SLOT_NOT_OWNED re-route),
    // and InvokeRoutedWithSlotRetry may retry internally: both must add up.
    AccumulateQueryTiming(stash, 100, 200, 0, 0);
    AccumulateQueryTiming(stash, 50, 300, 40, 1);
    const auto snapshot = SnapshotQueryTiming(stash);
    EXPECT_EQ(snapshot.route_us, 150);
    EXPECT_EQ(snapshot.rpc_us, 500);
    EXPECT_EQ(snapshot.retry_us, 40);
    EXPECT_EQ(snapshot.retry_count, 1);
    stash.reset();
    EXPECT_EQ(SnapshotQueryTiming(stash).rpc_us, 0);
}

TEST(GetBufferBreakdownFormat, ContainsQueryRpcDrilldown) {
    RequestTimingStash stash;
    stash.tent_engine = false;
    GetBufferBreakdownTiming timing;
    timing.query_total_us = 350;
    timing.select_us = 20;
    timing.local_endpoints_us = 12;
    timing.select_replica_us = 8;
    timing.buf_alloc_us = 5;
    timing.read_us = 120;
    timing.total_us = 495;
    const QueryTimingSnapshot query_timing{90, 240, 20, 1};
    const std::string line = FormatGetBufferBreakdown(
        "k1", "ok", 64, "memory_remote", 2, "10.0.0.2:1", "10.0.0.1:1",
        "2026-11-27 00:00:00.000000", timing, query_timing, stash);
    EXPECT_NE(line.find("breakdown[get_buffer] "), std::string::npos);
    for (const char* field :
         {"query_total_us[350]", "query_route_us[90]", "query_rpc_us[240]",
          "query_retry_us[20]", "query_retry_count[1]", "select_us[20]",
          "local_endpoints_us[12]", "select_replica_us[8]", "buf_alloc_us[5]",
          "read_us[120]", "total_us[495]", "status[ok]", "engine[classic]"}) {
        EXPECT_NE(line.find(field), std::string::npos) << field << " in " << line;
    }
}

TEST(GetBufferBreakdownFormat, TentEngineMarkerFollowsProcessIdentity) {
    RequestTimingStash stash;
    stash.tent_engine = true;  // e.g. TENT over TCP: no task timing available
    GetBufferBreakdownTiming timing;
    const std::string line = FormatGetBufferBreakdown(
        "k1", "ok", 64, "memory_remote", 1, "-", "10.0.0.1:1", "-", timing,
        QueryTimingSnapshot{}, stash);
    EXPECT_NE(line.find("engine[tent]"), std::string::npos);
    EXPECT_EQ(line.find("engine[classic]"), std::string::npos);
}

}  // namespace
}  // namespace mooncake
