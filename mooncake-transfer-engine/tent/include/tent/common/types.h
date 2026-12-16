// Copyright 2025 KVCache.AI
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

#ifndef TENT_TYPES_H
#define TENT_TYPES_H

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

// The generic transfer DTOs are owned by the host-neutral reliability module
// (mooncake::tent::ub) so its headers no longer include TENT headers. TENT
// keeps the historical names in mooncake::tent as aliases of the same types,
// exactly like mooncake::tent::Status.
#include "ub_reliability/types.h"

namespace mooncake {
namespace tent {

using ub::BatchID;
using ub::SegmentID;

// QoS priority levels
using ub::PRIO_HIGH;
using ub::PRIO_MEDIUM;
using ub::PRIO_LOW;

struct Notification {
    std::string name;
    std::string msg;
};

using ub::kNumTransportTypes;
using ub::kSupportedTransportTypes;
using ub::TransportType;
using ub::UNSPEC;
using ub::RDMA;
using ub::MNNVL;
using ub::SHM;
using ub::NVLINK;
using ub::GDS;
using ub::IOURING;
using ub::TCP;
using ub::AscendDirect;
using ub::SUNRISE_LINK;
using ub::TPU;
using ub::UB;
using ub::MPCOMM;
using ub::HP_TCP;
using ub::XPU;
using ub::HYLINK;
using ub::FABRIC;
using ub::MLU;
using ub::MEMFABRIC;

using ub::c_to_transport_hint;
using ub::transportTypeName;
using ub::parseTransportType;

using ub::IntentType;
using ub::Request;

// Observability-only per-slice timing snapshot for a terminal task.
// Timestamps are steady_clock nanoseconds since epoch (the same clock the UB
// transport stamps internally). All fields except `offset`/`length` may be 0
// when the corresponding checkpoint was not recorded.
struct TentSliceTiming {
    uint64_t offset{0};          // byte offset within the task request
    size_t length{0};            // slice length in bytes
    uint64_t queued_ns{0};       // enqueued onto a worker queue
    uint64_t dequeued_ns{0};     // dequeued by a posting worker
    uint64_t route_ready_ns{0};  // route / remote metadata resolved
    uint64_t path_selected_ns{0};  // endpoint + quota selected
    uint64_t segments_ready_ns{0};  // local + remote segments ready
    uint64_t posted_ns{0};       // post committed to the device
    uint64_t post_returned_ns{0};  // post call returned
    uint64_t done_ns{0};         // completion resolved (terminal)
    uint32_t attempt{0};         // posting attempt ordinal
    uint32_t defer_count{0};     // capacity-pressure deferrals
    uint64_t remote_segment_id{LOCAL_SEGMENT_ID};
    int remote_device_id{-1};
    int local_topology_id{-1};
};

// Observability-only task timing snapshot. Task-level stamps are filled from
// the runtime TaskInfo; slice-level data comes from the transport.
struct TentTaskTiming {
    uint64_t start_ns{0};       // request submit
    uint64_t dispatch_ns{0};    // initial dispatch (left admission queue)
    uint64_t first_post_ns{0};  // first slice posted
    uint64_t terminal_ns{0};    // task reached a terminal state
    std::vector<TentSliceTiming> slices;
};

using ub::TransferStatusEnum;
using ub::INITIAL;
using ub::PENDING;
using ub::INVALID;
using ub::CANCELED;
using ub::COMPLETED;
using ub::TIMEOUT;
using ub::FAILED;
using ub::transferStatusSeverity;
using ub::TransferStatus;
using ub::NicLoadStats;

using ub::Permission;
using ub::kLocalReadWrite;
using ub::kGlobalReadOnly;
using ub::kGlobalReadWrite;
using ub::Location;
using ub::kWildcardLocation;
using ub::MemoryOptions;
using ub::kLocalFileSegmentPrefix;

struct SegmentInfo {
    enum Type { Memory, File };
    struct Buffer {
        uint64_t base, length;
        Location location;
    };
    Type type;
    std::vector<Buffer> buffers;
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_TYPES_H
