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

using ub::TentSliceTiming;
using ub::TentTaskTiming;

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
