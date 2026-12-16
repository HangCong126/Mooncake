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

namespace mooncake {
namespace tent {

struct Notification {
    std::string name;
    std::string msg;
};

using SegmentID = uint64_t;
inline constexpr SegmentID kLocalSegmentId = 0;

#ifndef LOCAL_SEGMENT_ID
#define LOCAL_SEGMENT_ID (0ull)
#endif

using BatchID = uint64_t;

static constexpr uint8_t PRIO_HIGH = 0;
static constexpr uint8_t PRIO_MEDIUM = 1;
static constexpr uint8_t PRIO_LOW = 2;

enum TransportType : int {
    UNSPEC = 0,
    RDMA,
    MNNVL,
    SHM,
    NVLINK,
    GDS,
    IOURING,
    TCP,
    AscendDirect,
    SUNRISE_LINK,
    TPU,
    UB,
    MPCOMM,
    HP_TCP,
    XPU,
    HYLINK,
    FABRIC,
    MLU,
    MEMFABRIC,
    kNumTransportTypes,
};
const static int kSupportedTransportTypes = (int)kNumTransportTypes;

inline TransportType c_to_transport_hint(int v) {
    if (v < 0 || v >= kSupportedTransportTypes) return UNSPEC;
    return static_cast<TransportType>(v);
}

inline const char* transportTypeName(TransportType type) {
    switch (type) {
        case UNSPEC:
            return "unspec";
        case RDMA:
            return "rdma";
        case MNNVL:
            return "mnnvl";
        case SHM:
            return "shm";
        case NVLINK:
            return "nvlink";
        case GDS:
            return "gds";
        case IOURING:
            return "io_uring";
        case TCP:
            return "tcp";
        case AscendDirect:
            return "ascend";
        case SUNRISE_LINK:
            return "sunrise_link";
        case TPU:
            return "tpu";
        case UB:
            return "ub";
        case MPCOMM:
            return "mpcomm";
        case HP_TCP:
            return "hp_tcp";
        case MLU:
            return "mlu";
        case XPU:
            return "xpu";
        case HYLINK:
            return "hylink";
        case FABRIC:
            return "fabric";
        case MEMFABRIC:
            return "memfabric";
        case kNumTransportTypes:
            return "unknown";
    }
    return "unknown";
}

inline TransportType parseTransportType(const std::string& str) {
    if (str == "unspec") return UNSPEC;
    if (str == "rdma") return RDMA;
    if (str == "mnnvl") return MNNVL;
    if (str == "shm") return SHM;
    if (str == "nvlink") return NVLINK;
    if (str == "gds") return GDS;
    if (str == "io_uring") return IOURING;
    if (str == "tcp") return TCP;
    if (str == "ascend") return AscendDirect;
    if (str == "sunrise_link") return SUNRISE_LINK;
    if (str == "tpu") return TPU;
    if (str == "ub") return UB;
    if (str == "mpcomm") return MPCOMM;
    if (str == "hp_tcp") return HP_TCP;
    if (str == "xpu") return XPU;
    if (str == "mlu") return MLU;
    if (str == "hylink") return HYLINK;
    if (str == "fabric") return FABRIC;
    if (str == "memfabric") return MEMFABRIC;
    return UNSPEC;
}

enum class IntentType : int {
    INTENT_UNSPEC = 0,
    FOREGROUND_GET,
    BACKGROUND_PREFETCH,
    MIGRATION,
    CHECKPOINT,
    WEIGHT_LOADING,
    STAGING_INTERNAL,
};

struct Request {
    enum OpCode { READ, WRITE };
    OpCode opcode;
    void* source;
    SegmentID target_id;
    uint64_t target_offset;
    size_t length;
    int priority = PRIO_HIGH;
    std::optional<std::string> policy_name;
    TransportType transport_hint = UNSPEC;
    // Optional SLO deadline as an absolute steady_clock timestamp in
    // nanoseconds. 0 = no deadline (default).
    uint64_t deadline_ns = 0;
    IntentType intent_type = IntentType::INTENT_UNSPEC;
};

// Observability-only timing snapshots for a terminal task. The transport
// records slice checkpoints; the host runtime fills the task-level stamps.
// Timestamps use steady_clock nanoseconds since epoch.
struct TentSliceTiming {
    uint64_t offset{0};
    size_t length{0};
    uint64_t queued_ns{0};
    uint64_t dequeued_ns{0};
    uint64_t route_ready_ns{0};
    uint64_t path_selected_ns{0};
    uint64_t segments_ready_ns{0};
    uint64_t posted_ns{0};
    uint64_t post_returned_ns{0};
    uint64_t done_ns{0};
    uint32_t attempt{0};
    uint32_t defer_count{0};
    uint64_t remote_segment_id{LOCAL_SEGMENT_ID};
    int remote_device_id{-1};
    int local_topology_id{-1};
};

struct TentTaskTiming {
    uint64_t start_ns{0};
    uint64_t dispatch_ns{0};
    uint64_t first_post_ns{0};
    uint64_t terminal_ns{0};
    std::vector<TentSliceTiming> slices;
};

enum TransferStatusEnum {
    INITIAL,
    PENDING,
    INVALID,
    CANCELED,
    COMPLETED,
    TIMEOUT,
    FAILED
};

// Rank for aggregating batch status. Unknown values rank with FAILED so
// getBatchStatus never throws from unordered_map::at during teardown.
inline int transferStatusSeverity(TransferStatusEnum s) {
    switch (s) {
        case INITIAL:
        case PENDING:
        case COMPLETED:
            return 0;
        case INVALID:
            return 1;
        case CANCELED:
            return 2;
        case TIMEOUT:
            return 3;
        case FAILED:
            return 4;
        default:
            return 4;
    }
}

struct TransferStatus {
    TransferStatusEnum s;
    size_t transferred_bytes;
};

// One NIC's load snapshot. Only NICs currently able to carry traffic are
// reported: a NIC whose context failed to construct or whose port is down is
// omitted rather than listed with a meaningless bandwidth.
struct NicLoadStats {
    std::string device_name;
    uint64_t inflight_bytes{0};
    double ewma_bandwidth_bps{0.0};
};

enum Permission {
    kLocalReadWrite,
    kGlobalReadOnly,
    kGlobalReadWrite,
};

using Location = std::string;
const static std::string kWildcardLocation = "*";

struct MemoryOptions {
    Location location = kWildcardLocation;
    Permission perm = kGlobalReadWrite;
    TransportType type = UNSPEC;
    std::string shm_path = "";
    size_t shm_offset = 0;
    bool internal = false;
};

const std::string kLocalFileSegmentPrefix = "file://";

struct DeviceDesc {
    std::string name;
    std::unordered_map<TransportType, std::string> transport_attrs;

    // backward compatible
    uint32_t lid;
    std::string gid;
};

struct Region {
    uint64_t size;
    std::string location;
};

struct BufferDesc {
    uint64_t addr;
    uint64_t length;
    std::string location;
    std::vector<TransportType> transports;
    std::vector<Region> regions;
    std::unordered_map<TransportType, std::string> transport_attrs;
    // mutable elements
    int ref_count{0};

    // backward compatible
    std::vector<uint32_t> rkey;
    std::string shm_path;
    std::string mnnvl_handle;
    std::vector<uint32_t> lkey;  // not uploaded, available in local only

    bool internal{false};
    // Local registration policy, deliberately excluded from JSON metadata.
    Permission permission{kGlobalReadWrite};
};

enum class SegmentType { Memory, File };

// JSON adapters kept as templates so this header stays independent of any
// JSON library. Hosts with nlohmann::json instantiate them through ADL and
// keep the historical field layout.
template <typename Json>
inline void to_json(Json& j, const DeviceDesc& device) {
    j["name"] = device.name;
    j["lid"] = device.lid;
    j["gid"] = device.gid;
    j["transport_attrs"] = device.transport_attrs;
}

template <typename Json>
inline void from_json(const Json& j, DeviceDesc& device) {
    j.at("name").get_to(device.name);
    j.at("lid").get_to(device.lid);
    j.at("gid").get_to(device.gid);
    j.at("transport_attrs").get_to(device.transport_attrs);
}

template <typename Json>
inline void to_json(Json& j, const Region& region) {
    j["size"] = region.size;
    j["location"] = region.location;
}

template <typename Json>
inline void from_json(const Json& j, Region& region) {
    j.at("size").get_to(region.size);
    j.at("location").get_to(region.location);
}

template <typename Json>
inline void to_json(Json& j, const BufferDesc& buffer) {
    j["addr"] = buffer.addr;
    j["length"] = buffer.length;
    j["location"] = buffer.location;
    j["transports"] = buffer.transports;
    j["regions"] = buffer.regions;
    j["transport_attrs"] = buffer.transport_attrs;
    j["rkey"] = buffer.rkey;
    j["shm_path"] = buffer.shm_path;
    j["mnnvl_handle"] = buffer.mnnvl_handle;
    j["internal"] = buffer.internal;
}

template <typename Json>
inline void from_json(const Json& j, BufferDesc& buffer) {
    j.at("addr").get_to(buffer.addr);
    j.at("length").get_to(buffer.length);
    j.at("location").get_to(buffer.location);
    j.at("transports").get_to(buffer.transports);
    j.at("regions").get_to(buffer.regions);
    j.at("transport_attrs").get_to(buffer.transport_attrs);
    j.at("rkey").get_to(buffer.rkey);
    j.at("shm_path").get_to(buffer.shm_path);
    j.at("mnnvl_handle").get_to(buffer.mnnvl_handle);
    j.at("internal").get_to(buffer.internal);
}

template <typename Json>
inline void to_json(Json& j, const SegmentType& type) {
    j = (type == SegmentType::Memory ? "memory" : "file");
}

template <typename Json>
inline void from_json(const Json& j, SegmentType& type) {
    auto s = j.template get<std::string>();
    if (s == "memory")
        type = SegmentType::Memory;
    else
        type = SegmentType::File;
}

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
