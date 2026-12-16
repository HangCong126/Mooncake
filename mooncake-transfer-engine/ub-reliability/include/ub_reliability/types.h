// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Host-neutral scalar types, transfer DTOs and read-only topology/segment
// views shared by the reliability module. The module owns probe, path scoring
// and pooled reliability logic; hosts (TENT, YLT, SPDK) adapt their own
// topology and segment metadata to these views without the module including
// host headers.

#ifndef MOONCAKE_UB_RELIABILITY_TYPES_H_
#define MOONCAKE_UB_RELIABILITY_TYPES_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "ub_reliability/status.h"

namespace mooncake {
namespace tent {
namespace ub {

// Local/remote NIC identifier. It is a plain topology index whose meaning is
// defined by the host's topology; the module only compares and forwards it.
using NicId = int;
inline constexpr NicId kInvalidNicId = -1;

// Business segment identifier. Same allocation domain as the host's segment
// ids: 0 is always the local segment.
using SegmentID = uint64_t;
inline constexpr SegmentID kLocalSegmentId = 0;

#ifndef LOCAL_SEGMENT_ID
#define LOCAL_SEGMENT_ID (0ull)
#endif

// ---------------------------------------------------------------------------
// Generic transfer / buffer DTOs.
//
// These were historically defined by the TENT host in tent/common/types.h and
// tent/runtime/segment.h. The reliability module processes them, so the module
// owns the definitions and TENT re-exports them as aliases (see
// tent/include/tent/common/types.h and tent/include/tent/runtime/segment.h).
// JSON conversion is provided as templates so this header needs no JSON
// include; hosts that include their JSON header instantiate them on demand.
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Read-only topology/segment views.
// ---------------------------------------------------------------------------

// Minimal read-only descriptor of one topology NIC. String views and the
// attributes pointer refer to host-owned data and stay valid for as long as
// the view object that produced this descriptor is alive.
struct UbNicDescriptor {
    NicId id{kInvalidNicId};
    std::string_view name{};
    bool is_ub{false};
    const std::unordered_map<std::string, std::string>* device_attrs{nullptr};

    [[nodiscard]] std::optional<std::string_view> attr(
        std::string_view key) const {
        if (device_attrs == nullptr) return std::nullopt;
        auto found = device_attrs->find(std::string(key));
        if (found == device_attrs->end()) return std::nullopt;
        return std::string_view(found->second);
    }
};

// Host-neutral view over the business topology. Only the queries the
// reliability module needs are exposed. The TENT host adapts Topology, YLT
// and SPDK supply their own implementation.
class UbTopologyView {
   public:
    virtual ~UbTopologyView() = default;

    [[nodiscard]] virtual size_t nicCount() const = 0;
    // Returns nullopt when the id is not present in the host topology.
    [[nodiscard]] virtual std::optional<UbNicDescriptor> nic(
        NicId id) const = 0;
    // Returns nullopt when no NIC owns the name.
    [[nodiscard]] virtual std::optional<NicId> nicId(
        std::string_view name) const = 0;

    // Ranked candidate NIC ids for a memory location. Rank 0 is the preferred
    // tier. Hosts without a NUMA priority matrix return an empty list and the
    // module falls back to iterating every UB NIC in topology order.
    [[nodiscard]] virtual std::vector<std::vector<NicId>> deviceLists(
        std::string_view location) const {
        (void)location;
        return {};
    }

    [[nodiscard]] virtual std::string nicName(NicId id) const {
        auto descriptor = nic(id);
        return descriptor.has_value() ? std::string(descriptor->name)
                                      : std::to_string(id);
    }
};

inline constexpr size_t kUbDevicePriorityRanks = 3;

// Host-neutral view over one peer segment snapshot. Only the fields required
// by declared-adjacency resolution, identity anchoring, route building and
// probe handshake are exposed.
class UbSegmentView {
   public:
    virtual ~UbSegmentView() = default;

    [[nodiscard]] virtual bool memoryBacked() const = 0;
    [[nodiscard]] virtual std::string_view nicPathServerName() const = 0;
    // The returned topology view must stay valid while this view is alive.
    [[nodiscard]] virtual const UbTopologyView& topology() const = 0;

    // Optional richer metadata. Defaults keep lightweight test views source
    // compatible.
    [[nodiscard]] virtual std::string_view name() const { return {}; }
    [[nodiscard]] virtual std::string_view rpcServerAddr() const { return {}; }
    // Buffer covering [base, base + length) in this snapshot, or null.
    [[nodiscard]] virtual const BufferDesc* findBuffer(uint64_t base,
                                                       uint64_t length) const {
        (void)base;
        (void)length;
        return nullptr;
    }
    // Device entry published for the given NIC name, or nullopt.
    struct UbDeviceView {
        std::string_view name{};
        const std::unordered_map<TransportType, std::string>* transport_attrs{
            nullptr};
        [[nodiscard]] std::optional<std::string_view> transportAttr(
            TransportType type) const {
            if (transport_attrs == nullptr) return std::nullopt;
            auto found = transport_attrs->find(type);
            if (found == transport_attrs->end()) return std::nullopt;
            return std::string_view(found->second);
        }
    };
    [[nodiscard]] virtual std::optional<UbDeviceView> findDevice(
        std::string_view device_name) const {
        (void)device_name;
        return std::nullopt;
    }
    // Stable pointer identifying the underlying host snapshot. Module-side
    // caches key on it; wrappers around the same snapshot must return the same
    // value.
    [[nodiscard]] virtual const void* identity() const { return this; }
    // Owning keepalive of the underlying host snapshot, if any. Used together
    // with identity() to validate cached entries after the snapshot may have
    // been replaced. Null for non-owning views (cache entries then miss).
    [[nodiscard]] virtual std::shared_ptr<const void> snapshotPin() const {
        return nullptr;
    }
};

// Host-neutral mutation view handed to DeviceHost::publish(). The module
// updates the host's local segment snapshot (topology, transport attributes
// and published devices) through this contract; the host owns serialization
// and any copy-on-write of its metadata record.
class UbSegmentEditor {
   public:
    virtual ~UbSegmentEditor() = default;

    [[nodiscard]] virtual bool memoryBacked() const = 0;
    virtual Status setTopology(const UbTopologyView& topology) = 0;
    virtual void setTransportAttrs(TransportType type, std::string attrs) = 0;
    [[nodiscard]] virtual bool hasDevice(std::string_view name) const = 0;
    virtual Status addDevice(DeviceDesc device) = 0;
};

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // MOONCAKE_UB_RELIABILITY_TYPES_H_
