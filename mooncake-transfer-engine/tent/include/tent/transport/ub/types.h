// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Host-neutral scalar types, transfer DTOs and read-only topology/segment
// views shared by the reliability module. The module owns probe, path scoring
// and pooled reliability logic; hosts (TENT, YLT, SPDK) adapt their own
// topology and segment metadata to these views without the module including
// host headers.

#ifndef TENT_TRANSPORT_UB_TYPES_H_
#define TENT_TRANSPORT_UB_TYPES_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "tent/common/status.h"
#include "tent/common/types.h"

namespace mooncake {
namespace tent {
namespace ub {

// Local/remote NIC identifier. It is a plain topology index whose meaning is
// defined by the host's topology; the module only compares and forwards it.
using NicId = int;
inline constexpr NicId kInvalidNicId = -1;

// Keep the UB API names for callers that qualify transfer types with ub::.
using tent::BatchID;
using tent::SegmentID;
using tent::kLocalSegmentId;
using tent::PRIO_HIGH;
using tent::PRIO_MEDIUM;
using tent::PRIO_LOW;
using tent::kNumTransportTypes;
using tent::kSupportedTransportTypes;
using tent::TransportType;
using tent::UNSPEC;
using tent::RDMA;
using tent::MNNVL;
using tent::SHM;
using tent::NVLINK;
using tent::GDS;
using tent::IOURING;
using tent::TCP;
using tent::AscendDirect;
using tent::SUNRISE_LINK;
using tent::TPU;
using tent::UB;
using tent::MPCOMM;
using tent::HP_TCP;
using tent::XPU;
using tent::HYLINK;
using tent::FABRIC;
using tent::MLU;
using tent::MEMFABRIC;
using tent::c_to_transport_hint;
using tent::transportTypeName;
using tent::parseTransportType;
using tent::IntentType;
using tent::Request;
using tent::TentSliceTiming;
using tent::TentTaskTiming;
using tent::TransferStatusEnum;
using tent::INITIAL;
using tent::PENDING;
using tent::INVALID;
using tent::CANCELED;
using tent::COMPLETED;
using tent::TIMEOUT;
using tent::FAILED;
using tent::transferStatusSeverity;
using tent::TransferStatus;
using tent::NicLoadStats;
using tent::Permission;
using tent::kLocalReadWrite;
using tent::kGlobalReadOnly;
using tent::kGlobalReadWrite;
using tent::Location;
using tent::kWildcardLocation;
using tent::MemoryOptions;
using tent::kLocalFileSegmentPrefix;
using tent::DeviceDesc;
using tent::Region;
using tent::BufferDesc;
using tent::SegmentType;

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

#endif  // TENT_TRANSPORT_UB_TYPES_H_
