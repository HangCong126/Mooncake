// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Host-neutral scalar types and read-only topology views shared by the
// reliability module. The module owns probe, path scoring and pooled
// reliability logic; hosts (TENT, YLT, SPDK) adapt their own topology and
// segment metadata to these views without the module including host headers.

#ifndef MOONCAKE_UB_RELIABILITY_TYPES_H_
#define MOONCAKE_UB_RELIABILITY_TYPES_H_

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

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
};

// Host-neutral view over one peer segment snapshot. Only the fields required
// by declared-adjacency resolution and probe handshake are exposed.
class UbSegmentView {
   public:
    virtual ~UbSegmentView() = default;

    [[nodiscard]] virtual bool memoryBacked() const = 0;
    [[nodiscard]] virtual std::string_view nicPathServerName() const = 0;
    // The returned topology view must stay valid while this view is alive.
    [[nodiscard]] virtual const UbTopologyView& topology() const = 0;
};

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // MOONCAKE_UB_RELIABILITY_TYPES_H_
