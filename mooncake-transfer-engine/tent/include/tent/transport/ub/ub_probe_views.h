// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// TENT-side adapters for the reliability module's host-neutral topology and
// segment views. These adapters are read-only and zero-copy; they only exist
// so TENT (including its bonding and pooled paths) can hand its existing
// Topology/SegmentDesc metadata to the module without the module depending on
// TENT headers.

#ifndef TENT_TRANSPORT_UB_PROBE_VIEWS_H_
#define TENT_TRANSPORT_UB_PROBE_VIEWS_H_

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

#include "tent/runtime/segment.h"
#include "tent/runtime/topology.h"
#include "ub_reliability/types.h"

namespace mooncake {
namespace tent {
namespace ub {

class TentTopologyView final : public UbTopologyView {
   public:
    explicit TentTopologyView(const Topology& topology)
        : topology_(&topology) {}
    explicit TentTopologyView(const Topology* topology) : topology_(topology) {}

    [[nodiscard]] size_t nicCount() const override {
        return topology_ == nullptr ? 0 : topology_->nic_list_.size();
    }

    [[nodiscard]] std::optional<UbNicDescriptor> nic(
        NicId id) const override {
        if (topology_ == nullptr || id < 0 ||
            static_cast<size_t>(id) >= topology_->nic_list_.size()) {
            return std::nullopt;
        }
        const auto& entry = topology_->nic_list_[static_cast<size_t>(id)];
        UbNicDescriptor descriptor;
        descriptor.id = id;
        descriptor.name = entry.name;
        descriptor.is_ub = entry.type == Topology::NIC_UB;
        descriptor.device_attrs = &entry.device_attrs;
        return descriptor;
    }

    [[nodiscard]] std::optional<NicId> nicId(
        std::string_view name) const override {
        if (topology_ == nullptr) return std::nullopt;
        const auto id = topology_->getNicId(std::string(name));
        if (id < 0) return std::nullopt;
        return id;
    }

   private:
    const Topology* topology_{nullptr};
};

class TentSegmentView final : public UbSegmentView {
   public:
    explicit TentSegmentView(const SegmentDesc& segment)
        : segment_(&segment),
          topology_(segment.type == SegmentType::Memory
                        ? &segment.getMemory().topology
                        : nullptr) {}

    [[nodiscard]] bool memoryBacked() const override {
        return segment_ != nullptr && segment_->type == SegmentType::Memory;
    }

    [[nodiscard]] std::string_view nicPathServerName() const override {
        if (segment_ == nullptr) return {};
        return segment_->nicPathServerName();
    }

    [[nodiscard]] const UbTopologyView& topology() const override {
        return topology_;
    }

   private:
    const SegmentDesc* segment_{nullptr};
    TentTopologyView topology_;
};

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // TENT_TRANSPORT_UB_PROBE_VIEWS_H_
