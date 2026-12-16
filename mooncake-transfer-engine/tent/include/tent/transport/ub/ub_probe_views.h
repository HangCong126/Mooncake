// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// TENT-side adapters for the reliability module's host-neutral topology,
// segment and config contracts. TENT (including its bonding and pooled paths)
// hands its existing Topology/SegmentDesc/SegmentLookup/Config metadata to
// the module through these adapters, so the module does not depend on TENT
// headers.

#ifndef TENT_TRANSPORT_UB_PROBE_VIEWS_H_
#define TENT_TRANSPORT_UB_PROBE_VIEWS_H_

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "tent/runtime/segment.h"
#include "tent/runtime/topology.h"
#include "tent/transport/ub/local_topology.h"
#include "tent/transport/ub/segment_lookup.h"
#include "tent/transport/ub/types.h"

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

    [[nodiscard]] std::vector<std::vector<NicId>> deviceLists(
        std::string_view location) const override {
        std::vector<std::vector<NicId>> ranks;
        if (topology_ == nullptr) return ranks;
        const auto* memory = topology_->getMemEntry(std::string(location));
        if (memory == nullptr) return ranks;
        ranks.resize(Topology::DevicePriorityRanks);
        for (size_t rank = 0; rank < Topology::DevicePriorityRanks; ++rank) {
            ranks[rank] = memory->device_list[rank];
        }
        return ranks;
    }

   private:
    const Topology* topology_{nullptr};
};

// Mutable local-topology adapter. Owns the TENT Topology that the host passed
// to install() so the module can apply trusted UB device kinds through the
// neutral UbLocalTopology contract.
class TentLocalTopology final : public UbLocalTopology {
   public:
    explicit TentLocalTopology(std::shared_ptr<Topology> topology)
        : topology_(std::move(topology)), view_(topology_.get()) {}

    [[nodiscard]] size_t nicCount() const override { return view_.nicCount(); }

    [[nodiscard]] std::optional<UbNicDescriptor> nic(
        NicId id) const override {
        return view_.nic(id);
    }

    [[nodiscard]] std::optional<NicId> nicId(
        std::string_view name) const override {
        return view_.nicId(name);
    }

    [[nodiscard]] std::vector<std::vector<NicId>> deviceLists(
        std::string_view location) const override {
        return view_.deviceLists(location);
    }

    Status applyDeviceKinds(
        const std::vector<UbNicKindOverride>& overrides) override {
        if (!topology_) return Status::OK();
        std::vector<Topology::UbNicKindOverride> tent_overrides;
        tent_overrides.reserve(overrides.size());
        for (const auto& entry : overrides) {
            tent_overrides.push_back(Topology::UbNicKindOverride{
                entry.topology_name, entry.kind, entry.kind_source});
        }
        return topology_->applyUbDeviceKinds(tent_overrides);
    }

    [[nodiscard]] const std::shared_ptr<Topology>& topology() const {
        return topology_;
    }

   private:
    std::shared_ptr<Topology> topology_;
    TentTopologyView view_;
};

class TentSegmentView final : public UbSegmentView {
   public:
    explicit TentSegmentView(const SegmentDesc& segment)
        : segment_(&segment),
          topology_(segment.type == SegmentType::Memory
                        ? &segment.getMemory().topology
                        : nullptr) {}

    explicit TentSegmentView(std::shared_ptr<const SegmentDesc> segment)
        : owned_(std::move(segment)),
          segment_(owned_.get()),
          topology_(owned_ && owned_->type == SegmentType::Memory
                        ? &owned_->getMemory().topology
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

    [[nodiscard]] std::string_view name() const override {
        return segment_ == nullptr ? std::string_view{}
                                   : std::string_view(segment_->name);
    }

    [[nodiscard]] std::string_view rpcServerAddr() const override {
        return segment_ == nullptr
                   ? std::string_view{}
                   : std::string_view(segment_->rpc_server_addr);
    }

    [[nodiscard]] const BufferDesc* findBuffer(uint64_t base,
                                               uint64_t length) const override {
        if (segment_ == nullptr || segment_->type != SegmentType::Memory) {
            return nullptr;
        }
        return segment_->findBuffer(base, length);
    }

    [[nodiscard]] std::optional<UbDeviceView> findDevice(
        std::string_view device_name) const override {
        if (segment_ == nullptr || segment_->type != SegmentType::Memory) {
            return std::nullopt;
        }
        const auto& memory = segment_->getMemory();
        for (const auto& entry : memory.devices) {
            if (entry.name == device_name) {
                return UbDeviceView{entry.name, &entry.transport_attrs};
            }
        }
        return std::nullopt;
    }

    [[nodiscard]] const void* identity() const override { return segment_; }

    [[nodiscard]] std::shared_ptr<const void> snapshotPin() const override {
        if (!owned_) return nullptr;
        return std::shared_ptr<const void>(owned_, owned_.get());
    }

   private:
    std::shared_ptr<const SegmentDesc> owned_;
    const SegmentDesc* segment_{nullptr};
    TentTopologyView topology_;
};

// Mutable segment adapter used by TENT's DeviceHost::publish(). Mirrors the
// historical in-place SegmentDesc mutations performed by publishLocalDevices
// behind the host-neutral UbSegmentEditor contract.
class TentSegmentEditor final : public UbSegmentEditor {
   public:
    explicit TentSegmentEditor(SegmentDesc& segment) : segment_(segment) {}

    [[nodiscard]] bool memoryBacked() const override {
        return segment_.type == SegmentType::Memory;
    }

    Status setTopology(const UbTopologyView& topology) override {
        if (!memoryBacked()) {
            return Status::InvalidMetadataType(
                "Local segment is not memory-backed");
        }
        if (const auto* local =
                dynamic_cast<const TentLocalTopology*>(&topology)) {
            if (local->topology()) {
                segment_.getMemory().topology = *local->topology();
                return Status::OK();
            }
        }
        Topology converted;
        converted.nic_list_.reserve(topology.nicCount());
        for (size_t i = 0; i < topology.nicCount(); ++i) {
            const auto descriptor = topology.nic(static_cast<NicId>(i));
            Topology::NicEntry entry{};
            if (descriptor.has_value()) {
                entry.name = std::string(descriptor->name);
                entry.type = descriptor->is_ub ? Topology::NIC_UB
                                               : Topology::NIC_UNKNOWN;
                if (descriptor->device_attrs != nullptr) {
                    entry.device_attrs = *descriptor->device_attrs;
                }
            } else {
                entry.name = std::to_string(i);
            }
            converted.nic_list_.push_back(std::move(entry));
        }
        segment_.getMemory().topology = std::move(converted);
        return Status::OK();
    }

    void setTransportAttrs(TransportType type, std::string attrs) override {
        if (!memoryBacked()) return;
        segment_.getMemory().transport_attrs[static_cast<int>(type)] =
            std::move(attrs);
    }

    [[nodiscard]] bool hasDevice(std::string_view name) const override {
        if (!memoryBacked()) return false;
        for (const auto& device : segment_.getMemory().devices) {
            if (device.name == name) return true;
        }
        return false;
    }

    Status addDevice(DeviceDesc device) override {
        if (!memoryBacked()) {
            return Status::InvalidMetadataType(
                "Local segment is not memory-backed");
        }
        segment_.getMemory().devices.push_back(std::move(device));
        return Status::OK();
    }

   private:
    SegmentDesc& segment_;
};

class TentSegmentLookup final : public UbSegmentLookup {
   public:
    explicit TentSegmentLookup(SegmentLookup& lookup) : lookup_(lookup) {}

    UbSegmentRef getLocal() override {
        auto desc = lookup_.getLocal();
        if (!desc) return nullptr;
        return std::make_shared<TentSegmentView>(std::move(desc));
    }

    Status getRemote(UbSegmentRef& desc, const std::string& name) override {
        SegmentDescRef segment;
        auto status = lookup_.getRemote(segment, name);
        if (!status.ok()) return status;
        desc = segment ? std::static_pointer_cast<const UbSegmentView>(
                             std::make_shared<TentSegmentView>(
                                 std::move(segment)))
                       : nullptr;
        return Status::OK();
    }

    Status getRemoteCached(UbSegmentRef& desc, SegmentID handle) override {
        SegmentDescRef segment;
        auto status = lookup_.getRemoteCached(segment, handle);
        if (!status.ok()) return status;
        desc = segment ? std::static_pointer_cast<const UbSegmentView>(
                             std::make_shared<TentSegmentView>(
                                 std::move(segment)))
                       : nullptr;
        return Status::OK();
    }

    Status invalidateRemote(SegmentID handle) override {
        return lookup_.invalidateRemote(handle);
    }

   private:
    SegmentLookup& lookup_;
};

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // TENT_TRANSPORT_UB_PROBE_VIEWS_H_
