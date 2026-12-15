// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Host-neutral local topology contracts. Hosts may expose their own Topology
// as a mutable UbLocalTopology (TENT wraps its Topology); when a host supplies
// no topology, the reliability module builds a UbTopologySnapshot from the
// provider discovery inventory.

#ifndef MOONCAKE_UB_RELIABILITY_LOCAL_TOPOLOGY_H_
#define MOONCAKE_UB_RELIABILITY_LOCAL_TOPOLOGY_H_

#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "ub_reliability/status.h"
#include "ub_reliability/types.h"

namespace mooncake {
namespace tent {
namespace ub {

struct UbNicKindOverride {
    std::string topology_name;
    std::string kind;
    std::string kind_source;
};

// Host-owned local topology that accepts the trusted UB device-kind overrides
// during install.
class UbLocalTopology : public UbTopologyView {
   public:
    ~UbLocalTopology() override = default;
    virtual Status applyDeviceKinds(
        const std::vector<UbNicKindOverride>& overrides) = 0;
};

// Module-owned topology snapshot used when the host supplies no planner.
class UbTopologySnapshot final : public UbLocalTopology {
   public:
    struct NicEntry {
        std::string name;
        bool is_ub{false};
        std::unordered_map<std::string, std::string> attrs;
    };

    struct MemEntry {
        std::string location;
        std::vector<std::vector<NicId>> device_lists;
    };

    NicId addNic(std::string name, bool is_ub,
                 std::unordered_map<std::string, std::string> attrs = {}) {
        const NicId id = static_cast<NicId>(nics_.size());
        nics_.push_back(
            NicEntry{std::move(name), is_ub, std::move(attrs)});
        return id;
    }

    void addMem(std::string location,
                std::vector<std::vector<NicId>> device_lists) {
        mems_.push_back(MemEntry{std::move(location), std::move(device_lists)});
    }

    [[nodiscard]] size_t nicCount() const override { return nics_.size(); }

    [[nodiscard]] std::optional<UbNicDescriptor> nic(
        NicId id) const override {
        if (id < 0 || static_cast<size_t>(id) >= nics_.size()) {
            return std::nullopt;
        }
        const auto& entry = nics_[static_cast<size_t>(id)];
        UbNicDescriptor descriptor;
        descriptor.id = id;
        descriptor.name = entry.name;
        descriptor.is_ub = entry.is_ub;
        descriptor.device_attrs = &entry.attrs;
        return descriptor;
    }

    [[nodiscard]] std::optional<NicId> nicId(
        std::string_view name) const override {
        for (size_t i = 0; i < nics_.size(); ++i) {
            if (nics_[i].name == name) return static_cast<NicId>(i);
        }
        return std::nullopt;
    }

    [[nodiscard]] std::vector<std::vector<NicId>> deviceLists(
        std::string_view location) const override {
        for (const auto& mem : mems_) {
            if (mem.location == location) return mem.device_lists;
        }
        return {};
    }

    Status applyDeviceKinds(
        const std::vector<UbNicKindOverride>& overrides) override {
        std::unordered_map<std::string, const UbNicKindOverride*> by_name;
        by_name.reserve(overrides.size());
        for (const auto& entry : overrides) {
            if (entry.topology_name.empty()) continue;
            by_name[entry.topology_name] = &entry;
        }
        for (auto& nic : nics_) {
            if (!nic.is_ub) continue;
            auto found = by_name.find(nic.name);
            if (found == by_name.end()) continue;
            if (!found->second->kind.empty()) {
                nic.attrs["ub.device_kind"] = found->second->kind;
            }
            if (!found->second->kind_source.empty()) {
                nic.attrs["ub.device_kind_source"] =
                    found->second->kind_source;
            }
        }
        return Status::OK();
    }

   private:
    std::vector<NicEntry> nics_;
    std::vector<MemEntry> mems_;
};

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // MOONCAKE_UB_RELIABILITY_LOCAL_TOPOLOGY_H_
