// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <map>
#include <set>
#include <string>
#include <vector>

#include "tent/transport/ub/params.h"

namespace mooncake::tent::ub {

// Host-only deployment inputs. The device never reads Config or JSON.
struct InstallPlan {
    bool pool{}, probe{}, physical_only{};
    uint32_t members{6}, eids_per_device{1}, interval_ms{1000},
        timeout_ms{1000}, backoff_ms{30000}, refill_ms{50}, retire_interval{8};
    uint32_t max_targets{8}, max_jettys{}, replacement_reserve{2};
    struct Port {
        std::string id, bind, eid;
        std::vector<std::string> remote_eids;
    };
    std::vector<Port> ports;
    std::vector<DeviceInfo> selected;
    bool reliable() const { return pool || probe; }
};

Status planInstallation(const Config& config, const UbParams& params,
                        const std::vector<DeviceInfo>& snapshot,
                        const std::set<std::string>& topology,
                        InstallPlan& plan);

// Keep the original adapter alive until all physical contexts close, including
// rollback after partially opening the selected ports.
struct ReliabilityBinding {
    struct TargetReservation;
    std::shared_ptr<TargetReservation> targets;
    std::shared_ptr<UrmaAdapter> provider;
    std::vector<ContextPtr> physical;

    Status install(const Config& config, UbParams& params,
                   const std::set<std::string>& topology,
                   std::vector<DeviceInfo>& snapshot,
                   std::shared_ptr<UrmaAdapter>& adapter);
    Status release(std::shared_ptr<UrmaAdapter>& adapter);
};

}  // namespace mooncake::tent::ub
