// Copyright 2024 KVCache.AI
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

#include "tent/runtime/topology.h"

#include <algorithm>
#include <fstream>
#include <set>
#include <sstream>
#include <utility>

#include "tent/runtime/platform.h"
#ifdef USE_UB
#include "tent/transport/ub/topology_attrs.h"
#endif

namespace mooncake::tent {

Status Topology::discover(const std::vector<Platform*>& platforms,
                          const Config* conf) {
    clear();
    for (auto& entry : platforms) {
        CHECK_STATUS(entry->probe(nic_list_, mem_list_));
    }
#ifdef USE_UB
    // UB discovery is intentionally adapter-backed instead of inferring UB
    // devices from verbs/sysfs names. One topology NIC is emitted per EID and
    // carries both the globally serialized identity and the native URMA name.
    if (!platforms.empty()) {
        std::vector<std::string> ub_whitelist;
        std::vector<std::string> ub_blacklist;
        if (conf) {
            ub_whitelist =
                conf->getArray<std::string>("topology/rdma_whitelist");
            ub_blacklist =
                conf->getArray<std::string>("topology/rdma_blacklist");
        }
        const auto ub_device_allowed = [&](const std::string& name) {
            if (ub_whitelist.empty() && ub_blacklist.empty()) return true;
            if (!ub_whitelist.empty() &&
                std::find(ub_whitelist.begin(), ub_whitelist.end(), name) ==
                    ub_whitelist.end()) {
                return false;
            }
            if (!ub_blacklist.empty() &&
                std::find(ub_blacklist.begin(), ub_blacklist.end(), name) !=
                    ub_blacklist.end()) {
                return false;
            }
            return true;
        };
        auto adapter = ub::createDefaultUrmaAdapter();
        if (adapter && adapter->available()) {
            auto status = adapter->initialize();
            if (status.ok()) {
                std::vector<ub::DeviceInfo> devices;
                status = adapter->discoverDevices(devices);
                if (status.ok()) {
                    std::unordered_map<std::string, int> native_device_indices;
                    for (const auto& device : devices) {
                        if (!ub_device_allowed(device.native_device_name)) {
                            continue;
                        }
                        auto [native_it, inserted] =
                            native_device_indices.emplace(
                                device.native_device_name,
                                static_cast<int>(native_device_indices.size()));
                        (void)inserted;

                        int numa_node = -1;
                        std::string pci_bus_id;
                        if (!device.native_device_path.empty()) {
                            std::error_code error;
                            const auto device_path = std::filesystem::canonical(
                                std::filesystem::path(
                                    device.native_device_path) /
                                    "device",
                                error);
                            if (!error) {
                                pci_bus_id = device_path.filename().string();
                                std::ifstream(device_path / "numa_node") >>
                                    numa_node;
                            }
                        }

                        const NicID nic_id =
                            static_cast<NicID>(nic_list_.size());
                        NicEntry nic{.name = device.topology_name,
                                     .pci_bus_id = std::move(pci_bus_id),
                                     .type = NIC_UB,
                                     .numa_node = numa_node};
                        ub::encodeTopologyDeviceAttributes(
                            device, native_it->second, nic.device_attrs);
                        nic_list_.push_back(std::move(nic));

                        for (auto& memory : mem_list_) {
                            const size_t rank =
                                numa_node >= 0 && memory.numa_node == numa_node
                                    ? 0
                                    : DevicePriorityRanks - 1;
                            memory.device_list[rank].push_back(nic_id);
                        }
                    }
                } else {
                    LOG(WARNING) << "Unable to discover optional UB devices: "
                                 << status.ToString();
                }
                auto shutdown_status = adapter->shutdown();
                if (!shutdown_status.ok()) {
                    LOG(WARNING) << "Unable to release UB discovery runtime: "
                                 << shutdown_status.ToString();
                }
            } else {
                LOG(WARNING) << "Unable to initialize optional UB discovery: "
                             << status.ToString();
            }
        }
    }
#endif
    return Status::OK();
}

Status Topology::loadFromConfig(const Config& conf,
                                const std::vector<Platform*>& platforms) {
    if (conf.contains("topology/priority_matrix")) {
        std::string matrix_json;
        if (conf.dumpSubtree("topology/priority_matrix", &matrix_json)) {
            auto status = parsePriorityMatrix(matrix_json);
            if (status.ok()) {
                LOG(INFO) << "Using custom NIC priority matrix from config";
                return Status::OK();
            }
            LOG(WARNING) << "Failed to parse topology/priority_matrix: "
                         << status.ToString()
                         << ", falling back to auto-discover";
            return discover(platforms, &conf);
        }
    }

    auto path = conf.get("topology/custom_json_path", std::string());
    if (!path.empty()) {
        LOG(INFO) << "Using custom topology from: " << path;
        std::ifstream file(path);
        if (!file.is_open()) {
            LOG(WARNING) << "Failed to load custom topology from " << path
                         << ", falling back to auto-detect.";
            return discover(platforms);
        }
        std::stringstream buffer;
        buffer << file.rdbuf();
        std::string content = buffer.str();
        if (content.empty()) {
            LOG(WARNING) << "Failed to load custom topology from " << path
                         << ", falling back to auto-detect.";
            return discover(platforms, &conf);
        }
        auto status = parseCustomTopology(content);
        if (status.ok()) return Status::OK();
        LOG(WARNING) << "Failed to parse custom topology from " << path << ": "
                     << status.ToString() << ", falling back to auto-detect.";
        return discover(platforms, &conf);
    }
    return discover(platforms, &conf);
}

}  // namespace mooncake::tent
