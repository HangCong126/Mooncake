// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef MOONCAKE_UB_RELIABILITY_DEVICE_H_
#define MOONCAKE_UB_RELIABILITY_DEVICE_H_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "tent/runtime/segment.h"
#include "tent/transport/ub/bootstrap_types.h"
#include "tent/transport/ub/probe_bootstrap.h"
#include "tent/transport/ub/probe_stats.h"
#include "ub_reliability/reliable_device.h"

namespace mooncake::tent::ub {
class UrmaAdapter;
class ProbePeerDescriptorSource;
class ProbeResourceProvider;
class ProbePoster;
struct ColdResolveStats;
struct UbPathRegistrySnapshot;
}  // namespace mooncake::tent::ub

namespace mooncake::ub_reliability {

namespace ub = tent::ub;

// The host supplies metadata storage, message delivery and memory locality.
// Handler replacement must wait for running handlers before returning.
// Bootstrap calls may run concurrently and must have a bounded wait.
class DeviceHost {
   public:
    using Publish = std::function<tent::Status(tent::SegmentDesc&)>;
    using BootstrapHandler =
        std::function<int(const tent::UbBootstrapDesc&, tent::UbBootstrapDesc&)>;
    using ProbeHandler = std::function<int(const ub::ProbeBootstrapRequest&,
                                           ub::ProbeBootstrapResponse&)>;

    virtual ~DeviceHost() = default;
    virtual tent::SegmentLookup& segments() = 0;
    virtual tent::Status publish(const Publish& update) = 0;
    virtual void setBootstrapHandler(const BootstrapHandler& handler) = 0;
    virtual void setProbeHandler(const ProbeHandler& handler) = 0;
    virtual tent::Status bootstrap(const std::string& address,
                                   const tent::UbBootstrapDesc& request,
                                   tent::UbBootstrapDesc& response) = 0;
    virtual tent::Status probeBootstrap(
        const std::string& address, const ub::ProbeBootstrapRequest& request,
        ub::ProbeBootstrapResponse& response) = 0;
    virtual std::string locateMemory(void* addr) = 0;
};

// Owns physical URMA contexts, endpoint exchanges, pooled resources, route
// selection, probe recovery and business completions. The host calls the
// same interface for pooled and legacy UB. Each Batch is caller-serialized
// and freed once no further status queries are needed.
class Device final {
   public:
    struct Batch;

    explicit Device(
        std::shared_ptr<ub::UrmaAdapter> adapter = nullptr,
        std::shared_ptr<ub::ProbeResourceProvider> probe_provider = nullptr,
        std::shared_ptr<ub::ProbePoster> probe_poster = nullptr,
        ub::ProbePeerDescriptorSource* probe_peer_source = nullptr);
    ~Device();

    Device(const Device&) = delete;
    Device& operator=(const Device&) = delete;

    // Hosts can supply locality hints. With no topology the device discovers
    // its inventory from URMA.
    tent::Status install(const std::string& local_segment_name,
                         std::shared_ptr<DeviceHost> host,
                         std::shared_ptr<tent::Config> config,
                         std::shared_ptr<tent::Topology> local_topology = nullptr);
    tent::Status uninstall();

    // Pooled RM presents one device. It assigns physical paths internally.
    const char* virtualDeviceName() const;
    tent::Status allocateSubBatch(Batch*& batch, size_t max_size);
    tent::Status freeSubBatch(Batch*& batch, tent::BatchID progress_batch_id = 0);
    size_t batchSize(const Batch& batch) const;
    tent::Status submitTransferTasks(
        Batch& batch, const std::vector<tent::Request>& requests,
        tent::BatchID progress_batch_id = 0,
        const std::function<void(tent::BatchID)>& notify_progress = {},
        uint64_t legacy_device_mask = ~0ULL);
    tent::Status getTransferStatus(const Batch& batch, int task_id,
                                   tent::TransferStatus& status) const;
    tent::Status cancelTransferTask(Batch& batch, int task_id);

    tent::Status addMemoryBuffer(tent::BufferDesc& desc,
                                 const tent::MemoryOptions& options);
    tent::Status addMemoryBuffer(std::vector<tent::BufferDesc>& desc_list,
                                 const tent::MemoryOptions& options);
    tent::Status removeMemoryBuffer(tent::BufferDesc& desc);
    bool warmupMemory(void* addr, size_t length);

    double getEstimatedBandwidth() const;
    tent::Status getNicLoadStats(std::vector<tent::NicLoadStats>& stats) const;
    size_t probeLinkCount() const;
    size_t probeCampaignCount() const;
    bool probeStopped() const;
    uint64_t probeGeneration() const;
    ub::ProbeTopologyStats probeTopologyStats() const;
    ub::ProbeCoordinatorStats probeCoordinatorStats() const;
    uint64_t probePublicationIdentityFailures() const;
    ub::ProbeStats probeLinkStats() const;
    uint64_t poolGeneration() const;
    ub::UbPathRegistrySnapshot ubPathRegistryStats() const;
    ub::ColdResolveStats ubAsyncBootstrapStats() const;
    DeviceStats reliableDeviceStats() const;

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake::ub_reliability

#endif  // MOONCAKE_UB_RELIABILITY_DEVICE_H_
