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

#include "ub_reliability/bootstrap_types.h"
#include "ub_reliability/config_view.h"
#include "ub_reliability/local_topology.h"
#include "ub_reliability/probe_bootstrap.h"
#include "ub_reliability/probe_stats.h"
#include "ub_reliability/reliable_device.h"
#include "ub_reliability/segment_lookup.h"
#include "ub_reliability/types.h"

namespace mooncake::tent::ub {
class ProbePeerDescriptorSource;
class ProbeResourceProvider;
class ProbePoster;
struct ColdResolveStats;
struct UbPathRegistrySnapshot;
}  // namespace mooncake::tent::ub

namespace mooncake::ub_reliability {

namespace ub = tent::ub;
using tent::UbBootstrapDesc;

// The host supplies metadata storage, message delivery and memory locality.
// Handler replacement must wait for running handlers before returning.
// Bootstrap calls may run concurrently and must have a bounded wait.
class DeviceHost {
   public:
    using Publish = std::function<Status(ub::UbSegmentEditor&)>;
    using BootstrapHandler =
        std::function<int(const UbBootstrapDesc&, UbBootstrapDesc&)>;
    using ProbeHandler = std::function<int(const ub::ProbeBootstrapRequest&,
                                           ub::ProbeBootstrapResponse&)>;

    virtual ~DeviceHost() = default;
    virtual ub::UbSegmentLookup& segments() = 0;
    virtual Status publish(const Publish& update) = 0;
    virtual void setBootstrapHandler(const BootstrapHandler& handler) = 0;
    virtual void setProbeHandler(const ProbeHandler& handler) = 0;
    virtual Status bootstrap(const std::string& address,
                             const UbBootstrapDesc& request,
                             UbBootstrapDesc& response) = 0;
    virtual Status probeBootstrap(const std::string& address,
                                  const ub::ProbeBootstrapRequest& request,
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

    // The host supplies its provider adapter. TENT chooses its default native
    // adapter in UbTransport; this module does not link a host-specific factory.
    explicit Device(
        std::shared_ptr<ub::UrmaAdapter> adapter,
        std::shared_ptr<ub::ProbeResourceProvider> probe_provider = nullptr,
        std::shared_ptr<ub::ProbePoster> probe_poster = nullptr,
        ub::ProbePeerDescriptorSource* probe_peer_source = nullptr);
    ~Device();

    Device(const Device&) = delete;
    Device& operator=(const Device&) = delete;

    // Hosts can supply locality hints. With no topology the device discovers
    // its inventory from URMA.
    Status install(const std::string& local_segment_name,
                   std::shared_ptr<DeviceHost> host,
                   std::shared_ptr<ub::UbConfigView> config,
                   std::shared_ptr<ub::UbLocalTopology> local_topology = nullptr);
    Status uninstall();

    // Pooled RM presents one device. It assigns physical paths internally.
    const char* virtualDeviceName() const;
    Status allocateSubBatch(Batch*& batch, size_t max_size);
    Status freeSubBatch(Batch*& batch, ub::BatchID progress_batch_id = 0);
    size_t batchSize(const Batch& batch) const;
    Status submitTransferTasks(
        Batch& batch, const std::vector<ub::Request>& requests,
        ub::BatchID progress_batch_id = 0,
        const std::function<void(ub::BatchID)>& notify_progress = {},
        uint64_t legacy_device_mask = ~0ULL);
    Status getTransferStatus(const Batch& batch, int task_id,
                             ub::TransferStatus& status) const;
    Status getTaskTiming(const Batch& batch, int task_id,
                         ub::TentTaskTiming& timing) const;
    Status cancelTransferTask(Batch& batch, int task_id);

    Status addMemoryBuffer(ub::BufferDesc& desc,
                           const ub::MemoryOptions& options);
    Status addMemoryBuffer(std::vector<ub::BufferDesc>& desc_list,
                           const ub::MemoryOptions& options);
    Status removeMemoryBuffer(ub::BufferDesc& desc);
    bool warmupMemory(void* addr, size_t length);

    double getEstimatedBandwidth() const;
    Status getNicLoadStats(std::vector<ub::NicLoadStats>& stats) const;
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
