// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ub/ub_transport.h"

#include <new>
#include <utility>

#include "ub_reliability/device.h"
#include "tent/transport/ub/ub_probe_views.h"

namespace mooncake::tent {
namespace {

class TentUbHost final : public ub_reliability::DeviceHost {
   public:
    explicit TentUbHost(std::shared_ptr<ControlService> control)
        : control_(std::move(control)),
          lookup_(control_->segmentManager()) {}

    ub::UbSegmentLookup& segments() override { return lookup_; }

    Status publish(const Publish& update) override {
        auto& manager = control_->segmentManager();
        CHECK_STATUS(manager.updateLocal([&](SegmentDesc& segment) -> Status {
            ub::TentSegmentEditor editor(segment);
            return update(editor);
        }));
        return manager.synchronizeLocal();
    }

    void setBootstrapHandler(const BootstrapHandler& handler) override {
        control_->setBootstrapUbCallback(handler);
    }

    void setProbeHandler(const ProbeHandler& handler) override {
        control_->setProbeBootstrapCallback(handler);
    }

    Status bootstrap(const std::string& address,
                     const UbBootstrapDesc& request,
                     UbBootstrapDesc& response) override {
        return ControlClient::bootstrapUb(address, request, response);
    }

    Status probeBootstrap(const std::string& address,
                          const ub::ProbeBootstrapRequest& request,
                          ub::ProbeBootstrapResponse& response) override {
        return ControlClient::probeBootstrapUb(address, request, response);
    }

    std::string locateMemory(void* address) override {
        auto locations = Platform::getLoader().getLocation(address, 1, true);
        return locations.empty() ? std::string{} : locations.front().location;
    }

   private:
    std::shared_ptr<ControlService> control_;
    ub::TentSegmentLookup lookup_;
};

struct UbSubBatch final : public Transport::SubBatch {
    explicit UbSubBatch(const ub_reliability::Device& device) : device(device) {}

    size_t size() const override { return batch ? device.batchSize(*batch) : 0; }

    const ub_reliability::Device& device;
    ub_reliability::Device::Batch* batch{nullptr};
};

}  // namespace

UbTransport::UbTransport(
    std::shared_ptr<ub::UrmaAdapter> adapter,
    std::shared_ptr<ub::ProbeResourceProvider> probe_provider,
    std::shared_ptr<ub::ProbePoster> probe_poster,
    ub::ProbePeerDescriptorSource* probe_peer_source)
    : device_(std::make_unique<ub_reliability::Device>(
          adapter ? std::move(adapter) : ub::createDefaultUrmaAdapter(),
          std::move(probe_provider), std::move(probe_poster),
          probe_peer_source)) {}

UbTransport::~UbTransport() = default;

Status UbTransport::install(std::string& local_segment_name,
                            std::shared_ptr<ControlService> metadata,
                            std::shared_ptr<Topology> local_topology,
                            std::shared_ptr<Config> conf) {
    if (!metadata) {
        return Status::InvalidArgument("UB requires a control service" LOC_MARK);
    }
    std::shared_ptr<ub::UbLocalTopology> neutral_topology;
    if (local_topology) {
        neutral_topology =
            std::make_shared<ub::TentLocalTopology>(std::move(local_topology));
    }
    CHECK_STATUS(device_->install(
        local_segment_name, std::make_shared<TentUbHost>(std::move(metadata)),
        std::move(conf), std::move(neutral_topology)));
    caps.dram_to_dram = true;
    return Status::OK();
}

Status UbTransport::uninstall() {
    auto status = device_->uninstall();
    caps = Capabilities{};
    return status;
}

const char* UbTransport::virtualDeviceName() const {
    return device_->virtualDeviceName();
}

Status UbTransport::allocateSubBatch(SubBatchRef& batch, size_t max_size) {
    batch = nullptr;
    std::unique_ptr<UbSubBatch> wrapper(new (std::nothrow) UbSubBatch(*device_));
    if (!wrapper) {
        return Status::InternalError("Unable to allocate UB sub-batch" LOC_MARK);
    }
    CHECK_STATUS(device_->allocateSubBatch(wrapper->batch, max_size));
    batch = wrapper.release();
    return Status::OK();
}

Status UbTransport::freeSubBatch(SubBatchRef& batch) {
    auto* wrapper = dynamic_cast<UbSubBatch*>(batch);
    if (!wrapper) {
        return Status::InvalidArgument("Invalid UB sub-batch" LOC_MARK);
    }
    CHECK_STATUS(device_->freeSubBatch(wrapper->batch, batch->progress_batch_id));
    delete wrapper;
    batch = nullptr;
    return Status::OK();
}

Status UbTransport::submitTransferTasks(
    SubBatchRef batch, const std::vector<Request>& requests) {
    auto* wrapper = dynamic_cast<UbSubBatch*>(batch);
    if (!wrapper) {
        return Status::InvalidArgument("Invalid UB sub-batch" LOC_MARK);
    }
    return device_->submitTransferTasks(*wrapper->batch, requests,
                                        batch->progress_batch_id,
                                        batch->notify_progress,
                                        batch->device_mask);
}

Status UbTransport::getTransferStatus(SubBatchRef batch, int task_id,
                                     TransferStatus& status) {
    auto* wrapper = dynamic_cast<UbSubBatch*>(batch);
    if (!wrapper) {
        return Status::InvalidArgument("Invalid UB sub-batch" LOC_MARK);
    }
    return device_->getTransferStatus(*wrapper->batch, task_id, status);
}

Status UbTransport::getTaskTiming(SubBatchRef batch, int task_id,
                                  TentTaskTiming& timing) {
    auto* ub_batch = dynamic_cast<UbSubBatch*>(batch);
    if (!ub_batch || task_id < 0 ||
        static_cast<size_t>(task_id) >= ub_batch->task_list.size()) {
        return Status::InvalidArgument("Invalid UB task ID" LOC_MARK);
    }
    auto snapshot = ub_batch->task_list[task_id]->timingSnapshot();
    if (!snapshot.has_value()) {
        return Status::InvalidArgument(
            "UB task timing requested before terminal state" LOC_MARK);
    }
    timing = std::move(snapshot.value());
    return Status::OK();
}

Status UbTransport::cancelTransferTask(SubBatchRef batch, int task_id) {
    auto* wrapper = dynamic_cast<UbSubBatch*>(batch);
    if (!wrapper) {
        return Status::InvalidArgument("Invalid UB sub-batch" LOC_MARK);
    }
    return device_->cancelTransferTask(*wrapper->batch, task_id);
}

Status UbTransport::addMemoryBuffer(BufferDesc& desc,
                                    const MemoryOptions& options) {
    return device_->addMemoryBuffer(desc, options);
}

Status UbTransport::addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                                    const MemoryOptions& options) {
    return device_->addMemoryBuffer(desc_list, options);
}

Status UbTransport::removeMemoryBuffer(BufferDesc& desc) {
    return device_->removeMemoryBuffer(desc);
}

bool UbTransport::warmupMemory(void* addr, size_t length) {
    return device_->warmupMemory(addr, length);
}

size_t UbTransport::probeLinkCount() const {
    return device_->probeLinkCount();
}

size_t UbTransport::probeCampaignCount() const {
    return device_->probeCampaignCount();
}

bool UbTransport::probeStopped() const {
    return device_->probeStopped();
}

uint64_t UbTransport::probeGeneration() const {
    return device_->probeGeneration();
}

ub::ProbeTopologyStats UbTransport::probeTopologyStats() const {
    return device_->probeTopologyStats();
}

ub::ProbeCoordinatorStats UbTransport::probeCoordinatorStats() const {
    return device_->probeCoordinatorStats();
}

uint64_t UbTransport::probePublicationIdentityFailures() const {
    return device_->probePublicationIdentityFailures();
}

ub::ProbeStats UbTransport::probeLinkStats() const {
    return device_->probeLinkStats();
}

uint64_t UbTransport::poolGeneration() const {
    return device_->poolGeneration();
}

ub::UbPathRegistrySnapshot UbTransport::ubPathRegistryStats() const {
    return device_->ubPathRegistryStats();
}

ub::ColdResolveStats UbTransport::ubAsyncBootstrapStats() const {
    return device_->ubAsyncBootstrapStats();
}

ub_reliability::DeviceStats UbTransport::reliableDeviceStats() const {
    return device_->reliableDeviceStats();
}

double UbTransport::getEstimatedBandwidth() const {
    return device_->getEstimatedBandwidth();
}

Status UbTransport::getNicLoadStats(std::vector<NicLoadStats>& stats) const {
    return device_->getNicLoadStats(stats);
}

}  // namespace mooncake::tent
