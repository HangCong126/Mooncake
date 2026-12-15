// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <mutex>
#include <thread>

#include "loopback_urma_adapter.h"
#include "tent/common/config.h"
#include "tent/transport/ub/ub_probe_views.h"
#include "ub_reliability/device.h"

namespace mooncake::ub_reliability {
namespace {

using namespace mooncake::tent;

// A host using in-process metadata and message delivery. This test links the
// device library directly, without TENT's runtime, RPC or platform library.
class LocalHost final : public DeviceHost, public SegmentLookup {
   public:
    LocalHost() : lookup_(*this) {
        segment_->name = "local-host";
        segment_->rpc_server_addr = segment_->name;
        segment_->type = SegmentType::Memory;
        segment_->detail = MemorySegmentDesc{};
    }

    ub::UbSegmentLookup& segments() override { return lookup_; }

    SegmentDescRef getLocal() override {
        std::lock_guard lock(segment_mutex_);
        return segment_;
    }

    Status getRemote(SegmentDescRef&, const std::string&) override {
        return Status::InvalidArgument("This host only serves the local segment");
    }

    Status getRemoteCached(SegmentDescRef&, SegmentID) override {
        return Status::InvalidArgument("This host only serves the local segment");
    }

    Status invalidateRemote(SegmentID) override { return Status::OK(); }

    Status publish(const Publish& update) override {
        std::lock_guard lock(segment_mutex_);
        auto next = std::make_shared<SegmentDesc>(*segment_);
        ub::TentSegmentEditor editor(*next);
        CHECK_STATUS(update(editor));
        segment_ = std::move(next);
        return Status::OK();
    }

    void setBuffers(std::vector<BufferDesc> buffers) {
        std::lock_guard lock(segment_mutex_);
        auto next = std::make_shared<SegmentDesc>(*segment_);
        std::get<MemorySegmentDesc>(next->detail).buffers =
            std::move(buffers);
        segment_ = std::move(next);
    }

    void setBootstrapHandler(const BootstrapHandler& handler) override {
        std::lock_guard lock(handler_mutex_);
        bootstrap_ = handler;
    }

    void setProbeHandler(const ProbeHandler&) override {}

    Status bootstrap(const std::string& address, const UbBootstrapDesc& request,
                     UbBootstrapDesc& response) override {
        std::lock_guard lock(handler_mutex_);
        if (address == "local-host" && bootstrap_ &&
            bootstrap_(request, response) == 0) {
            return Status::OK();
        }
        return Status::InternalError("Local UB bootstrap failed");
    }

    Status probeBootstrap(const std::string&, const ub::ProbeBootstrapRequest&,
                          ub::ProbeBootstrapResponse&) override {
        return Status::NotImplemented("This test does not configure a probe peer");
    }

    std::string locateMemory(void*) override { return kWildcardLocation; }

   private:
    std::mutex segment_mutex_;
    SegmentDescRef segment_ = std::make_shared<SegmentDesc>();
    ub::TentSegmentLookup lookup_;
    std::mutex handler_mutex_;
    BootstrapHandler bootstrap_;
};

TEST(UbDeviceHostTest, InstallsAndTransfersWithoutTentRuntime) {
    auto host = std::make_shared<LocalHost>();
    auto config = std::make_shared<Config>();
    config->set("transports/ub/enable", true);
    // The caller keeps registered storage alive until the device is destroyed.
    std::array<char, 32> source{'r', 'e', 'a', 'd', 'y'};
    std::array<char, 32> target{};
    Device device(ub::mock::createLoopbackUrmaAdapter());
    auto status = device.install("local-host", host, config);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(device.virtualDeviceName(), nullptr);

    BufferDesc local{};
    local.addr = reinterpret_cast<uint64_t>(source.data());
    local.length = source.size();
    local.location = kWildcardLocation;
    BufferDesc remote{};
    remote.addr = reinterpret_cast<uint64_t>(target.data());
    remote.length = target.size();
    remote.location = kWildcardLocation;
    const MemoryOptions options{};
    ASSERT_TRUE(device.addMemoryBuffer(local, options).ok());
    ASSERT_TRUE(device.addMemoryBuffer(remote, options).ok());
    host->setBuffers({local, remote});

    Device::Batch* batch = nullptr;
    ASSERT_TRUE(device.allocateSubBatch(batch, 1).ok());
    Request request{};
    request.opcode = Request::WRITE;
    request.source = source.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = remote.addr;
    request.length = source.size();
    status = device.submitTransferTasks(*batch, {request});
    EXPECT_TRUE(status.ok()) << status.ToString();

    TransferStatus transfer{};
    if (status.ok()) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(3);
        do {
            status = device.getTransferStatus(*batch, 0, transfer);
            if (!status.ok() || transfer.s != PENDING) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        } while (std::chrono::steady_clock::now() < deadline);
    }
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(transfer.s, COMPLETED);
    if (transfer.s == COMPLETED) {
        EXPECT_EQ(source, target);
    }
    EXPECT_TRUE(device.freeSubBatch(batch).ok());
    EXPECT_TRUE(device.uninstall().ok());
}

}  // namespace
}  // namespace mooncake::ub_reliability
