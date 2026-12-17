// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "adapter.h"
#include "../tests/fake_urma.h"

#include <gtest/gtest.h>
#include <array>
#include <thread>

#include "tent/runtime/segment_manager.h"
#include "tent/runtime/segment_registry.h"
#include "tent/transport/ub/topology_attrs.h"
#include "tent/transport/ub/ub_transport.h"

namespace mooncake::tent::ub {
namespace {

DeviceInfo logicalNic() {
    DeviceInfo info;
    info.topology_name = "ub:reliable_dev:eid0";
    info.native_device_name = "reliable_dev";
    info.native_device_path = "/fake/reliable_dev";
    info.eid = "0001:0000:0000:0000:0000:0000:0000:0000";
    info.active = true;
    info.capabilities.max_jfc = 4;
    info.capabilities.max_jetty = 64;
    return info;
}

std::shared_ptr<UrmaAdapter> reliableAdapter(
    ub_reliability::Options options = {},
    const std::vector<uint16_t>& scopes = {}, bool probe = true) {
    options.native_probe = probe;
    std::vector<ub_reliability::Rail> rails(scopes.empty() ? 2 : scopes.size());
    uint32_t id = 0;
    for (auto& r : rails) {
        r.id = ++id;
        r.context = std::make_shared<urma_context_t>();
        r.context->eid_index = id;
        if (!scopes.empty()) {
            auto& eid = r.context->eid;
            eid.raw[0] = 0xfe;
            eid.raw[1] = 0x80;
            eid.raw[4] = scopes[id - 1] >> 8;
            eid.raw[5] = scopes[id - 1] & 0xff;
            eid.raw[15] = id;
        }
        r.jfc.depth = r.jfr.depth = r.jetty.jfs_cfg.depth = 64;
        r.jfr.max_sge = r.jetty.jfs_cfg.max_sge = 1;
        r.jfr.trans_mode = r.jetty.jfs_cfg.trans_mode = URMA_TM_RM;
    }
    return ub_reliability::makeTentAdapter(logicalNic(), std::move(rails),
                                           std::move(options));
}

struct PeerSide {
    std::shared_ptr<UrmaAdapter> adapter;
    ContextPtr ctx;
    JfcPtr queue;
    JettyPtr jetty;
    LocalSegmentPtr local;
    RemoteSegmentPtr remote;
    RemoteJettyInfo info;
    bool bound{};

    void open(const std::vector<uint16_t>& scopes, bool require_scope = true,
              bool probe = true) {
        ub_reliability::Options options;
        options.require_same_eid_scope = require_scope;
        adapter = reliableAdapter(options, scopes, probe);
        BondingOptions opts;
        opts.transport_mode = TransportMode::kRm;
        ASSERT_TRUE(adapter->initialize().ok());
        ASSERT_TRUE(adapter->openContext(logicalNic(), opts, ctx).ok());
        ASSERT_TRUE(adapter->createJfc(ctx, {}, queue).ok());
        ASSERT_TRUE(adapter->createJetty(ctx, queue, {}, jetty).ok());
        info.transport_mode = TransportMode::kRm;
        ASSERT_TRUE(adapter->exportJettyContext(jetty, info.context).ok());
        ASSERT_TRUE(
            adapter->registerLocalSegment(ctx, 4096, 128, {}, local).ok());
    }
    ~PeerSide() {
        if (!adapter) return;
        if (remote) {
            EXPECT_TRUE(adapter->unimportRemoteSegment(remote).ok());
        }
        if (local) {
            EXPECT_TRUE(adapter->unregisterLocalSegment(local).ok());
        }
        if (bound) {
            EXPECT_TRUE(adapter->unbindJetty(jetty).ok());
        }
        if (jetty) {
            EXPECT_TRUE(adapter->deleteJetty(jetty).ok());
        }
        if (queue) {
            EXPECT_TRUE(adapter->deleteJfc(queue).ok());
        }
        if (ctx) {
            EXPECT_TRUE(adapter->closeContext(ctx).ok());
        }
        EXPECT_TRUE(adapter->shutdown().ok());
    }
};

TEST(PhysicalRouting, PairsJettyAndSegmentByEidNotOrdinal) {
    struct Case {
        std::vector<uint16_t> local, remote;
        bool require_scope, allowed;
    };
    for (const auto& c :
         std::vector<Case>{{{0x3f}, {0x3e}, true, false},
                           {{0x3f}, {0x3e}, false, true},
                           {{0x3f, 0x3e}, {0xab3e, 0xcd3f}, true, true},
                           {{0x3f, 0x3e}, {0x3e}, true, true},
                           {{0x3e}, {0x3f, 0x3e}, true, true}}) {
        ASSERT_EQ(fake::state.live, 0);
        fake::state = {};
        PeerSide a, b;
        ASSERT_NO_FATAL_FAILURE(a.open(c.local, c.require_scope));
        ASSERT_NO_FATAL_FAILURE(b.open(c.remote));
        auto& api = *a.adapter;
        a.bound = api.bindJetty(a.jetty, b.info).ok();
        EXPECT_EQ(a.bound, c.allowed);
        EXPECT_EQ(
            api.importRemoteSegment(a.ctx, b.local->descriptor(), {}, a.remote)
                .ok(),
            c.allowed);
        if (!a.bound || !a.remote) continue;
        WorkRequest wr;
        wr.operation = Operation::WRITE;
        wr.local_address = wr.remote_address = 4096;
        wr.length = 32;
        wr.local_segment = a.local;
        wr.remote_segment = a.remote;
        for (size_t n = 0; n < 2; ++n) {
            wr.token = n + 1;
            size_t posted{};
            ASSERT_TRUE(api.post(a.jetty, {wr}, posted).ok());
            ASSERT_EQ(posted, 1u);
            const auto& call = fake::state.calls.at(n);
            const auto& dst = call.tx.rw.dst.sge->tseg->seg.ubva.eid;
            EXPECT_EQ(call.tx.tjetty->id.eid.raw[15], dst.raw[15]);
            if (c.require_scope) {
                EXPECT_EQ(dst.raw[5], c.local.at(call.rail - 1) & 0xff);
            }
            fake::state.finish(n, 32);
            std::vector<Completion> out;
            ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
            ASSERT_EQ(out.size(), 1u);
            EXPECT_EQ(out[0].category, CompletionCategory::SUCCESS);
        }
    }
    EXPECT_EQ(fake::state.live, 0);
}

TEST(PhysicalRouting, MissingProbeAreaDoesNotDisableBusinessTraffic) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    PeerSide a, b;
    ASSERT_NO_FATAL_FAILURE(a.open({0x3f}));
    ASSERT_NO_FATAL_FAILURE(b.open({0x3f}, true, false));
    auto& api = *a.adapter;
    a.bound = api.bindJetty(a.jetty, b.info).ok();
    ASSERT_TRUE(a.bound);
    ASSERT_TRUE(
        api.importRemoteSegment(a.ctx, b.local->descriptor(), {}, a.remote)
            .ok());
    WorkRequest wr;
    wr.operation = Operation::WRITE;
    wr.local_address = wr.remote_address = 4096;
    wr.length = 32;
    wr.local_segment = a.local;
    wr.remote_segment = a.remote;
    wr.token = 27;
    size_t posted = 0;
    ASSERT_TRUE(api.post(a.jetty, {wr}, posted).ok());
    ASSERT_EQ(posted, 1u);
    fake::state.finish(0, 0, URMA_CR_LOC_ACCESS_ERR);
    std::vector<Completion> out;
    ASSERT_TRUE(api.poll(a.queue, 1, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out.front().native_status, 4);
    EXPECT_EQ(fake::state.calls.size(), 1u);
}

class ReliableTransport : public ::testing::TestWithParam<bool> {};

TEST_P(ReliableTransport, TransportSplitsReadWriteAndAggregatesShortTail) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    fake::state.loopback = true;
    // Only a proven zero-acceptance error may be retried on the other rail.
    if (GetParam()) fake::state.reject = EIO;
    auto topology = std::make_shared<Topology>();
    Topology::NicEntry nic{.name = logicalNic().topology_name,
                           .pci_bus_id = "0000:00:00.0",
                           .type = Topology::NIC_UB,
                           .numa_node = 0};
    encodeTopologyDeviceAttributes(logicalNic(), 0, nic.device_attrs);
    topology->nic_list_.push_back(std::move(nic));
    Topology::MemEntry memory;
    memory.name = kWildcardLocation;
    memory.type = Topology::MEM_HOST;
    memory.numa_node = -1;
    memory.device_list[0].push_back(0);
    topology->mem_list_.push_back(std::move(memory));
    auto control = std::make_shared<ControlService>("p2p", "", nullptr);
    uint16_t port = 0;
    ASSERT_TRUE(control->start(port).ok());
    std::string name = "127.0.0.1:" + std::to_string(port);
    ASSERT_TRUE(control->segmentManager()
                    .updateLocal([&](SegmentDesc& seg) {
                        seg.name = seg.rpc_server_addr = name;
                        seg.machine_id = "local";
                        seg.type = SegmentType::Memory;
                        seg.detail = MemorySegmentDesc{};
                        std::get<MemorySegmentDesc>(seg.detail).topology =
                            *topology;
                        return Status::OK();
                    })
                    .ok());

    auto config = std::make_shared<Config>();
    config->set("transports/ub/enable", true);
    config->set("transports/ub/trans_mode", "RM");
    config->set("transports/ub/worker_count", 1);
    config->set("transports/ub/poller_count", 1);
    config->set("transports/ub/jfc_per_context", 2);
    config->set("transports/ub/jetty_per_endpoint", 2);
    config->set("transports/ub/max_endpoints", 16);
    config->set("transports/ub/slice_size", 16);
    config->set("transports/ub/max_slices_per_task", 3);
    std::array<char, 40> src{}, dst{};
    for (size_t i = 0; i < src.size(); ++i) src[i] = char(i + 1);
    const auto expected = src;
    UbTransport transport(reliableAdapter());
    auto status = transport.install(name, control, topology, config);
    ASSERT_TRUE(status.ok()) << status;
    std::vector<BufferDesc> buffers(2);
    buffers[0].addr = reinterpret_cast<uint64_t>(src.data());
    buffers[1].addr = reinterpret_cast<uint64_t>(dst.data());
    for (auto& buf : buffers) {
        buf.length = src.size();
        buf.location = kWildcardLocation;
    }
    MemoryOptions opts;
    opts.perm = kGlobalReadWrite;
    ASSERT_TRUE(transport.addMemoryBuffer(buffers, opts).ok());
    ASSERT_TRUE(control->segmentManager()
                    .updateLocal([&](SegmentDesc& seg) {
                        std::get<MemorySegmentDesc>(seg.detail).buffers =
                            buffers;
                        return Status::OK();
                    })
                    .ok());
    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(batch, 2).ok());
    Request req{Request::WRITE, src.data(), LOCAL_SEGMENT_ID, buffers[1].addr,
                src.size()};
    for (int i = 0; i < 2; ++i) {
        if (i) {
            src.fill(0);
            req.opcode = Request::READ;
        }
        ASSERT_TRUE(transport.submitTransferTasks(batch, {req}).ok());
        TransferStatus result{PENDING, 0};
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (result.s == PENDING &&
               std::chrono::steady_clock::now() < deadline) {
            ASSERT_TRUE(transport.getTransferStatus(batch, i, result).ok());
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(result.s, COMPLETED);
        EXPECT_EQ(result.transferred_bytes, src.size());
        EXPECT_EQ(dst, expected);
        EXPECT_EQ(src, expected);
    }
    EXPECT_EQ(batch->size(), 2u);
    EXPECT_TRUE(transport.freeSubBatch(batch).ok());
    EXPECT_TRUE(transport.uninstall().ok());
    control.reset();
    const size_t skipped = GetParam() ? 1 : 0;
    // The probe uses a dedicated one-byte WRITE. Count it separately from
    // the six application slices, which may use different physical rails.
    ASSERT_EQ(fake::state.calls.size(), 6u + 2 * skipped);
    ASSERT_EQ(fake::state.lengths.size(), 6u + skipped);
    EXPECT_EQ(fake::state.calls.front().rail, 1u);
    if (skipped) EXPECT_EQ(fake::state.calls[1].rail, 2u);
    size_t business = 0;
    for (size_t i = 0; i < fake::state.lengths.size(); ++i) {
        const auto& call = fake::state.calls[i + skipped];
        if (fake::state.lengths[i] == 1) {
            EXPECT_TRUE(GetParam());
            EXPECT_EQ(call.rail, 1u);
            EXPECT_EQ(call.tx.opcode, URMA_OPC_WRITE);
            EXPECT_NE(call.jfc, fake::state.calls.front().jfc);
            continue;
        }
        EXPECT_EQ(call.tx.opcode,
                  business < 3 ? URMA_OPC_WRITE : URMA_OPC_READ);
        EXPECT_EQ(fake::state.lengths[i], business % 3 == 2 ? 8 : 16);
        ++business;
    }
    EXPECT_EQ(business, 6u);
    EXPECT_EQ(fake::state.non_ctp, 0);
    EXPECT_EQ(fake::state.live, 0);
}

INSTANTIATE_TEST_SUITE_P(Rails, ReliableTransport, ::testing::Bool());

class ReliableDrain : public ::testing::TestWithParam<bool> {};

TEST_P(ReliableDrain, NoReplayOnDrainTimeoutAndOnlyAcceptedPrefixCompletes) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    bool fenced = false;
    ub_reliability::Options options;
    options.drained = [&](auto, auto*, auto*, auto*) { return fenced; };
    if (GetParam()) {
        fake::state.unknown = EIO;
        fake::state.hold_marker = true;
    }
    auto a = reliableAdapter(std::move(options));
    ASSERT_TRUE(a->initialize().ok());
    ContextPtr ctx;
    BondingOptions opts;
    EXPECT_FALSE(a->openContext(logicalNic(), opts, ctx).ok());
    opts.transport_mode = TransportMode::kRm;
    ASSERT_TRUE(a->openContext(logicalNic(), opts, ctx).ok());
    JfcPtr q, other;
    JettyPtr j;
    ASSERT_TRUE(a->createJfc(ctx, {}, q).ok());
    ASSERT_TRUE(a->createJfc(ctx, {}, other).ok());
    ASSERT_TRUE(a->createJetty(ctx, q, {}, j).ok());
    RemoteJettyInfo peer;
    peer.transport_mode = TransportMode::kRm;
    ASSERT_TRUE(a->exportJettyContext(j, peer.context).ok());
    auto bad = peer;
    bad.context.pop_back();
    EXPECT_FALSE(a->bindJetty(j, bad).ok());
    ASSERT_TRUE(a->bindJetty(j, peer).ok());
    WorkRequest wr;
    wr.operation = Operation::WRITE;
    wr.token = 81;
    wr.length = 32;
    wr.local_address = wr.remote_address = 4096;
    ASSERT_TRUE(
        a->registerLocalSegment(ctx, 4096, 128, {}, wr.local_segment).ok());
    auto desc = wr.local_segment->descriptor();
    auto wrong = desc;
    wrong.hex[0] = 'Z';
    EXPECT_FALSE(
        a->importRemoteSegment(ctx, wrong, {}, wr.remote_segment).ok());
    ASSERT_TRUE(a->importRemoteSegment(ctx, desc, {}, wr.remote_segment).ok());
    size_t accepted{};
    if (!GetParam()) {
        // Provider pressure is not evidence of a faulty link. A deferred
        // WR must remain pinned, resume on poll and be delivered once.
        auto deferred = wr;
        deferred.token = 80;
        fake::state.reject = EAGAIN;
        ASSERT_TRUE(a->post(j, {deferred}, accepted).ok());
        ASSERT_EQ(accepted, 1u);
        EXPECT_FALSE(a->unregisterLocalSegment(wr.local_segment).ok());
        std::vector<Completion> early;
        ASSERT_TRUE(a->poll(q, 1, early).ok());
        ASSERT_TRUE(early.empty());
        ASSERT_EQ(fake::state.calls.size(), 2u);
        fake::state.finish(1, 32);
        ASSERT_TRUE(a->poll(q, 1, early).ok());
        ASSERT_EQ(early.size(), 1u);
        EXPECT_EQ(early[0].token, deferred.token);
        EXPECT_EQ(early[0].category, CompletionCategory::SUCCESS);
        // CQE 4 is retryable in the 1113 worker. A successful probe
        // completes only on its private JFC.
        deferred.token = 79;
        ASSERT_TRUE(a->post(j, {deferred}, accepted).ok());
        fake::state.finish(2, 0, URMA_CR_LOC_ACCESS_ERR);
        ASSERT_TRUE(a->poll(q, 1, early).ok());
        ASSERT_EQ(early.size(), 1u);
        EXPECT_EQ(early[0].native_status, 4);
        EXPECT_EQ(early[0].category, CompletionCategory::REMOTE_PATH_ERROR);
        ASSERT_EQ(fake::state.calls.size(), 4u);
        fake::state.finish(3, 1);
        ASSERT_TRUE(a->poll(q, 1, early).ok());
        EXPECT_TRUE(early.empty());
        fake::state.calls.clear();

        // A missing completion on one rail must not block unrelated TENT
        // tokens or hold their physical credits and segment references.
        auto second = wr;
        second.token = 82;
        ASSERT_TRUE(a->post(j, {wr, second}, accepted).ok());
        ASSERT_EQ(accepted, 2u);
        ASSERT_NE(fake::state.calls[0].rail, fake::state.calls[1].rail);
        fake::state.finish(1, 32);
        ASSERT_TRUE(a->poll(q, 2, early).ok());
        EXPECT_EQ(early.size(), 1u);
        if (!early.empty()) EXPECT_EQ(early.front().token, second.token);
        fake::state.finish(0, 32);
        ASSERT_TRUE(a->poll(q, 2, early).ok());
        EXPECT_EQ(early.size(), 1u);
        if (!early.empty()) {
            EXPECT_EQ(early.front().token, wr.token);
        }
        fake::state.calls.clear();
    }
    // The second WR repeats a live TENT token.
    EXPECT_FALSE(a->post(j, {wr, wr}, accepted).ok());
    EXPECT_EQ(accepted, 1u);
    std::vector<Completion> out;
    EXPECT_FALSE(a->quiesceJetty(j, 1, out).ok());
    EXPECT_TRUE(out.empty());
    EXPECT_FALSE(a->unbindJetty(j).ok());
    EXPECT_FALSE(a->unregisterLocalSegment(wr.local_segment).ok());
    EXPECT_FALSE(a->post(j, {wr}, accepted).ok());
    EXPECT_EQ(accepted, 0u);
    const size_t expected_calls = GetParam() ? 2 : 1;
    ASSERT_EQ(fake::state.calls.size(), expected_calls);
    if (GetParam()) {
        EXPECT_EQ(fake::state.calls[1].tx.opcode, URMA_OPC_WRITE);
        EXPECT_NE(fake::state.calls[1].jfc, fake::state.calls[0].jfc);
        fake::state.finish(1, 1);
        fenced = true;
    } else {
        fake::state.finish(0, 32);
    }
    ASSERT_TRUE(a->poll(other, 1, out).ok());
    EXPECT_TRUE(out.empty());
    ASSERT_TRUE(a->quiesceJetty(j, 10, out).ok());
    ASSERT_EQ(out.size(), 1u);
    EXPECT_EQ(out[0].token, wr.token);
    EXPECT_EQ(out[0].local_jetty_id, j->id());
    EXPECT_EQ(out[0].category, GetParam() ? CompletionCategory::ENDPOINT_ERROR
                                          : CompletionCategory::SUCCESS);
    EXPECT_EQ(fake::state.calls.size(), expected_calls);
    ASSERT_TRUE(a->poll(q, 1, out).ok());
    EXPECT_TRUE(out.empty());
    EXPECT_TRUE(a->unimportRemoteSegment(wr.remote_segment).ok());
    EXPECT_TRUE(a->unregisterLocalSegment(wr.local_segment).ok());
    EXPECT_TRUE(a->unbindJetty(j).ok());
    EXPECT_TRUE(a->deleteJetty(j).ok());
    EXPECT_TRUE(a->deleteJfc(q).ok());
    EXPECT_TRUE(a->deleteJfc(other).ok());
    EXPECT_TRUE(a->closeContext(ctx).ok());
    EXPECT_TRUE(a->shutdown().ok());
    EXPECT_EQ(fake::state.live, 0);
}

INSTANTIATE_TEST_SUITE_P(Evidence, ReliableDrain, ::testing::Bool());
}  // namespace
}  // namespace mooncake::tent::ub
