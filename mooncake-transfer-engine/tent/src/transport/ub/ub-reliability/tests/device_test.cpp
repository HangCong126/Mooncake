// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "fake_urma.h"

#include <cstdio>
#include <cstdlib>
#include <thread>

using namespace mooncake::ub_reliability;
using fake::state;

namespace {
#define CHECK(expr)                                                 \
    do {                                                            \
        if (!(expr)) {                                              \
            std::fprintf(stderr, "line %d: %s\n", __LINE__, #expr); \
            std::abort();                                           \
        }                                                           \
    } while (0)

std::vector<Rail> rails() {
    std::vector<Rail> result(2);
    int i = 0;
    for (auto& rail : result) {
        rail.id = ++i;
        rail.context = std::make_shared<urma_context_t>();
        rail.context->eid_index = i;
        rail.jfc.depth = 4;
        rail.jfr.depth = 4;
        rail.jfr.max_sge = 4;
        rail.jfr.trans_mode = URMA_TM_RM;
        rail.jetty.jfs_cfg.depth = 4;
        rail.jetty.jfs_cfg.max_sge = 4;
        rail.jetty.jfs_cfg.trans_mode = URMA_TM_RM;
    }
    return result;
}

struct Fixture {
    bool fenced{}, healthy{true};
    std::unique_ptr<Device> d;
    urma_target_jetty_t* target;
    urma_target_seg_t *local, *remote;
    urma_sge_t buffer[2]{}, peer{};
    urma_jfs_wr_t send{}, *bad{};
    urma_jfr_wr_t recv{}, *bad_rx{};
    urma_cr_t out[8]{};

    Fixture(int timeout_ms = 0, int slots = 1,
            std::vector<Rail> paths = rails()) {
        CHECK(!state.live);
        state = {};
        Options options;
        options.logical_id = 42;
        options.send_jettys_per_rail = slots;
        options.send_timeout = std::chrono::milliseconds(timeout_ms);
        options.probe_interval = std::chrono::milliseconds(0);
        options.probe = [&](PathId id) { return id != 1 || healthy; };
        options.drained = [&](auto, auto*, auto*, auto*) { return fenced; };
        const auto count = paths.size();
        d = Device::create(std::move(paths), options);
        CHECK(d && d->jettyIds().at(1).id == 12);
        std::vector<Peer> peers(count);
        std::vector<RemoteSegment> segments(count);
        for (size_t i = 0; i < count; ++i) {
            peers[i].jetty.type = URMA_JETTY;
            peers[i].jetty.trans_mode = URMA_TM_RM;
            peers[i].jetty.jetty_id.id = 101 + i;
            segments[i].segment.ubva.va = 4096 + 4096 * i;
            segments[i].segment.len = 256;
        }
        target = d->importJetty(peers);
        remote = d->importSegment(segments);
        urma_seg_cfg_t cfg{};
        cfg.va = 1024;
        cfg.len = 256;
        local = d->registerSegment(std::vector<urma_seg_cfg_t>(count, cfg));
        CHECK(local && remote && target &&
              d->descriptors(local).at(1).token_id == 2);
        buffer[0] = {1024, 16, local, nullptr};
        buffer[1] = {1040, 32, local, nullptr};
        peer = {4100, 48, remote, nullptr};
        send.opcode = URMA_OPC_SEND;
        send.flag.bs.complete_enable = 1;
        send.user_ctx = 1;
        send.tjetty = target;
        send.send.src = {buffer, 2};
        recv.src = {buffer, 2};
    }
    int post() { return d->postJettySendWr(&send, &bad); }
    int poll() { return d->pollJfc(8, out); }
    ~Fixture() { CHECK(d->close() == 0 && !state.live); }
};

void testYltFifo() {
    Fixture f;
    f.send.send.src = {};
    CHECK(!f.post());
    f.send.send.src = {f.buffer, 1};
    CHECK(!f.post());
    CHECK(state.calls[0].token != state.calls[1].token);
    CHECK(!state.calls[0].tx.send.src.num_sge);
    CHECK(f.send.user_ctx == 1 && f.buffer[0].tseg == f.local);
    CHECK(f.d->releaseSegment(f.local) == EBUSY);
    CHECK(f.d->unimportJetty(f.target) == EBUSY);
    state.finish(1, 16);
    CHECK(!f.poll());
    state.finish(0);
    CHECK(f.poll() == 2);
    CHECK(f.out[0].completion_len == 0 && f.out[1].completion_len == 16);
    CHECK(f.out[0].user_ctx == 1 && f.out[1].user_ctx == 1);
    CHECK(f.d->releaseSegment(f.local) == 0);
    CHECK(f.d->unimportJetty(f.target) == 0);
}

void testCapsuleAndReceive() {
    auto paths = rails();
    paths.front().topology_rank = 5;
    Fixture f(0, 1, std::move(paths));
    CHECK(f.d->activePath() == 2);
    CHECK(f.d->activate(1, 1) == ESTALE);
    f.send.opcode = URMA_OPC_SEND_IMM;
    f.send.send.imm_data = 456;
    f.send.user_ctx = 0x12345678;
    f.send.flag.bs.inline_flag = f.send.flag.bs.fence = 1;
    f.recv.user_ctx = 99;
    CHECK(!f.d->postJfrWr(&f.recv, &f.bad_rx));
    CHECK(!f.post());
    auto& tx = state.calls[1].tx;
    CHECK(tx.flag.bs.inline_flag && tx.flag.bs.fence &&
          tx.send.imm_data == 456);
    CHECK(tx.tjetty->id.id == 102 && tx.send.src.num_sge == 2);
    CHECK(tx.send.src.sge[1].tseg->seg.token_id == 2);
    CHECK(state.calls[0].jfr &&
          state.calls[0].rx.src.sge[0].tseg->seg.token_id == 2);
    state.finish(1);
    CHECK(f.poll() == 1 && f.out[0].user_ctx == 0x12345678 &&
          !f.out[0].flag.bs.s_r);
    CHECK(f.d->activate(1, 2) == EBUSY);
    state.finish(0, 12);
    CHECK(f.poll() == 1 && f.out[0].user_ctx == 99 && f.out[0].flag.bs.s_r);
    CHECK(f.out[0].local_id == 42 && f.out[0].remote_id.id == 101);
    CHECK(f.out[0].imm_data == 123 && f.out[0].completion_len == 12);
    f.send.opcode = URMA_OPC_SEND_INVALIDATE;
    f.send.send.tseg = f.remote;
    CHECK(!f.post());
    CHECK(state.calls[2].tx.send.tseg->seg.ubva.va == 8192);
    state.finish(2);
    CHECK(f.poll() == 1);
}

void testPool() {
    Fixture f(0, 2);
    auto message = f.send;
    f.send.opcode = URMA_OPC_WRITE;
    f.send.rw = {};
    f.send.rw.src = {f.buffer, 2};
    f.send.rw.dst = {&f.peer, 1};
    for (int i = 0; i < 4; ++i) {
        f.send.user_ctx = 10 + i;
        CHECK(!f.post());
    }
    CHECK(f.post() == EAGAIN);
    CHECK(state.calls[0].jetty != state.calls[1].jetty);
    CHECK(state.calls[0].jetty == state.calls[2].jetty);
    f.send = message;
    CHECK(f.post() == EAGAIN);
    for (int i = 3; i >= 0; --i) state.finish(i);
    CHECK(f.poll() == 4);
    for (int i = 0; i < 4; ++i) CHECK(f.out[i].user_ctx == uint64_t(10 + i));
    CHECK(!f.post() && state.calls.back().jetty == state.calls[0].jetty);
    state.finish(4);
    CHECK(f.poll() == 1);
}

void testFailoverRanking() {
    auto paths = rails();
    paths[1].topology_rank = 10;
    paths.push_back(paths.front());
    paths.back().id = 3;
    paths.back().context = std::make_shared<urma_context_t>();
    paths.back().context->eid_index = 3;
    Fixture f(0, 1, std::move(paths));
    CHECK(!f.d->reportFault(1));
    CHECK(f.post() == ENETDOWN && state.calls.empty());
    CHECK(f.d->proposedPath() == 3);
    CHECK(f.d->activate(2, 1) == ESTALE);
    f.send.opcode = URMA_OPC_WRITE;
    f.send.rw = {};
    f.send.rw.src = {f.buffer, 2};
    f.send.rw.dst = {&f.peer, 1};
    CHECK(!f.post() && f.d->activePath() == 3);
    CHECK(state.calls.front().rail == 3);
    state.finish(0, 48);
    CHECK(f.poll() == 1 && !f.out[0].status);
}

void testOneSided() {
    Fixture f;
    f.send.opcode = URMA_OPC_WRITE;
    f.send.rw = {};
    f.send.rw.src = {f.buffer, 2};
    f.send.rw.dst = {&f.peer, 1};
    state.reject = EIO;
    CHECK(!f.post() && f.d->activePath() == 2);
    CHECK(state.calls.size() == 2 &&
          state.calls[1].tx.rw.dst.sge->addr == 8196);
    CHECK(f.peer.addr == 4100 && f.peer.tseg == f.remote);
    state.finish(1, 48);
    CHECK(f.poll() == 1 && !f.out[0].status);
    f.send.opcode = URMA_OPC_WRITE_IMM;
    f.send.rw.notify_data = 321;
    CHECK(f.post() == ENOTCONN && f.bad == &f.send);
    CHECK(f.d->postJfrWr(&f.recv, &f.bad_rx) == ENOTCONN);
    CHECK(state.calls.size() == 2);
    CHECK(!f.d->activate(f.d->proposedPath(), 1));
    CHECK(!f.post() && state.calls[2].tx.rw.notify_data == 321);
    state.finish(2);
    CHECK(f.poll() == 1);
    f.send.opcode = URMA_OPC_READ;
    std::swap(f.send.rw.src, f.send.rw.dst);
    CHECK(!f.post() && state.calls[3].tx.rw.src.sge->addr == 8196);
    state.finish(3, 4);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_LOC_LEN_ERR);
}

void testPrefixAndCredits() {
    Fixture f;
    auto invalid = f.send;
    invalid.opcode = URMA_OPC_CAS;
    f.send.next = &invalid;
    f.send.flag.bs.complete_enable = 0;
    CHECK(f.post() == ENOTSUP && f.bad == &invalid);
    CHECK(!state.calls[0].tx.next && state.calls[0].tx.flag.bs.complete_enable);
    f.send.next = nullptr;
    for (int i = 0; i < 3; ++i) CHECK(!f.post());
    CHECK(f.d->postJettyRecvWr(&f.recv, &f.bad_rx) == EAGAIN &&
          f.bad_rx == &f.recv);
    for (int i = 0; i < 4; ++i) state.finish(i);
    CHECK(!f.poll());
    CHECK(!f.d->postJettyRecvWr(&f.recv, &f.bad_rx) && !state.calls[4].jfr);
    state.finish(4, 4);
    CHECK(f.poll() == 1);
    f.send.next = &f.send;
    CHECK(f.post() == ELOOP && f.bad == &f.send);
    f.send.next = nullptr;
    f.buffer[0].addr = 1023;
    CHECK(f.post() == EINVAL && state.calls.size() == 5);
}

void testFaultAndFence() {
    Fixture f;
    state.unknown = EIO;
    CHECK(!f.post() && !f.bad);
    CHECK(f.post() == ENETDOWN && f.bad == &f.send);
    CHECK(!f.poll() && state.flushes == 1);
    CHECK(f.d->releaseSegment(f.local) == EBUSY);
    CHECK(!f.d->proposedPath());
    CHECK(f.d->activate(2, 1) == EBUSY && state.calls.size() == 1);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(f.d->activate(1, 1) == ENETDOWN);
    const auto proposal = f.d->proposedPath();
    CHECK(proposal == 2);
    CHECK(!f.d->activate(proposal, 1) && f.d->activate(proposal, 1) == ESTALE);
    CHECK(!f.post());
    state.finish(1);
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_SUCCESS);
    CHECK(state.calls.size() == 2);
}

void testStaleProposal() {
    Fixture f;
    CHECK(!f.post());
    state.finish(0);
    CHECK(f.poll() == 1);
    CHECK(!f.d->reportFault(1));
    const auto old = f.d->proposedPath();
    CHECK(old == 2 && f.post() == ENETDOWN);
    CHECK(!f.poll());  // A successful probe recovers the idle original path.
    CHECK(f.d->proposedPath() == 1);
    CHECK(f.d->activate(old, 1) == ESTALE);
    CHECK(!f.d->activate(f.d->proposedPath(), 1));
    CHECK(!f.post() && state.calls.size() == 2 && state.calls.back().rail == 1);
    state.finish(1);
    CHECK(f.poll() == 1);
}

void testRebuild() {
    Fixture f;
    CHECK(!f.post());
    state.poll_error = -EIO;
    CHECK(!f.poll() && f.d->pathState(1) == PathState::kDraining);
    CHECK(f.d->rebuildPath(1) == EBUSY);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.d->pathState(1) == PathState::kRetired);
    CHECK(!f.d->unimportJetty(f.target));
    state.fail_create = 1;
    CHECK(f.d->rebuildPath(1) == EIO && f.d->jettyIds().empty());
    state.fail_create = 0;
    CHECK(!f.d->rebuildPath(1));
    CHECK(f.d->pathState(1) == PathState::kAwaitingPeer);
    CHECK(f.d->activate(1, 2) == ENOTCONN);
    std::vector<Peer> peers(2);
    for (auto& peer : peers) {
        peer.jetty.jetty_id.id = 201;
        peer.jetty.trans_mode = URMA_TM_RM;
        peer.jetty.type = URMA_JETTY;
    }
    f.send.tjetty = f.target = f.d->importJetty(peers);
    CHECK(!f.d->activate(1, 2) && !f.post());
    CHECK(state.calls.back().tx.tjetty->id.id == 201);
    state.finish(0);  // Stale token cannot complete the rebuilt generation.
    CHECK(!f.poll());
    state.finish(1);
    CHECK(f.poll() == 1 && !f.out[0].status);
}

void testDuplicate() {
    Fixture f;
    CHECK(!f.post());
    state.finish(0);
    state.finish(0);
    CHECK(!f.poll() && f.d->pathState(1) == PathState::kDraining);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].status == URMA_CR_WR_FLUSH_ERR);
    CHECK(!f.poll());
}

void testStop() {
    Fixture f;
    CHECK(!f.d->postJfrWr(&f.recv, &f.bad_rx));
    CHECK(!f.post());
    CHECK(f.d->close() == EBUSY && f.post() == ESHUTDOWN);
    CHECK(!f.poll() && state.flushes == 2);
    state.finish(1, 0, URMA_CR_WR_FLUSH_ERR);
    CHECK(f.poll() == 1 && !f.out[0].flag.bs.s_r && f.d->close() == EBUSY);
    f.fenced = true;
    CHECK(f.poll() == 1 && f.out[0].flag.bs.s_r &&
          f.out[0].status != URMA_CR_SUCCESS);
}

void testHealth() {
    Fixture f(1);
    f.healthy = false;
    CHECK(!f.poll() && f.post() == ENETDOWN);
    f.healthy = true;
    CHECK(!f.poll() && !f.post());
    std::this_thread::sleep_for(std::chrono::milliseconds(3));
    CHECK(!f.poll() && state.flushes == 1);
    CHECK(f.post() == ENETDOWN);
    state.finish(0);
    CHECK(f.poll() == 1 && !f.out[0].status);
}

void testRollback() {
    state.fail_create = 2;
    CHECK(!Device::create(rails()) && !state.live);
    state = {};
    auto paths = rails();
    paths[1].id = 1;
    CHECK(!Device::create(paths) && !state.live);
    Fixture f;
    int before = state.live;
    state.fail_registration = 2;
    urma_seg_cfg_t cfg{};
    cfg.len = 64;
    CHECK(!f.d->registerSegment({cfg, cfg}) && state.live == before);
    state.reject = EAGAIN;
    CHECK(f.post() == EAGAIN && f.bad == &f.send && state.calls.size() == 1);
}
}  // namespace

int main() {
    testRollback();
    testYltFifo();
    testCapsuleAndReceive();
    testFailoverRanking();
    testOneSided();
    testPool();
    testPrefixAndCredits();
    testFaultAndFence();
    testStop();
    testHealth();
    testDuplicate();
    testStaleProposal();
    testRebuild();
}
