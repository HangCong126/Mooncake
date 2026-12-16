// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "internal.h"
#include "ub_reliability/core/lane.h"
#include "ub_reliability/core/path_router.h"

#include <algorithm>
#include <new>
#include <type_traits>

namespace mooncake::ub_reliability {

int Device::Impl::mapSgl(Pending& p, urma_sg_t& sg,
                         std::vector<urma_sge_t>& copy, bool remote,
                         uint64_t& total) {
    total = 0;
    if (!sg.num_sge) {
        sg.sge = nullptr;
        return 0;
    }
    auto& rail = lanes[p.index].rail;
    const auto limit =
        p.receive ? rail.jfr.max_sge : rail.jetty.jfs_cfg.max_sge;
    if (!sg.sge || sg.num_sge > (limit ? limit : UINT8_MAX)) return EINVAL;
    copy.assign(sg.sge, sg.sge + sg.num_sge);
    for (auto& s : copy) {
        if (s.user_tseg) return ENOTSUP;
        auto it = segments.find(s.tseg);
        if (it == segments.end() || it->second->closing ||
            (it->second->destroy == urma_unimport_seg) != remote)
            return EINVAL;
        auto* physical = it->second->physical[p.index];
        const auto base = it->second->physical.front()->seg.ubva.va;
        const auto offset = s.addr - base;
        if (s.addr < base || offset > physical->seg.len ||
            s.len > physical->seg.len - offset ||
            offset > UINT64_MAX - physical->seg.ubva.va)
            return EINVAL;
        s.addr = physical->seg.ubva.va + offset;
        s.tseg = physical;
        p.segments.push_back(it->second);
        total += s.len;
    }
    sg.sge = copy.data();
    return total > UINT32_MAX ? EOVERFLOW : 0;
}

int Device::Impl::prepare(Pending& p, const urma_jfs_wr_t* tx,
                          const urma_jfr_wr_t* rx) {
    if (rx) {
        p.receive = p.notify = true;
        p.rx = *rx;
        p.rx.next = nullptr;
        p.cookie = rx->user_ctx;
        return mapSgl(p, p.rx.src, p.src, false, p.bytes);
    }
    if (tx->flag.bs.has_drv_ext || tx->flag.bs.db_bypass || tx->flag.bs.udf)
        return ENOTSUP;
    auto it = targets.find(tx->tjetty);
    if (it == targets.end() || it->second->closing) return EINVAL;
    p.target = it->second;
    p.tx = *tx;
    p.tx.next = nullptr;
    p.tx.tjetty = p.target->physical[p.index];
    p.cookie = tx->user_ctx;
    p.notify = tx->flag.bs.complete_enable;
    // Track even unsignalled WRs. Hide successful internal CQEs on delivery.
    p.tx.flag.bs.complete_enable = 1;
    switch (tx->opcode) {
        case URMA_OPC_READ:
        case URMA_OPC_WRITE:
        case URMA_OPC_WRITE_IMM: {
            bool read = tx->opcode == URMA_OPC_READ;
            if ((read ? tx->rw.src : tx->rw.dst).num_sge != 1) return EINVAL;
            uint64_t dst_bytes{};
            int rc = mapSgl(p, p.tx.rw.src, p.src, read, p.bytes);
            if (rc) return rc;
            rc = mapSgl(p, p.tx.rw.dst, p.dst, !read, dst_bytes);
            if (rc) return rc;
            return p.bytes && p.bytes == dst_bytes ? 0 : EINVAL;
        }
        case URMA_OPC_SEND_INVALIDATE: {
            auto seg = segments.find(tx->send.tseg);
            if (seg == segments.end() || seg->second->closing ||
                seg->second->destroy != urma_unimport_seg)
                return EINVAL;
            p.segments.push_back(seg->second);
            p.tx.send.tseg = seg->second->physical[p.index];
            [[fallthrough]];
        }
        case URMA_OPC_SEND:
        case URMA_OPC_SEND_IMM:
            return mapSgl(p, p.tx.send.src, p.src, false, p.bytes);
        default:
            return ENOTSUP;
    }
}

std::optional<Lease> Device::Impl::tryLease(const Candidate& path,
                                            const Request& request) {
    auto& lane = lanes[active];
    auto* p = static_cast<Pending*>(request.host_cookie);
    auto& rail = lane.rail;
    if (!lane.eligible || path.id != rail.id ||
        lane.sends + lane.receives >= rail.jfc.depth)
        return {};
    if (p->receive) {
        if (lane.receives >= rail.jfr.depth) return {};
        ++lane.receives;
    } else {
        const size_t count = p->pooled ? lane.slots.size() : 1;
        auto slot = core::reserveLane(count, lane.cursor, [&](size_t i) {
            return lane.slots[i].outstanding < rail.jetty.jfs_cfg.depth;
        });
        if (!slot) return {};
        p->slot = *slot;
        ++lane.slots[*slot].outstanding;
        ++lane.sends;
        lane.cursor = (*slot + 1) % count;
    }
    return Lease{p->shared_from_this(), p, path.generation, lane.epoch};
}

bool Device::Impl::claimPost(const Candidate& path, const Lease& lease) {
    const auto& lane = lanes[active];
    return core::checkClaim(stopping, lane.eligible && lane.rail.id == path.id,
                            lane.generation, lease.context_incarnation,
                            lane.epoch,
                            lease.lane_generation) == core::ClaimClosed::kNone;
}

void Device::Impl::releaseUnused(Lease lease) {
    auto* p = static_cast<Pending*>(lease.lane_context);
    auto& lane = lanes[p->index];
    if (!p->receive) --lane.slots[p->slot].outstanding;
    --(p->receive ? lane.receives : lane.sends);
}

bool Device::Impl::requestFence(AttemptToken, const Lease& lease) {
    auto* p = static_cast<Pending*>(lease.lane_context);
    fault(p->index);
    return true;
}

PostAcceptance Device::Impl::post(AttemptToken token, const Candidate&,
                                  const Request&, const Lease& lease) {
    auto* p = static_cast<Pending*>(lease.lane_context);
    auto& lane = lanes[p->index];
    // Publish both indexes before calling URMA. After acceptance the host
    // must never see an allocation failure for this WR and retry it.
    try {
        auto entry = p->shared_from_this();
        pending.emplace(token, entry);
        (p->receive ? receives : sends).push_back(entry);
    } catch (const std::bad_alloc&) {
        pending.erase(token);
        p->result = ENOMEM;
        return PostAcceptance::kNotAccepted;
    }
    p->token = token;
    p->posted = Clock::now();
    bool rejected;
    if (p->receive) {
        p->rx.user_ctx = token;
        urma_jfr_wr_t* bad = nullptr;
        p->result = p->via_jfr ? urma_post_jfr_wr(lane.jfr, &p->rx, &bad)
                               : urma_post_jetty_recv_wr(
                                     lane.slots.front().jetty, &p->rx, &bad);
        rejected = bad == &p->rx;
    } else {
        p->tx.user_ctx = token;
        urma_jfs_wr_t* bad = nullptr;
        p->result =
            urma_post_jetty_send_wr(lane.slots[p->slot].jetty, &p->tx, &bad);
        rejected = bad == &p->tx;
    }
    if (!p->result) return PostAcceptance::kAccepted;
    return rejected ? PostAcceptance::kNotAccepted : PostAcceptance::kUnknown;
}

// The native adapter reports queue facts. Only a peer handshake may make
// a rebuilt queue generation eligible. An idle one-sided retry rotates ties.
std::optional<size_t> Device::Impl::selectPath(bool peer_handshake) const {
    const size_t start = lanes[active].eligible || lanes[active].awaiting_peer
                             ? active
                             : active + 1;
    return core::PathRouter::select(
               lanes.size(), start,
               [&](size_t begin, size_t count, core::PathFacts* out) {
                   for (size_t i = 0; i < count; ++i) {
                       const auto& lane = lanes[begin + i];
                       auto& facts = out[i];
                       facts.reachable = !lane.draining;
                       facts.healthy = lane.eligible ||
                                       (peer_handshake && lane.awaiting_peer &&
                                        !targets.empty());
                       auto& score = facts.score;
                       score.quota_available =
                           lane.sends + lane.receives < lane.rail.jfc.depth;
                       score.topology_rank = lane.rail.topology_rank;
                       score.normalized_inflight =
                           static_cast<double>(lane.sends + lane.receives) /
                           lane.rail.jfc.depth;
                       score.path_inflight_wrs = lane.sends;
                   }
               },
               [](size_t) { return true; })  // Serialized by the device lock.
        .index;
}

int Device::Impl::submit(const urma_jfs_wr_t* tx, const urma_jfr_wr_t* rx,
                         bool via_jfr) {
    if (stopping) return ESHUTDOWN;
    bool message =
        rx || (tx->opcode != URMA_OPC_READ && tx->opcode != URMA_OPC_WRITE);
    // A one-sided failover does not move the peer's receive queue.
    if (message && needs_peer_confirmation) return ENOTCONN;
    // Pure one-sided traffic can switch rails only at an idle boundary.
    // Once messaging starts, both peers must agree to move the receive queue.
    for (size_t i = 0; i < lanes.size(); ++i) {
        if (!lanes[active].eligible) {
            if (ordered || message || !pending.empty()) return ENETDOWN;
            auto replacement = selectPath(false);
            if (!replacement) return ENETDOWN;
            active = *replacement;
            needs_peer_confirmation = true;
        }
        auto& lane = lanes[active];
        auto p = std::make_shared<Pending>();
        p->index = active;
        p->via_jfr = via_jfr;
        int rc = prepare(*p, tx, rx);
        if (rc) return rc;
        bool needs_order = message || tx->flag.bs.fence ||
                           tx->flag.bs.comp_order || tx->flag.bs.place_order;
        if (!ordered && needs_order && lane.slots.size() > 1 && lane.sends)
            return EAGAIN;
        p->pooled = !ordered && !needs_order;
        auto& queue = rx ? receives : sends;
        // Bound completion storage as well as native in-flight credits.
        size_t capacity = rx ? lane.rail.jfr.depth
                             : lane.rail.jetty.jfs_cfg.depth *
                                   (p->pooled ? lane.slots.size() : 1);
        if (queue.size() >= capacity) return EAGAIN;
        auto op =
            rx                            ? Operation::kReceive
            : tx->opcode == URMA_OPC_READ ? Operation::kRead
            : tx->opcode == URMA_OPC_WRITE || tx->opcode == URMA_OPC_WRITE_IMM
                ? Operation::kWrite
                : Operation::kSend;
        Request req{++sequence, p->bytes,
                    op,         p.get(),
                    nullptr,    LengthPolicy::kSuccessImpliesFullLength};
        auto result =
            engine.submit({lane.rail.id, lane.generation}, req, *this, *this);
        if (result.code != SubmitCode::kSubmitted) return EAGAIN;
        if (auto rejected = engine.progress(result.token, true)) {
            if (pending.erase(result.token)) queue.pop_back();
            releaseUnused(std::move(rejected->lease));
            // A retry is legal only for proven zero acceptance. Queue pressure
            // and caller errors must not poison an otherwise healthy path.
            if (p->result != EIO && p->result != ENETDOWN &&
                p->result != ENODEV && p->result != URMA_FAIL)
                return p->result;
            fault(active);
            if (message || ordered || !pending.empty()) return p->result;
            continue;
        }
        ordered |= needs_order;
        return 0;
    }
    return ENETDOWN;
}

template <class Wr>
int Device::Impl::chain(Wr* wr, Wr** bad, bool via_jfr) {
    if (!bad) return EINVAL;
    *bad = wr;
    if (!wr) return EINVAL;
    std::lock_guard guard(lock);
    for (auto *fast = wr, *slow = wr; fast && fast->next;) {
        fast = fast->next->next;
        slow = slow->next;
        if (fast == slow) return ELOOP;
    }
    while (wr) {
        int rc;
        try {
            if constexpr (std::is_same_v<Wr, urma_jfs_wr_t>)
                rc = submit(wr, nullptr, false);
            else
                rc = submit(nullptr, wr, via_jfr);
        } catch (const std::bad_alloc&) {
            return ENOMEM;
        }
        if (rc) return rc;
        wr = wr->next;
        *bad = wr;
    }
    return 0;
}

int Device::postJettySendWr(urma_jfs_wr_t* wr, urma_jfs_wr_t** bad) {
    return impl_->chain(wr, bad, false);
}

int Device::postJettyRecvWr(urma_jfr_wr_t* wr, urma_jfr_wr_t** bad) {
    return impl_->chain(wr, bad, false);
}

int Device::postJfrWr(urma_jfr_wr_t* wr, urma_jfr_wr_t** bad) {
    return impl_->chain(wr, bad, true);
}

void Device::Impl::fault(size_t index) {
    auto& lane = lanes[index];
    if (lane.awaiting_peer) {
        lane.awaiting_peer = false;
        lane.draining = true;
    }
    if (lane.eligible) {
        lane.eligible = false;
        lane.epoch = engine.observePath({lane.rail.id, lane.generation},
                                        PathHealth::kFaulted);
    }
    if (lane.sends || lane.receives) lane.draining = true;
}

void Device::Impl::complete(size_t index, const urma_cr_t& cr) {
    if (cr.status == URMA_CR_WR_SUSPEND_DONE ||
        cr.status == URMA_CR_WR_FLUSH_ERR_DONE)
        return;
    auto it = pending.find(cr.user_ctx);
    if (it == pending.end()) return;  // Late CQE, never match by host cookie.
    auto& p = *it->second;
    if (p.index != index || p.receive != bool(cr.flag.bs.s_r)) {
        fault(index);
        return;
    }
    p.cr = cr;
    bool length_ok = p.receive
                         ? cr.completion_len <= p.bytes
                         : !cr.completion_len || cr.completion_len == p.bytes;
    if (!length_ok && cr.status == URMA_CR_SUCCESS)
        p.cr.status = URMA_CR_LOC_LEN_ERR;
    bool success = p.cr.status == URMA_CR_SUCCESS;
    engine.onCompletion(p.token, success, std::nullopt);
    if (!success || engine.needsFence(p.token)) fault(index);
}

void Device::Impl::settle(AttemptToken token) {
    auto it = pending.find(token);
    if (it == pending.end()) return;
    auto& p = *it->second;
    auto& lane = lanes[p.index];
    auto settlement = engine.progress(token, lane.eligible);
    if (!settlement) return;
    if (settlement->execution == Execution::kUnknown) {
        p.cr = {};
        p.cr.status = URMA_CR_WR_FLUSH_ERR;
        p.cr.flag.bs.s_r = p.receive;
        p.cr.flag.bs.jetty = !p.via_jfr;
    }
    p.cr.local_id = options.logical_id;
    p.cr.user_ctx = p.cookie;
    p.cr.user_data =
        p.via_jfr ? lane.rail.jfr.user_ctx : lane.rail.jetty.user_ctx;
    if (p.receive) {
        for (auto& [key, target] : targets) {
            if (target->closing) continue;
            const auto& id = target->physical[p.index]->id;
            if (id.id == p.cr.remote_id.id &&
                id.uasid == p.cr.remote_id.uasid &&
                std::equal(std::begin(id.eid.raw), std::end(id.eid.raw),
                           p.cr.remote_id.eid.raw)) {
                p.cr.remote_id = key->id;
                break;
            }
        }
    }
    p.done = true;
    releaseUnused(std::move(settlement->lease));
    pending.erase(it);
}

void Device::Impl::progress() {
    auto now = Clock::now();
    if (!stopping && options.probe && now >= next_probe) {
        next_probe = now + options.probe_interval;
        for (size_t i = 0; i < lanes.size(); ++i) {
            auto& lane = lanes[i];
            if (lane.draining || lane.awaiting_peer) continue;
            if (!options.probe(lane.rail.id)) {
                fault(i);
            } else if (!lane.eligible) {
                // Only idle soft faults recover in place. Never revive a
                // Jetty that entered provider error or had ambiguous DMA.
                lane.epoch = engine.observePath({lane.rail.id, lane.generation},
                                                PathHealth::kEligible);
                lane.eligible = lane.epoch != 0;
            }
        }
    }
    for (size_t i = 0; i < lanes.size(); ++i) {
        auto& lane = lanes[i];
        if (!lane.sends && !lane.receives) continue;
        urma_cr_t records[32]{};
        int n = urma_poll_jfc(lane.jfc, 32, records);
        if (n < 0) fault(i);
        // Observe the entire batch before settling to catch contradictory
        // completions. The common poll path never walks all active WRs.
        for (int j = 0; j < n; ++j) complete(i, records[j]);
        for (int j = 0; j < n; ++j) settle(records[j].user_ctx);
    }
    if (options.send_timeout.count() > 0) {
        for (const auto& p : sends) {
            if (p->done) continue;
            if (now - p->posted >= options.send_timeout) fault(p->index);
            break;
        }
    }
    for (auto& lane : lanes) {
        if (!lane.draining || (!lane.sends && !lane.receives)) continue;
        lane.flush();
        if (!options.drained) continue;
        bool fenced = true;
        for (auto& slot : lane.slots) {
            if (!options.drained(lane.rail.id, slot.jetty, lane.jfr, lane.jfc))
                fenced = false;
        }
        if (!fenced) continue;
        const auto tokens = engine.openAttempts();
        for (auto token : tokens) {
            auto it = pending.find(token);
            if (it == pending.end() || &lanes[it->second->index] != &lane)
                continue;
            engine.onFence(token);
            settle(token);
        }
    }
}

int Device::pollJfc(int count, urma_cr_t* records) {
    if (count <= 0 || !records) return -EINVAL;
    auto& d = *impl_;
    std::lock_guard guard(d.lock);
    if (d.closed) return -ESHUTDOWN;
    d.progress();
    int out = 0;
    // Preserve FIFO within each direction, even for reused user_ctx values.
    // A posted receive must never block progress of a completed send.
    while (out < count) {
        auto* first = d.prefer_recv ? &d.receives : &d.sends;
        auto* second = d.prefer_recv ? &d.sends : &d.receives;
        auto& queue =
            !first->empty() && first->front()->done ? *first : *second;
        if (queue.empty() || !queue.front()->done) break;
        auto& p = *queue.front();
        if (p.notify || p.cr.status != URMA_CR_SUCCESS) records[out++] = p.cr;
        d.prefer_recv = !p.receive;
        queue.pop_front();
    }
    return out;
}

PathId Device::activePath() const {
    std::lock_guard guard(impl_->lock);
    return impl_->stopping ? 0 : impl_->lanes[impl_->active].rail.id;
}

PathState Device::pathState(PathId id) const {
    std::lock_guard guard(impl_->lock);
    for (const auto& lane : impl_->lanes) {
        if (lane.rail.id != id) continue;
        if (lane.awaiting_peer) return PathState::kAwaitingPeer;
        if (lane.draining)
            return lane.sends || lane.receives ? PathState::kDraining
                                               : PathState::kRetired;
        return lane.eligible ? PathState::kReady : PathState::kFaulted;
    }
    return PathState::kMissing;
}

int Device::rebuildPath(PathId id) {
    auto& d = *impl_;
    std::lock_guard guard(d.lock);
    if (d.stopping) return ESHUTDOWN;
    if (!d.targets.empty() || !d.sends.empty() || !d.receives.empty())
        return EBUSY;
    for (auto& lane : d.lanes) {
        if (lane.rail.id != id) continue;
        if (!lane.draining) return EINVAL;
        if (lane.release()) return EBUSY;
        lane.rail.jetty.shared = {};
        if (!lane.create(d.options.send_jettys_per_rail)) {
            lane.release();
            return EIO;
        }
        ++lane.generation;
        lane.rx_error = lane.draining = false;
        lane.awaiting_peer = true;
        return 0;
    }
    return ENOENT;
}

int Device::reportFault(PathId id) {
    std::lock_guard guard(impl_->lock);
    if (impl_->stopping) return ESHUTDOWN;
    for (size_t i = 0; i < impl_->lanes.size(); ++i) {
        if (impl_->lanes[i].rail.id != id) continue;
        impl_->fault(i);
        return 0;
    }
    return ENOENT;
}

PathId Device::proposedPath() const {
    auto& d = *impl_;
    std::lock_guard guard(d.lock);
    if (d.stopping || !d.sends.empty() || !d.receives.empty()) return 0;
    const auto path = d.selectPath(true);
    return path ? d.lanes[*path].rail.id : 0;
}

int Device::activate(PathId id, uint64_t peer_epoch) {
    auto& d = *impl_;
    std::lock_guard guard(d.lock);
    if (d.stopping) return ESHUTDOWN;
    if (peer_epoch <= d.peer_epoch) return ESTALE;
    if (!d.sends.empty() || !d.receives.empty()) return EBUSY;
    for (size_t i = 0; i < d.lanes.size(); ++i) {
        if (d.lanes[i].rail.id != id) continue;
        auto& lane = d.lanes[i];
        if (lane.awaiting_peer && d.targets.empty()) return ENOTCONN;
        if (!lane.eligible && !lane.awaiting_peer) return ENETDOWN;
        // The peer echoes the proposal. Revalidate against current evidence
        // under the lock so a stale acknowledgment cannot redirect traffic.
        if (d.selectPath(true) != i) return ESTALE;
        if (lane.awaiting_peer) {
            lane.epoch = d.engine.observePath({id, lane.generation},
                                              PathHealth::kEligible);
            if (!lane.epoch) return EIO;
            lane.awaiting_peer = false;
            lane.eligible = true;
        }
        d.active = i;
        d.needs_peer_confirmation = false;
        d.ordered = true;
        d.peer_epoch = peer_epoch;
        return 0;
    }
    return ENOENT;
}

void Device::Impl::stop() {
    if (stopping) return;
    stopping = true;
    engine.beginStop();
    for (size_t i = 0; i < lanes.size(); ++i) fault(i);
}

void Device::beginStop() {
    std::lock_guard guard(impl_->lock);
    impl_->stop();
}

int Device::close() {
    std::lock_guard guard(impl_->lock);
    impl_->stop();
    if (!impl_->sends.empty() || !impl_->receives.empty()) return EBUSY;
    return impl_->release();
}

Device::~Device() {
    // Destroying active native resources can leave a DMA writer targeting
    // freed host memory. Require an explicit drain before destruction.
    if (close() != 0) std::terminate();
}

}  // namespace mooncake::ub_reliability
