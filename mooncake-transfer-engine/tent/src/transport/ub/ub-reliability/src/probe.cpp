// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "internal.h"

#include <algorithm>
#include <cstring>

namespace mooncake::ub_reliability {
namespace {
using Time = Clock::time_point;
static_assert(URMA_CR_LOC_ACCESS_ERR == 4 && URMA_CR_ACK_TIMEOUT_ERR == 9);

bool samePeer(const Peer& a, const Peer& b) {
    const auto& x = a.jetty.jetty_id;
    const auto& y = b.jetty.jetty_id;
    return a.token.token == b.token.token && x.id == y.id &&
           x.uasid == y.uasid &&
           std::memcmp(x.eid.raw, y.eid.raw, sizeof(x.eid.raw)) == 0 &&
           a.probe_segment.ubva.va == b.probe_segment.ubva.va &&
           a.probe_segment.token_id == b.probe_segment.token_id;
}

}  // namespace

// Only a *probe* completion may change edge eligibility. The native status
// must not first be collapsed into TENT's broader error categories.
void Edge::observe(urma_cr_status_t status, Time now, const Options& options) {
    verify = false;
    auto delay = options.probe_interval;
    if (status == URMA_CR_SUCCESS) {
        isolated = false;
        failures = 0;
    } else if (status == URMA_CR_LOC_ACCESS_ERR ||
               status == URMA_CR_ACK_TIMEOUT_ERR) {
        isolated = true;
        ++failures;
        // Local access errors use a steady cadence to detect link-up.
        // Repeated ACK timeouts back off, capped without overflowing.
        if (status == URMA_CR_ACK_TIMEOUT_ERR && delay.count()) {
            const auto cap = options.probe_backoff_max;
            for (uint64_t i = 1; i < failures && delay < cap; ++i)
                delay += std::min(delay, cap - delay);
        }
    }
    next = now + delay;
}

std::shared_ptr<Edge> Lane::edgeFor(const Peer& peer) {
    for (auto& e : edges)
        if (samePeer(e->peer, peer)) {
            e->forget_after = {};
            return e;
        }
    auto e = std::make_shared<Edge>();
    e->peer = peer;
    edges.push_back(e);
    return e;
}

void Lane::refill(Time now, std::chrono::milliseconds interval) {
    for (size_t i = 1; i < slots.size(); ++i) {
        auto& s = slots[i];
        if (!s.retired || s.outstanding || now < s.refill_at) continue;
        // A terminal CQE or verified fence has released the only owner.
        // Never advertise this slot as idle until both native calls succeed.
        if (!s.destroyRetired()) continue;
        s.refill_at = now + interval;
        auto cfg = rail.jetty;
        cfg.id = 0;
        if (auto* replacement = urma_create_jetty(rail.context.get(), &cfg)) {
            s = SendSlot{replacement};
            ++idle;
            --retired;
        }
        break;  // Bound native work per rail and poll turn.
    }
}

void Device::Impl::failAttempt(Pending& p, bool verify) {
    if (p.failed) return;
    p.failed = true;
    auto& lane = lanes[p.index];
    if (!p.routed) {
        // The ordered Jetty is visible to the peer and cannot be replaced
        // without a handshake. Retain the ordered connection drain protocol.
        fault(p.index);
        return;
    }
    ++failed_pending;
    if (p.slot) {
        ++lane.retired;
        lane.slots[p.slot].retired = true;
        lane.slots[p.slot].beginFlush();
    }
    if (stopping || !verify || (!options.probe && !lane.probe)) return;
    auto& e = *p.target->edges[p.index];
    if (e.verify || e.isolated) return;
    lane.service_edges = true;
    e.verify = true;
    e.next = {};
}

void Device::Impl::servicePaths(Time now) {
    for (auto& lane : lanes) {
        if (lane.probe) lane.probe->poll(now, options, stopping);
        if (stopping || lane.draining || lane.awaiting_peer) continue;
        if (!lane.eligible) continue;
        if (lane.retired) lane.refill(now, options.refill_interval);
        if (!lane.service_edges) continue;
        lane.service_edges = false;
        for (auto it = lane.edges.begin(); it != lane.edges.end();) {
            auto& edge = **it;
            const bool check = edge.verify || edge.isolated;
            if (it->use_count() == 1) {
                // Cache a failed edge through a short endpoint rebind, but
                // never keep probing a peer after its last binding is gone.
                if (edge.forget_after == Time{})
                    edge.forget_after =
                        now + options.probe_interval + options.probe_timeout;
                if (!check || now >= edge.forget_after) {
                    it = lane.edges.erase(it);
                    continue;
                }
            } else if (check && now >= edge.next) {
                if (options.probe) {
                    edge.observe(options.probe(lane.rail.id), now, options);
                } else if (lane.probe && !lane.probe->in_flight) {
                    if (!lane.probe->start(*it, now, options))
                        edge.next = now + options.probe_interval;
                    // A failing peer cannot monopolize this port's probe JFC.
                    lane.service_edges = true;
                    std::rotate(it, it + 1, lane.edges.end());
                    break;
                }
            }
            lane.service_edges |= edge.verify || edge.isolated;
            ++it;
        }
    }
    if (!failed_pending) return;
    // A failed exclusive member may be drained independently. Other slots
    // on the same rail must keep their credits and completions.
    for (auto it = pending.begin(); it != pending.end();) {
        auto& p = *it->second;
        ++it;
        auto& l = lanes[p.index];
        if (!p.routed || !p.failed) continue;
        auto& slot = l.slots[p.slot];
        if (!slot.retired) continue;
        slot.beginFlush();
        if (!slot.drainSq()) {
            if (!options.drained ||
                !options.drained(l.rail.id, slot.jetty, l.jfr, l.jfc))
                continue;
            slot.fenced = slot.flushing;
        }
        engine.onFence(p.token);
        settle(p.token);
    }
}

PathState Device::pathState(PathId id, urma_target_jetty_t* target) const {
    std::lock_guard guard(impl_->lock);
    auto it = impl_->targets.find(target);
    if (it == impl_->targets.end() || it->second->closing)
        return PathState::kMissing;
    for (size_t i = 0; i < impl_->lanes.size(); ++i) {
        const auto& l = impl_->lanes[i];
        if (l.rail.id != id) continue;
        if (l.draining)
            return l.sends || l.receives ? PathState::kDraining
                                         : PathState::kRetired;
        if (l.awaiting_peer) return PathState::kAwaitingPeer;
        return l.eligible && !it->second->edges[i]->isolated
                   ? PathState::kReady
                   : PathState::kFaulted;
    }
    return PathState::kMissing;
}

std::vector<urma_seg_t> Device::probeSegments() const {
    std::lock_guard guard(impl_->lock);
    std::vector<urma_seg_t> areas;
    if (impl_->stopping) return areas;
    for (auto& lane : impl_->lanes) {
        if (!lane.probe || !lane.probe->local) return {};
        areas.push_back(lane.probe->local->seg);
    }
    return areas;
}

bool ProbeChannel::init(const Rail& rail) {
    port.rail = rail;
    port.rail.jetty.id = 0;
    port.rail.jetty.shared = {};
    port.rail.jfr.id = 0;
    port.rail.jfc.depth = std::min<uint32_t>(rail.jfc.depth, 8);
    port.rail.jfr.depth = 1;
    port.rail.jetty.jfs_cfg.depth = 1;
    urma_seg_cfg_t cfg{};
    cfg.va = reinterpret_cast<uint64_t>(memory);
    cfg.len = sizeof(memory);
    cfg.flag.bs.access = URMA_ACCESS_WRITE;
    cfg.flag.bs.token_policy = URMA_TOKEN_NONE;
    cfg.token_value = rail.jfr.token_value;
    local = urma_register_seg(rail.context.get(), &cfg);
    return local != nullptr;
}

bool ProbeChannel::start(const std::shared_ptr<Edge>& path, Time now,
                         const Options& options) {
    if (in_flight || releaseRemote()) return false;
    // A probe channel is built lazily after the first business failure.
    if (reset || port.slots.empty()) {
        if (reset && !port.slots.empty()) port.slots.front().retired = true;
        if (port.release()) return false;
        port.rail.jetty.shared = {};
        if (!port.create(0)) return false;
        reset = false;
    }
    auto peer = path->peer;
    auto* ctx = port.rail.context.get();
    target = urma_import_jetty(ctx, &peer.jetty, &peer.token);
    if (!target) return false;
    urma_import_seg_flag_t flags{};
    flags.bs.access = URMA_ACCESS_WRITE;
    flags.bs.mapping = URMA_SEG_NOMAP;
    remote = urma_import_seg(ctx, &peer.probe_segment, &peer.token, 0, flags);
    if (!remote) return false;
    // Write only to the peer's dedicated probe area. Keep all descriptors
    // pinned until this probe completes or native drain is proved.
    src = {local->seg.ubva.va + 1, 1, local, nullptr};
    dst = {peer.probe_segment.ubva.va, 1, remote, nullptr};
    wr = {};
    wr.opcode = URMA_OPC_WRITE;
    wr.rw.src = {&src, 1};
    wr.rw.dst = {&dst, 1};
    wr.flag.bs.complete_enable = 1;
    wr.tjetty = target;
    wr.user_ctx = ++token;
    urma_jfs_wr_t* bad{};
    int rc = urma_post_jetty_send_wr(port.slots.front().jetty, &wr, &bad);
    if (rc && bad == &wr) {
        reset = true;
        return false;
    }
    edge = path;
    ambiguous = rc != 0;
    in_flight = true;
    deadline = now + options.probe_timeout;
    return true;
}

void ProbeChannel::poll(Time now, const Options& options, bool stopping) {
    if (!in_flight) return;
    auto& slot = port.slots.front();
    urma_cr_t records[8]{};
    int count = urma_poll_jfc(port.jfc, 8, records);
    const urma_cr_t* done = nullptr;
    for (int i = 0; i < count; ++i) {
        auto& cr = records[i];
        port.marker(cr);
        if (cr.status == URMA_CR_WR_SUSPEND_DONE ||
            cr.status == URMA_CR_WR_FLUSH_ERR_DONE || cr.flag.bs.s_r ||
            cr.user_ctx != token)
            continue;
        if (done) ambiguous = true;
        done = &cr;
    }
    if (done && !ambiguous) {
        // Some providers omit WRITE lengths. A nonzero length must
        // match the one-byte probe before it can prove recovery.
        const bool valid =
            done->status != URMA_CR_SUCCESS || done->completion_len <= 1;
        if (!reset && !stopping && now < deadline && valid) {
            edge->observe(done->status, now, options);
            const auto interval = options.probe_retire_interval;
            reset = done->status == URMA_CR_ACK_TIMEOUT_ERR ||
                    (done->status == URMA_CR_LOC_ACCESS_ERR &&
                     (edge->failures == 1 ||
                      (interval && edge->failures % interval == 0)));
        } else {
            // Stale or malformed evidence can retire only the token.
            reset = true;
        }
    } else {
        if (!reset && !ambiguous && count >= 0 && !stopping && now < deadline)
            return;
        reset = true;
        slot.beginFlush();
        if (!slot.drainSq()) {
            if (!options.drained ||
                !options.drained(port.rail.id, slot.jetty, port.jfr, port.jfc))
                return;
            slot.fenced = slot.flushing;
        }
    }
    if (reset) {
        slot.beginFlush();
        if (edge->next <= now) edge->next = now + options.probe_interval;
    }
    in_flight = false;
    edge.reset();
    releaseRemote();
}

int ProbeChannel::releaseRemote() {
    if (in_flight) return EBUSY;
    if (remote && urma_unimport_seg(remote)) return EBUSY;
    remote = nullptr;
    if (target && urma_unimport_jetty(target)) return EBUSY;
    target = nullptr;
    return 0;
}

int ProbeChannel::release() {
    if (reset && !port.slots.empty()) port.slots.front().retired = true;
    if (releaseRemote() || port.release()) return EBUSY;
    if (local && urma_unregister_seg(local)) return EBUSY;
    local = nullptr;
    return 0;
}
}  // namespace mooncake::ub_reliability
