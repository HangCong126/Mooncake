// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ub/jetty_refill_coordinator.h"

#include <algorithm>
#include <chrono>
#include <string>
#include <system_error>

#include "tent/transport/ub/send_jetty_pool.h"

namespace mooncake::tent::ub {
namespace {
uint64_t nowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch()).count();
}
}  // namespace

JettyRefillCoordinator& JettyRefillCoordinator::instance() {
    // Pools can be destroyed during static teardown. Their unregister barrier
    // must remain available, including after the last engine has stopped.
    static auto* coordinator = new JettyRefillCoordinator();
    return *coordinator;
}

Status JettyRefillCoordinator::registerPool(
    const std::shared_ptr<SendJettyPool>& pool, const PoolKey& key) {
    if (!pool || !key.valid()) return Status::InvalidArgument("invalid refill registration");
    std::unique_lock<std::mutex> lock(mutex_);
    if (pool->stopping()) return Status::TooManyRequests("refill pool stopped");
    for (const auto& entry : registrations_) {
        if (entry->pool == pool.get() && entry->key == key) return Status::OK();
    }
    if (!running_) {
        try {
            // The coordinator has process lifetime. Its one service thread
            // exits under mutex_ when no registrations remain; no unregister
            // ever joins it while another pool/provider may be blocked.
            std::thread thread([this] { loop(); });
            thread.detach();
            running_ = true;
        } catch (const std::system_error& error) {
            return Status::InternalError("cannot start shared Jetty refill: " + std::string(error.what()));
        }
    }
    registrations_.push_back(std::make_shared<Registration>(
        Registration{pool, pool.get(), key}));
    lock.unlock();
    cv_.notify_all();
    return Status::OK();
}

void JettyRefillCoordinator::unregisterPool(SendJettyPool* pool) {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = registrations_.begin(); it != registrations_.end();) {
        if ((*it)->pool == pool) {
            (*it)->active = false;
            if ((*it)->executing) closing_.push_back(*it);
            it = registrations_.erase(it);
        } else {
            ++it;
        }
    }
    cv_.notify_all();
}

void JettyRefillCoordinator::waitForPool(SendJettyPool* pool) {
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait(lock, [&] {
        return std::none_of(closing_.begin(), closing_.end(),
                            [pool](const auto& entry) {
                                return entry->pool == pool && entry->executing;
                            });
    });
}

void JettyRefillCoordinator::notifyPool(SendJettyPool* pool) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto& entry : registrations_) {
            if (entry->pool == pool) entry->dirty = true;
        }
    }
    cv_.notify_all();
}

void JettyRefillCoordinator::loop() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (!registrations_.empty()) {
        std::shared_ptr<Registration> selected;
        uint64_t delay = 50'000'000;
        const auto now = nowNs();
        for (size_t i = 0, count = registrations_.size(); i < count; ++i) {
            auto entry = registrations_.front();
            registrations_.pop_front();
            registrations_.push_back(entry);
            if (!entry->active) continue;
            if (entry->dirty || entry->due_ns <= now) {
                selected = entry;
                break;
            }
            delay = std::min(delay, entry->due_ns - now);
        }
        if (!selected) {
            cv_.wait_for(lock, std::chrono::nanoseconds(delay));
            continue;
        }
        auto owner = selected->owner.lock();
        if (!owner) {
            registrations_.erase(std::find(registrations_.begin(),
                                           registrations_.end(), selected));
            continue;
        }
        selected->dirty = false;
        selected->executing = true;
        // Keep all callback dependencies alive even when unregister returns
        // before a stuck provider call. Release the pin outside mutex_.
        lock.unlock();
        const uint64_t next = owner->refillOne(selected->key);
        lock.lock();
        selected->due_ns = next;
        selected->executing = false;
        auto closing = std::find(closing_.begin(), closing_.end(), selected);
        if (closing != closing_.end()) closing_.erase(closing);
        // A pool may be registered while this callback is outside the lock.
        // Move the serviced registration behind those arrivals as well, so
        // it cannot take a second turn before a newly registered key gets one.
        auto serviced = std::find(registrations_.begin(), registrations_.end(),
                                  selected);
        if (serviced != registrations_.end()) {
            registrations_.erase(serviced);
            registrations_.push_back(selected);
        }
        cv_.notify_all();
        lock.unlock();
        owner.reset();
        lock.lock();
    }
    running_ = false;
    cv_.notify_all();
}

size_t JettyRefillCoordinator::threadCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return running_ ? 1 : 0;
}
size_t JettyRefillCoordinator::registrationCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return registrations_.size();
}
}  // namespace mooncake::tent::ub
