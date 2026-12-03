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
    std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
    std::unique_lock<std::mutex> lock(mutex_);
    for (const auto& entry : registrations_) {
        if (entry->pool == pool.get() && entry->key == key) return Status::OK();
    }
    if (registrations_.empty()) {
        cv_.wait(lock, [this] { return !running_; });
        stopping_ = false;
        try {
            thread_ = std::thread([this] { loop(); });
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
    std::lock_guard<std::mutex> lifecycle(lifecycle_mutex_);
    std::unique_lock<std::mutex> lock(mutex_);
    std::vector<std::shared_ptr<Registration>> removed;
    for (auto it = registrations_.begin(); it != registrations_.end();) {
        if ((*it)->pool == pool) {
            (*it)->active = false;
            removed.push_back(*it);
            it = registrations_.erase(it);
        } else {
            ++it;
        }
    }
    const bool self = thread_.get_id() == std::this_thread::get_id();
    if (!self) {
        cv_.wait(lock, [&] {
            return std::none_of(removed.begin(), removed.end(),
                                [](const auto& entry) { return entry->executing; });
        });
    }
    if (!registrations_.empty() || !thread_.joinable()) return;
    stopping_ = true;
    cv_.notify_all();
    std::thread thread = std::move(thread_);
    lock.unlock();
    if (self) thread.detach();
    else thread.join();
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
    while (!stopping_) {
        std::shared_ptr<Registration> selected;
        uint64_t delay = 50'000'000;
        const auto now = nowNs();
        for (size_t i = 0, count = registrations_.size(); i < count; ++i) {
            auto entry = registrations_.front();
            registrations_.pop_front();
            registrations_.push_back(entry);
            if (!entry->active || entry->owner.expired()) continue;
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
        selected->dirty = false;
        selected->executing = true;
        // The raw access is protected by unregister's execution barrier, not
        // by a strong pin that could destroy the last pool on this thread.
        lock.unlock();
        const uint64_t next = selected->pool->refillOne(selected->key);
        lock.lock();
        selected->due_ns = next;
        selected->executing = false;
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
