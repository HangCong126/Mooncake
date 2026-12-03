// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_TRANSPORT_UB_JETTY_REFILL_COORDINATOR_H_
#define TENT_TRANSPORT_UB_JETTY_REFILL_COORDINATOR_H_

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>

#include "tent/common/status.h"
#include "tent/transport/ub/pool_key.h"

namespace mooncake::tent::ub {
class SendJettyPool;

// One process-wide refill thread, rotating across (pool, key) registrations.
// Each visit reserves at most one creation slot. A slow provider creation can
// still delay every pool: provider cancellation/parallelism belongs to S3.
// Registrations do not own pools. unregisterPool is a barrier for callbacks,
// and must run before the pool destroys any of its dependencies.
class JettyRefillCoordinator {
   public:
    static JettyRefillCoordinator& instance();
    Status registerPool(const std::shared_ptr<SendJettyPool>& pool,
                        const PoolKey& key);
    void unregisterPool(SendJettyPool* pool);
    void notifyPool(SendJettyPool* pool);
    [[nodiscard]] size_t threadCount() const;
    [[nodiscard]] size_t registrationCount() const;

   private:
    struct Registration {
        std::weak_ptr<SendJettyPool> owner;
        SendJettyPool* pool;
        PoolKey key;
        bool active = true;
        bool executing = false;
        bool dirty = true;
        uint64_t due_ns = 0;
    };
    void loop();
    // Serializes starting and joining; never held by the service loop.
    std::mutex lifecycle_mutex_;
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<std::shared_ptr<Registration>> registrations_;
    std::thread thread_;
    bool stopping_ = false;
    bool running_ = false;
};
}  // namespace mooncake::tent::ub
#endif  // TENT_TRANSPORT_UB_JETTY_REFILL_COORDINATOR_H_
