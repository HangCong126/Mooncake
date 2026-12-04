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
// A callback pins its pool. Unregister closes admission without waiting;
// waitForPool is the per-pool completion barrier used by shutdown work.
class JettyRefillCoordinator {
   public:
    static JettyRefillCoordinator& instance();
    Status registerPool(const std::shared_ptr<SendJettyPool>& pool,
                        const PoolKey& key);
    void unregisterPool(SendJettyPool* pool);
    void waitForPool(SendJettyPool* pool);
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
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<std::shared_ptr<Registration>> registrations_;
    // Removed registrations stay here only until their callback has returned.
    std::deque<std::shared_ptr<Registration>> closing_;
    bool running_ = false;
};
}  // namespace mooncake::tent::ub
#endif  // TENT_TRANSPORT_UB_JETTY_REFILL_COORDINATOR_H_
