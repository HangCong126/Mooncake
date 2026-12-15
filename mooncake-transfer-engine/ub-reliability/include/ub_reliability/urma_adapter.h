// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Legacy TENT-side compatibility header. The provider-neutral adapter
// contract (UrmaAdapter and its request/handle vocabulary) lives in
// ub_reliability/provider_adapter.h so the pooled lane headers do not pull in
// TENT-specific declarations. This header re-exports that contract into
// mooncake::tent::ub and adds TENT's bonding policy extension.

#ifndef TENT_TRANSPORT_UB_URMA_ADAPTER_H_
#define TENT_TRANSPORT_UB_URMA_ADAPTER_H_

#include <cstdint>
#include <memory>

#include "ub_reliability/provider_adapter.h"

namespace mooncake::tent::ub {

using namespace mooncake::ub_reliability::provider;
using mooncake::ub_reliability::PostAcceptance;

// TENT native adapter factory and retirement telemetry. Implemented by
// tent/src/transport/ub/urma_adapter.cpp; provider-neutral adapters do not
// need these.
std::shared_ptr<UrmaAdapter> createDefaultUrmaAdapter();

// Observability for the unified retirement state machine. A real Jetty only
// accepts RESET after beginError() moved it to ERROR and its flush fence was
// proven; the field driver rejects (and logs) READY -> RESET. Every request
// that would have issued such a transition is refused in userspace and counted
// here. A non-zero count identifies a caller that skipped ERROR/flush even
// though the adapter blocked the native operation; zero is not a substitute
// for checking provider errors or completion ownership.
uint64_t jettyResetStateViolations();
void resetJettyResetStateViolations();

// Bonding policy applied when a native bonding URMA device is opened. The
// transport sets it once from transports/ub/bonding_mode and bonding_level
// before any Context is created; the defaults preserve the pre-configuration
// STANDALONE/IODIE behavior.
enum class BondingMode : uint8_t {
    kBalance,
    kStandalone,
    kActiveBackup,
};

enum class BondingLevel : uint8_t {
    kIodie,
    kPort,
};

struct BondingOptions {
    BondingMode mode = BondingMode::kStandalone;
    BondingLevel level = BondingLevel::kIodie;
};

// TENT's native adapter extension: adapters that can open bonding URMA
// devices implement this hook. Provider-neutral adapters only implement
// UrmaAdapter and are unaffected.
class BondingUrmaAdapter : public UrmaAdapter {
   public:
    // Bonding policy for every later openContext on this adapter. Business and
    // probe contexts share one adapter, so a single application point keeps
    // them consistent.
    virtual void setBondingOptions(const BondingOptions&) = 0;
};

inline void configureBonding(const std::shared_ptr<UrmaAdapter>& adapter,
                             const BondingOptions& options) {
    if (!adapter) return;
    if (auto* bonding = dynamic_cast<BondingUrmaAdapter*>(adapter.get())) {
        bonding->setBondingOptions(options);
    }
}

}  // namespace mooncake::tent::ub

#endif  // TENT_TRANSPORT_UB_URMA_ADAPTER_H_
