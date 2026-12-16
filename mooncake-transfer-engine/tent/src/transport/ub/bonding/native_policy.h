// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <urma_api.h>
#include <urma_ubagg.h>

#include "tent/transport/ub/urma_adapter.h"

namespace mooncake::tent::ub {

inline bondp_bonding_mode_t nativeBondingMode(BondingMode mode) {
    switch (mode) {
        case BondingMode::kBalance:
            return BONDP_BONDING_MODE_BALANCE;
        case BondingMode::kStandalone:
            return BONDP_BONDING_MODE_STANDALONE;
        case BondingMode::kActiveBackup:
            return BONDP_BONDING_MODE_ACTIVE_BACKUP;
    }
    return BONDP_BONDING_MODE_STANDALONE;
}

inline bondp_bonding_level_t nativeBondingLevel(BondingLevel level) {
    return level == BondingLevel::kIodie ? BONDP_BONDING_LEVEL_IODIE
                                         : BONDP_BONDING_LEVEL_PORT;
}

inline const char* bondingModeName(BondingMode mode) {
    switch (mode) {
        case BondingMode::kBalance:
            return "BALANCE";
        case BondingMode::kStandalone:
            return "STANDALONE";
        case BondingMode::kActiveBackup:
            return "ACTIVE-BACKUP";
    }
    return "UNKNOWN";
}

inline const char* bondingLevelName(BondingLevel level) {
    switch (level) {
        case BondingLevel::kIodie:
            return "IODIE";
        case BondingLevel::kPort:
            return "PORT";
    }
    return "UNKNOWN";
}

}  // namespace mooncake::tent::ub
