// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "ub_reliability/device.h"
#include "ub_reliability/pooled_host_api.h"

#include <type_traits>

namespace rel = mooncake::ub_reliability;

static_assert(std::is_same_v<rel::Status, mooncake::tent::Status>);
static_assert(std::is_same_v<rel::Device, rel::ub::Device>);
static_assert(std::is_same_v<rel::provider::UrmaAdapter, rel::ub::UrmaAdapter>);
static_assert(!std::is_same_v<rel::Request, rel::ub::Request>);

int main() {
    rel::Device device(nullptr);
    return device.virtualDeviceName() == nullptr ? 0 : 1;
}
