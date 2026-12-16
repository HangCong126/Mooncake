// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tent/transport/ub/device.h"
#include "ub_reliability/provider_adapter.h"
#include "ub_reliability/reliable_device.h"

namespace mooncake::ub_reliability {
namespace ub = tent::ub;
using tent::UbBootstrapDesc;
using tent::ub::Device;
using tent::ub::DeviceHost;
}  // namespace mooncake::ub_reliability
