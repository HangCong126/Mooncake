// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "ub_reliability/device.h"

int main() {
    mooncake::ub_reliability::Device device(nullptr);
    return device.virtualDeviceName() == nullptr ? 0 : 1;
}
