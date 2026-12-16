// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Shared post-acceptance tristate (interface 5). The provider adapter and the
// host-neutral pooled reliability core agree on this enum identity without
// either side depending on the other's headers.

#ifndef TENT_TRANSPORT_UB_POST_ACCEPTANCE_H_
#define TENT_TRANSPORT_UB_POST_ACCEPTANCE_H_

#include <cstdint>

namespace mooncake::tent::ub::pooled {

enum class PostAcceptance : uint8_t {
    kNotAccepted = 0,
    kAccepted = 1,
    kUnknown = 2,
};

}  // namespace mooncake::tent::ub::pooled

#endif  // TENT_TRANSPORT_UB_POST_ACCEPTANCE_H_
