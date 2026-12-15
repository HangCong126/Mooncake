// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Host-neutral segment directory contract. TENT adapts its SegmentLookup here;
// YLT and SPDK supply their own implementation. The cache-and-retry helper
// mirrors TENT's historical SegmentLookup::withCachedSegment semantics.

#ifndef MOONCAKE_UB_RELIABILITY_SEGMENT_LOOKUP_H_
#define MOONCAKE_UB_RELIABILITY_SEGMENT_LOOKUP_H_

#include <memory>
#include <string>
#include <type_traits>

#include "ub_reliability/status.h"
#include "ub_reliability/types.h"

namespace mooncake {
namespace tent {
namespace ub {

using UbSegmentRef = std::shared_ptr<const UbSegmentView>;

class UbSegmentLookup {
   public:
    virtual ~UbSegmentLookup() = default;

    virtual UbSegmentRef getLocal() = 0;
    virtual Status getRemote(UbSegmentRef& desc, const std::string& name) = 0;
    virtual Status getRemoteCached(UbSegmentRef& desc, SegmentID handle) = 0;
    virtual Status invalidateRemote(SegmentID handle) = 0;

    template <typename Func>
    Status withCachedSegment(SegmentID segment_id, Func operation) {
        UbSegmentRef pin;
        return withCachedSegment(segment_id, pin, operation);
    }

    // Same as above but hands the caller an owning reference to the snapshot
    // pin so pointers obtained from it remain valid after the call returns.
    template <typename Func>
    Status withCachedSegment(SegmentID segment_id, UbSegmentRef& pin,
                             Func operation) {
        static_assert(
            std::is_same_v<std::invoke_result_t<Func&, const UbSegmentView*>,
                           Status>,
            "operation must return Status");

        if (segment_id == LOCAL_SEGMENT_ID) {
            pin = getLocal();
            return operation(pin.get());
        }

        CHECK_STATUS(getRemoteCached(pin, segment_id));
        const UbSegmentView* desc = pin.get();

        Status res = operation(desc);
        if (!res.IsNeedsRefreshCache()) {
            return res;
        }

        invalidateRemote(segment_id);
        CHECK_STATUS(getRemoteCached(pin, segment_id));
        desc = pin.get();

        res = operation(desc);
        if (res.IsNeedsRefreshCache()) {
            res = Status::InvalidEntry(
                "Segment refetched from registry but still invalid: " +
                std::string{res.message()});
        }
        return res;
    }
};

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // MOONCAKE_UB_RELIABILITY_SEGMENT_LOOKUP_H_
