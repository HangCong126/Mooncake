// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Host-neutral configuration view consumed by UbParams and Device install.
// TENT's Config derives from it; YLT and SPDK implement the same small
// key/value contract over their own configuration store.

#ifndef TENT_TRANSPORT_UB_CONFIG_VIEW_H_
#define TENT_TRANSPORT_UB_CONFIG_VIEW_H_

#include "tent/common/config_view.h"

namespace mooncake::tent::ub {

using UbConfigView = ConfigView;
using tent::json;

// Empty default configuration used when install() is called without a config.
class UbEmptyConfigView final : public UbConfigView {
   public:
    bool contains(const std::string&) const override { return false; }
    nlohmann::json getJson(const std::string&) const override {
        return nlohmann::json();
    }
    void setJson(const std::string&, const nlohmann::json&) override {}
    std::vector<std::string> paths() const override { return {}; }
    Status saveFile(const std::string&) const override { return Status::OK(); }
};

}  // namespace mooncake::tent::ub

#endif  // TENT_TRANSPORT_UB_CONFIG_VIEW_H_
