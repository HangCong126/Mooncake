// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Host-neutral configuration view consumed by UbParams and Device install.
// TENT's Config derives from it; YLT and SPDK implement the same small
// key/value contract over their own configuration store.

#ifndef MOONCAKE_UB_RELIABILITY_CONFIG_VIEW_H_
#define MOONCAKE_UB_RELIABILITY_CONFIG_VIEW_H_

#include <string>
#include <vector>

#include "ub_reliability/status.h"
#include "ub_reliability/thirdparty/nlohmann/json.h"

namespace mooncake {
namespace tent {
namespace ub {

using json = nlohmann::json;

class UbConfigView {
   public:
    virtual ~UbConfigView() = default;

    virtual bool contains(const std::string& key) const = 0;
    // Returns the value at `key` (nested path or flat key), or a null JSON
    // value when absent.
    virtual json getJson(const std::string& key) const = 0;
    virtual void setJson(const std::string& key, const json& value) = 0;
    // Canonical slash-delimited paths for every configured value. Arrays and
    // empty objects are treated as values rather than traversed. Used to
    // distinguish an explicit null from an absent key.
    virtual std::vector<std::string> paths() const = 0;
    virtual Status saveFile(const std::string& file_path) const = 0;

    template <typename T>
    T get(const std::string& key, const T& default_value) const {
        const json value = getJson(key);
        if (value.is_null()) return default_value;
        try {
            return value.get<T>();
        } catch (...) {
            return default_value;
        }
    }

    std::string get(const std::string& key, const char* def) const {
        return get<std::string>(key, std::string(def));
    }
};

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

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // MOONCAKE_UB_RELIABILITY_CONFIG_VIEW_H_
