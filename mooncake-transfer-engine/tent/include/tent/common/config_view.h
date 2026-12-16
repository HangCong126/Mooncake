// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#ifndef TENT_COMMON_CONFIG_VIEW_H_
#define TENT_COMMON_CONFIG_VIEW_H_

#include <string>
#include <vector>

#include "tent/common/status.h"
#include "tent/thirdparty/nlohmann/json.h"

namespace mooncake {
namespace tent {

using json = nlohmann::json;

class ConfigView {
   public:
    virtual ~ConfigView() = default;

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

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_COMMON_CONFIG_VIEW_H_
