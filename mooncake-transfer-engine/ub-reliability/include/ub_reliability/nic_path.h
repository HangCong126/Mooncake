// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// NIC path string helpers owned by the reliability module. These are the same
// "server@nic" conventions TENT uses, but the module no longer includes TENT's
// string_builder.h (which also pulls numa/sys headers irrelevant here).

#ifndef MOONCAKE_UB_RELIABILITY_NIC_PATH_H_
#define MOONCAKE_UB_RELIABILITY_NIC_PATH_H_

#include <string>
#include <string_view>

namespace mooncake {
namespace tent {
namespace ub {

inline const std::string kNicPathDelim = "@";

inline std::string getServerNameFromNicPath(std::string_view nic_path) {
    size_t pos = nic_path.find(kNicPathDelim);
    if (pos == std::string_view::npos) return "";
    return std::string(nic_path.substr(0, pos));
}

inline std::string getNicNameFromNicPath(std::string_view nic_path) {
    size_t pos = nic_path.find(kNicPathDelim);
    if (pos == std::string_view::npos) return "";
    return std::string(nic_path.substr(pos + 1));
}

inline std::string MakeNicPath(std::string_view server_name,
                               std::string_view nic_name) {
    return std::string(server_name) + kNicPathDelim + std::string(nic_name);
}

}  // namespace ub
}  // namespace tent
}  // namespace mooncake

#endif  // MOONCAKE_UB_RELIABILITY_NIC_PATH_H_
