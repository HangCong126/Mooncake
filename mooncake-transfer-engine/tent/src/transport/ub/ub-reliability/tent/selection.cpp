// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "install.h"

#include <algorithm>
#include <cctype>
#include <limits>
#include <tuple>

#include "tent/transport/ub/device_selection.h"

namespace mooncake::tent::ub {
namespace {
using Json = nlohmann::json;
constexpr uint16_t kRm = 1;

Status invalid(const std::string& why) {
    return Status::InvalidArgument("transports/ub/" + why);
}

bool matches(const DeviceInfo& d, const std::string& name) {
    return d.native_device_name == name || d.topology_name == name;
}

bool canonical(const std::string& eid) {
    if (eid.size() != 39) return false;
    bool nonzero = false;
    for (size_t i = 0; i < eid.size(); ++i) {
        if (i % 5 == 4) {
            if (eid[i] != ':') return false;
        } else {
            if (!std::isxdigit(static_cast<unsigned char>(eid[i])))
                return false;
            nonzero |= eid[i] != '0';
        }
    }
    return nonzero;
}

std::string normalizeEid(std::string eid) {
    for (auto& c : eid) c = std::tolower(static_cast<unsigned char>(c));
    return eid;
}

Status readPorts(const Json& probe, InstallPlan& plan) {
    if (!probe.contains("local_ports") && !probe.contains("peers") &&
        !probe.contains("adjacency"))
        return Status::OK();
    if (!plan.probe)
        return invalid("probe/enabled=true required for declared topology");
    const auto& ports = probe.at("local_ports");
    const auto& peers = probe.at("peers");
    const auto& graph = probe.at("adjacency");
    if (!ports.is_array() || ports.empty() || !peers.is_object() ||
        peers.empty() || !graph.is_object() || graph.size() != peers.size())
        return invalid(
            "probe requires local_ports, peers and complete adjacency");
    std::set<std::string> local;
    for (const auto& entry : ports) {
        InstallPlan::Port port;
        if (entry.is_string()) {
            port.id = port.bind = entry.get<std::string>();
        } else {
            port.id = entry.at("id").get<std::string>();
            port.bind = entry.at("bind").get<std::string>();
            port.eid = normalizeEid(entry.value("eid", ""));
        }
        if (port.id.empty() || port.id.size() > 64 || port.bind.empty() ||
            (!port.eid.empty() && !canonical(port.eid)) ||
            !local.insert(port.id).second)
            return invalid("probe/local_ports invalid or duplicate binding");
        plan.ports.push_back(std::move(port));
    }
    for (const auto& [name, peer] : peers.items()) {
        const auto& remote = peer.at("ports");
        const auto& edges = graph.at(name);
        if (name.empty() || !remote.is_array() || remote.empty() ||
            !edges.is_object() || edges.size() != local.size())
            return invalid("probe/adjacency incomplete peer " + name);
        std::map<std::string, std::string> ids;
        std::set<std::string> eids;
        for (const auto& item : remote) {
            auto id = item.at("id").get<std::string>();
            auto eid = normalizeEid(item.at("eid").get<std::string>());
            if (id.empty() || !canonical(eid) || !ids.emplace(id, eid).second ||
                !eids.insert(eid).second)
                return invalid("probe/peers invalid or duplicate port");
        }
        for (auto& p : plan.ports) {
            const auto& adjacent = edges.at(p.id);
            if (!adjacent.is_array() || adjacent.empty())
                return invalid("probe/adjacency missing remote port");
            std::set<std::string> used;
            for (const auto& item : adjacent) {
                auto id = item.get<std::string>();
                if (!ids.count(id) || !used.insert(id).second)
                    return invalid(
                        "probe/adjacency unknown or duplicate remote id");
                p.remote_eids.push_back(ids.at(id));
            }
        }
    }
    return Status::OK();
}

Status settings(const Json& cfg, const UbParams& params, InstallPlan& p) {
    if (!cfg.is_object()) return invalid(" must be an object");
    if (cfg.contains("runtime_profile"))
        return invalid(
            "runtime_profile is obsolete. Use trans_mode and "
            "jetty_pool/enable");
    auto pool = cfg.value("jetty_pool", Json::object());
    auto probe = cfg.value("probe", Json::object());
    auto send = cfg.value("send_pool", Json::object());
    p.pool = pool.value("enable", false);
    p.probe = probe.value("enabled", false);
    p.physical_only = cfg.value("physical_only", p.pool);
    if (p.reliable() && params.bonding.transport_mode != TransportMode::kRm)
        return invalid(
            "jetty_pool/enable and probe/enabled require trans_mode=rm");
    if (p.pool &&
        (!p.physical_only || pool.value("force_disable", false) ||
         !pool.value("async_drain", true) ||
         !send.value("background_refill", true) ||
         !send.value("background_delete", true) ||
         cfg.value("jetty_reuse", Json::object()).value("enable", false)))
        return invalid(
            "jetty_pool/enable conflicts with physical_only, force_disable, "
            "async_drain, background_refill/delete or jetty_reuse");
    auto number = [](const Json& data, const char* key, uint32_t& out,
                     bool zero = false) -> Status {
        if (!data.contains(key)) return Status::OK();
        const auto& n = data.at(key);
        if (!n.is_number_integer() || n < (zero ? 0 : 1) || n > UINT32_MAX)
            return invalid(std::string(key) + " invalid integer");
        out = n.get<uint32_t>();
        return Status::OK();
    };
    CHECK_STATUS(number(cfg.value("auto_import", Json::object()),
                        "eids_per_device", p.eids_per_device));
    if (p.pool) {
        const auto budget = cfg.value("native_budget", Json::object());
        CHECK_STATUS(number(cfg, "max_target_jetties_per_node", p.max_targets));
        CHECK_STATUS(number(budget, "max_jetty_per_device", p.max_jettys));
        CHECK_STATUS(
            number(budget, "replacement_reserve", p.replacement_reserve, true));
        CHECK_STATUS(number(pool, "business_desired_serving", p.members));
        uint32_t initial = p.members;
        CHECK_STATUS(number(pool, "business_initial_size", initial));
        CHECK_STATUS(number(pool, "refill_interval_ms", p.refill_ms));
        if (p.members > UINT16_MAX || initial != p.members)
            return invalid(
                "jetty_pool requires initial_size equal to desired_serving in "
                "[1,65535]");
    }
    if (p.probe) {
        if (probe.value("provider", "standalone") != "standalone" ||
            probe.value("jfc_mode", "dedicated") != "dedicated")
            return invalid(
                "probe requires provider=standalone and jfc_mode=dedicated");
        CHECK_STATUS(number(probe, "interval_ms", p.interval_ms));
        CHECK_STATUS(number(probe, "timeout_ms", p.timeout_ms));
        CHECK_STATUS(number(probe, "backoff_max_ms", p.backoff_ms));
        CHECK_STATUS(number(probe, "lane_retire_escalation_threshold",
                            p.retire_interval, true));
        if (p.timeout_ms > p.interval_ms || p.interval_ms > p.backoff_ms)
            return invalid(
                "probe requires timeout_ms <= interval_ms <= backoff_max_ms");
    }
    return readPorts(probe, p);
}

// Explicit identities authorize only exact matches from this install's
// snapshot. Automatic import follows the provider EID policy: 34+ first, 0 as
// fallback.
Status selectPorts(const Json& cfg, const UbParams& params,
                   const std::vector<DeviceInfo>& devices,
                   const std::set<std::string>& topology, InstallPlan& p) {
    const auto records = cfg.value("device_identities", Json::array());
    if (!records.is_array())
        return invalid("device_identities must be an array");
    std::set<const DeviceInfo*> trusted, physical;
    for (const auto& record : records) {
        const auto& modes = record.at("transport_modes");
        const auto& idx = record.at("eid_index");
        const auto kind = record.at("kind").get<std::string>();
        if (!modes.is_number_integer() || modes < 1 || modes > 7 ||
            !idx.is_number_integer() || idx < 0 || idx > UINT32_MAX ||
            (kind != "physical" && kind != "bonding" && kind != "virtual" &&
             kind != "aggregate"))
            return invalid(
                "device_identities invalid kind, EID index or modes");
        const DeviceInfo* hit = nullptr;
        for (const auto& d : devices) {
            if (record.at("native_device_name") != d.native_device_name ||
                record.at("native_device_path") != d.native_device_path ||
                record.at("eid") != d.eid || idx != d.eid_index)
                continue;
            if (hit || !canonical(d.eid) || d.native_device_path.empty() ||
                d.native_device_name.empty() ||
                modes != d.capabilities.transport_modes ||
                (kind == "physical" && isBondingDevice(d)))
                return invalid(
                    "device_identities ambiguous or inconsistent with "
                    "provider");
            hit = &d;
        }
        if (!hit || !trusted.insert(hit).second)
            return invalid("device_identities stale or duplicate identity");
        if (kind == "physical") physical.insert(hit);
    }
    if (!p.physical_only && !p.reliable()) return Status::OK();
    if (p.probe && !p.physical_only && params.device_filter.empty() &&
        p.ports.empty() &&
        std::any_of(devices.begin(), devices.end(), isBondingDevice))
        return invalid(
            "probe/enabled selected bonding. Bind physical ports using "
            "device_filter");
    std::vector<const DeviceInfo*> candidates;
    for (const auto& d : devices) {
        if (!d.active || !topology.count(d.topology_name) ||
            isBondingDevice(d) || d.native_device_name.empty() ||
            d.native_device_path.empty() || !canonical(d.eid))
            continue;
        if (!records.empty()) {
            if (!physical.count(&d)) continue;
        } else if (d.eid_index && d.eid_index < 34)
            continue;
        if (!params.device_filter.empty() &&
            std::none_of(params.device_filter.begin(),
                         params.device_filter.end(),
                         [&](const auto& f) { return matches(d, f); }))
            continue;
        candidates.push_back(&d);
    }
    std::sort(candidates.begin(), candidates.end(), [](auto a, auto b) {
        auto key = [](auto d) {
            return std::tie(d->native_device_path, d->eid_index, d->eid);
        };
        if (a->native_device_path == b->native_device_path &&
            (!a->eid_index != !b->eid_index))
            return b->eid_index == 0;
        return key(a) < key(b);
    });
    if (!p.ports.empty()) {
        std::set<const DeviceInfo*> bound;
        for (const auto& port : p.ports) {
            const DeviceInfo* found = nullptr;
            for (auto d : candidates) {
                if (!matches(*d, port.bind) ||
                    (!port.eid.empty() && port.eid != normalizeEid(d->eid)))
                    continue;
                if (found)
                    return invalid("probe/local_ports ambiguous binding " +
                                   port.bind);
                found = d;
            }
            if (!found || !bound.insert(found).second)
                return invalid(
                    "probe/local_ports missing or duplicate physical port " +
                    port.bind);
            p.selected.push_back(*found);
        }
    } else {
        std::map<std::string, uint32_t> count;
        for (auto d : candidates) {
            if (records.empty() &&
                count[d->native_device_path]++ >= p.eids_per_device)
                continue;
            p.selected.push_back(*d);
        }
    }
    for (const auto& name : params.device_filter)
        if (std::none_of(p.selected.begin(), p.selected.end(),
                         [&](const auto& d) { return matches(d, name); }))
            return invalid("device_filter has no trusted physical match for " +
                           name);
    if (p.selected.empty())
        return invalid("no active trusted physical EID in UB topology");
    if (p.pool && p.selected.size() > p.max_targets)
        return invalid(
            "max_target_jetties_per_node below number of physical ports");
    std::map<std::string, uint64_t> per_device;
    for (const auto& d : p.selected) {
        const auto& caps = d.capabilities;
        if (params.bonding.transport_mode == TransportMode::kRm &&
            !(caps.transport_modes & kRm))
            return invalid("missing RM capability on " + d.native_device_name);
        if (!p.reliable()) continue;
        const auto count = ++per_device[d.native_device_path];
        const auto needed =
            count * (1u + (p.pool ? p.members : 0u) + unsigned(p.probe));
        const auto budget = p.max_jettys ? p.max_jettys : caps.max_jetty;
        if (budget > caps.max_jetty ||
            needed + (p.pool ? p.replacement_reserve : 0u) > budget)
            return invalid("insufficient native_budget for " +
                           d.native_device_name);
        if (!caps.max_jetty_depth ||
            caps.max_jfc < count * (1u + unsigned(p.probe)) ||
            !caps.max_jfc_depth || !caps.max_jfr_depth || !caps.max_send_sge ||
            !caps.max_remote_sge)
            return invalid("insufficient Jetty/JFC/JFR or SGE capacity on " +
                           d.native_device_name);
    }
    return Status::OK();
}
}  // namespace

Status planInstallation(const Config& config, const UbParams& params,
                        const std::vector<DeviceInfo>& snapshot,
                        const std::set<std::string>& topology,
                        InstallPlan& plan) {
    try {
        auto cfg = config.get<Json>("transports/ub", Json::object());
        // Preserve Config's nested-first lookup for legacy flat JSON keys.
        const std::string prefix = "transports/ub/";
        for (const auto& path : config.paths()) {
            if (path.compare(0, prefix.size(), prefix) ||
                !config.contains(path))
                continue;
            const auto key = path.substr(prefix.size());
            if (key.find('~') != std::string::npos) continue;
            Json::json_pointer ptr("/" + key);
            if (!cfg.contains(ptr)) cfg[ptr] = config.get<Json>(path, Json());
        }
        InstallPlan result;
        CHECK_STATUS(settings(cfg, params, result));
        CHECK_STATUS(selectPorts(cfg, params, snapshot, topology, result));
        plan = std::move(result);
        return Status::OK();
    } catch (const Json::exception& e) {
        return invalid(std::string("invalid reliability settings: ") +
                       e.what());
    }
}
}  // namespace mooncake::tent::ub
