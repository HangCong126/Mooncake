// Copyright (c) 2026 Mooncake Authors.
//
// UbHealthReporter implementation. See ub_health_reporter.h and
// docs/analyze/store-ub-health-isolation-design.md §3.

#include "ub/ub_health_reporter.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <exception>

#include <glog/logging.h>

#include "cvm/cvm_keys.h"
#include "cvm/store_ub_health.h"

namespace mooncake {

namespace {

// Same MC_UB_* convention as UbPortWatcherConfig::FromEnvironment(); kept
// local so the reporter stays a self-contained component.
bool ParseBoolEnv(const char* name, bool fallback) {
    const char* raw = std::getenv(name);
    if (raw == nullptr || raw[0] == '\0') {
        return fallback;
    }
    std::string value(raw);
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    if (value == "true" || value == "1" || value == "on" || value == "yes") {
        return true;
    }
    if (value == "false" || value == "0" || value == "off" || value == "no") {
        return false;
    }
    LOG(WARNING) << "event=ub_health_report_config_invalid env=" << name
                 << " value=" << raw << " fallback=" << fallback;
    return fallback;
}

int64_t WallClockMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

}  // namespace

UbHealthReporterConfig UbHealthReporterConfig::FromEnvironment() {
    UbHealthReporterConfig cfg;
    cfg.enabled = ParseBoolEnv("MC_UB_HEALTH_REPORT", true);
    return cfg;
}

UbHealthReporter::UbHealthReporter(UbHealthReporterConfig config,
                                   UbPortSnapshotFn snapshot, UbHealthPutFn put)
    : cfg_(config), snapshot_(std::move(snapshot)), put_(std::move(put)) {}

uint64_t UbHealthReporter::ports_generation() const {
    std::lock_guard<std::mutex> lock(mu_);
    return generation_;
}

void UbHealthReporter::AdvanceGeneration(
    const std::vector<UbPortRecord>& records) {
    std::map<std::pair<std::string, uint32_t>, uint64_t> current;
    for (const auto& record : records) {
        current.emplace(std::make_pair(record.entity,
                                       static_cast<uint32_t>(record.port_id)),
                        record.state_seq);
    }
    for (const auto& [key, seq] : current) {
        const auto it = last_seq_.find(key);
        if (it == last_seq_.end()) {
            ++generation_;  // hotplug: a newly seen port counts as a change
        } else if (seq > it->second) {
            // state_seq is ++ per state change, so the delta is the exact
            // number of changes since the previous report.
            generation_ += seq - it->second;
        } else if (seq < it->second) {
            ++generation_;  // watcher state was reset; count it once
        }
    }
    for (const auto& [key, seq] : last_seq_) {
        if (current.find(key) == current.end()) {
            ++generation_;  // hot-unplug
        }
    }
    last_seq_ = std::move(current);
}

size_t UbHealthReporter::ReportOnce(const std::string& cluster_namespace,
                                    const std::vector<std::string>& endpoints,
                                    const std::string& store_instance_id,
                                    int64_t lease_id) {
    // Serialize the report state (generation, last seen ports). The etcd
    // writes happen under this lock, so a second caller waits for the first
    // one instead of racing it; the store client reports from its lease thread
    // only, so this never delays a business path.
    std::lock_guard<std::mutex> lock(mu_);
    if (!cfg_.enabled) return 0;
    if (cluster_namespace.empty() || endpoints.empty() ||
        store_instance_id.empty() || lease_id == 0 || !snapshot_ || !put_) {
        return 0;
    }

    std::vector<UbPortRecord> records;
    try {
        records = snapshot_();
    } catch (const std::exception& e) {
        LOG(WARNING) << "event=ub_health_report_skipped reason=snapshot_failed"
                     << " error=" << e.what();
        return 0;
    }
    if (records.empty()) {
        if (!seen_ports_) {
            // No UB bus / watcher no-op: publish nothing so the leader keeps
            // the pure lease path for this store.
            if (!logged_no_ports_) {
                LOG(INFO) << "event=ub_health_report_skipped reason=no_ports";
                logged_no_ports_ = true;
            }
            return 0;
        }
        // Every UB device is gone (hot-unplug). Keep publishing, now with an
        // empty port list: the leader reads that as ambiguous and keeps the
        // current flag, instead of trusting the last report until the lease
        // expires.
        if (!logged_ports_gone_) {
            LOG(WARNING) << "event=ub_health_report_ports_gone endpoints="
                         << endpoints.size();
            logged_ports_gone_ = true;
        }
    } else {
        seen_ports_ = true;
        logged_ports_gone_ = false;
    }

    cvm::StoreUbHealthReport report;
    report.store_instance_id = store_instance_id;
    report.report_ts_ms = WallClockMs();
    report.ports_total = static_cast<uint32_t>(records.size());
    AdvanceGeneration(records);
    report.ports_generation = generation_;
    report.ports.reserve(records.size());
    for (const auto& record : records) {
        cvm::UbPortReportEntry entry;
        entry.entity = record.entity;
        entry.port = static_cast<uint32_t>(record.port_id);
        entry.state = UbPortStateName(record.state);
        report.ports.push_back(std::move(entry));
    }

    std::string value;
    if (!cvm::SerializeStoreUbHealthReport(report, value)) {
        LOG(WARNING)
            << "event=ub_health_report_skipped reason=serialize_failed";
        return 0;
    }

    size_t written = 0;
    for (const auto& endpoint : endpoints) {
        const std::string key =
            cvm::StoreUbHealthKey(cluster_namespace, endpoint);
        bool ok = false;
        try {
            ok = put_(key, value, lease_id);
        } catch (const std::exception& e) {
            LOG(WARNING) << "event=ub_health_report_failed key=" << key
                         << " error=" << e.what();
            continue;
        }
        if (ok) {
            ++written;
        } else {
            // Self-healing: the next cycle overwrites the key again.
            LOG(WARNING) << "event=ub_health_report_failed key=" << key
                         << " retry=next_cycle";
        }
    }
    return written;
}

}  // namespace mooncake
