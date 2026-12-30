#include "cvm/inter_master_rpc.h"

#include <algorithm>
#include <chrono>

#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>
#include <glog/logging.h>

#include "cvm/etcd_view_store.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "master_client.h"
#include "rpc_service.h"
#include "store_rpc_client_io_context.h"

namespace mooncake {
namespace cvm {

namespace {

#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
bool PeerRpcUnavailableForTest() {
    if (!TestFailPoint::Armed("submaster_peer_rpc_unreachable")) return false;
    LOG_EVERY_N(INFO, 100) << "event=test_submaster_peer_rpc_blocked";
    return true;
}
#endif

std::string JoinStrings(const std::vector<std::string>& parts) {
    std::string out;
    for (const auto& p : parts) {
        if (!out.empty()) {
            out += ", ";
        }
        out += p;
    }
    return out;
}

}  // namespace

InterMasterRpcClient::InterMasterRpcClient(bool control_probe)
    : pool_accessor_(GetStoreRpcClientIoContextPool(), [control_probe] {
          auto config = detail::MakeMasterRpcClientPoolConfig(control_probe);
          if (control_probe) {
              config.client_config.connect_timeout_duration =
                  std::chrono::milliseconds(200);
              config.client_config.request_timeout_duration =
                  std::chrono::milliseconds(200);
          }
          return config;
      }()) {}

InterMasterRpcClient::~InterMasterRpcClient() { Stop(); }

ErrorCode InterMasterRpcClient::Start(const std::string& cluster_namespace,
                                      const std::string& self_master_id) {
    if (running_.load()) {
        return ErrorCode::OK;
    }
    if (cluster_namespace.empty()) {
        LOG(WARNING)
            << "InterMasterRpcClient: no cluster namespace, refresh thread "
               "not started (manual member updates only)";
        return ErrorCode::INVALID_PARAMS;
    }
    cluster_namespace_ = cluster_namespace;
    self_master_id_ = self_master_id;
    running_.store(true);
    refresh_thread_ = std::thread([this] { RefreshLoop(); });
    LOG(INFO) << "InterMasterRpcClient started: cluster_namespace="
              << cluster_namespace_ << ", self=" << self_master_id_
              << ", refresh_interval_ms=" << kRefreshIntervalMs;
    return ErrorCode::OK;
}

void InterMasterRpcClient::Stop() {
    if (!running_.exchange(false)) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(cv_mutex_);
        cv_.notify_all();
    }
    if (refresh_thread_.joinable()) {
        refresh_thread_.join();
    }
    LOG(INFO) << "InterMasterRpcClient stopped";
}

void InterMasterRpcClient::UpdateMembers(
    const std::vector<MasterRegistration>& members) {
    std::unordered_map<std::string, std::string> next;
    decltype(snapshot_peers_) next_snapshot_peers;
    std::lock_guard<std::mutex> lock(members_mutex_);
    next.reserve(members.size());
    for (const auto& m : members) {
        if (m.master_id.empty() || m.address.empty()) {
            continue;
        }
        next[m.master_id] = m.address;
        const auto colon = m.address.rfind(':');
        const bool dedicated = m.snapshot_rpc_port > 0 &&
                               m.snapshot_rpc_port <= UINT16_MAX &&
                               colon != std::string::npos && colon > 0;
        const auto endpoint = dedicated
            ? m.address.substr(0, colon + 1) + std::to_string(m.snapshot_rpc_port)
            : m.address;
        const auto previous = snapshot_peers_.find(m.master_id);
        if (previous != snapshot_peers_.end() &&
            previous->second->endpoint == endpoint &&
            previous->second->dedicated == dedicated) {
            next_snapshot_peers.emplace(m.master_id, previous->second);
        } else {
            next_snapshot_peers.emplace(
                m.master_id, std::make_shared<SnapshotPeerConnection>(endpoint, dedicated));
        }
    }

    snapshot_peers_ = std::move(next_snapshot_peers);
    if (next != members_) {
        std::vector<std::string> joined, left;
        for (const auto& [id, addr] : next) {
            if (members_.find(id) == members_.end()) {
                joined.push_back(id + "@" + addr);
            }
        }
        for (const auto& [id, addr] : members_) {
            if (next.find(id) == next.end()) {
                left.push_back(id + "@" + addr);
            }
        }
        members_ = std::move(next);
        LOG(INFO) << "InterMasterRpc members updated: total=" << members_.size()
                  << ", joined=[" << JoinStrings(joined)
                  << "], left=[" << JoinStrings(left) << "]";
    }
}

std::vector<MasterRegistration> InterMasterRpcClient::GetMembers() const {
    std::lock_guard<std::mutex> lock(members_mutex_);
    std::vector<MasterRegistration> out;
    out.reserve(members_.size());
    for (const auto& [id, addr] : members_) {
        MasterRegistration reg;
        reg.master_id = id;
        reg.address = addr;
        out.push_back(std::move(reg));
    }
    return out;
}

std::optional<std::string> InterMasterRpcClient::ResolveAddress(
    const std::string& master_id) const {
    std::lock_guard<std::mutex> lock(members_mutex_);
    auto it = members_.find(master_id);
    if (it == members_.end()) {
        return std::nullopt;
    }
    return it->second;
}

tl::expected<InterMasterHandshakeResponse, ErrorCode>
InterMasterRpcClient::Handshake(const std::string& master_id) {
    auto address = ResolveAddress(master_id);
    if (!address) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return invoke_rpc<&WrappedMasterService::InterMasterHandshake,
                      InterMasterHandshakeResponse>(*address);
}

size_t InterMasterRpcClient::HandshakeAll(const std::string& self_master_id) {
    auto members = GetMembers();
    size_t ok_count = 0;
    for (const auto& m : members) {
        if (m.master_id == self_master_id) {
            continue;
        }
        auto result = Handshake(m.master_id);
        if (result.has_value()) {
            ++ok_count;
            LOG(INFO) << "InterMasterRpc handshake ok: peer="
                      << result.value().master_id << " address=" << m.address
                      << " lease_id=" << result.value().lease_id
                      << " owned_partitions="
                      << result.value().owned_partition_count
                      << " version=" << result.value().version;
        } else {
            LOG(WARNING) << "InterMasterRpc handshake failed: peer="
                         << m.master_id << " address=" << m.address
                         << " error=" << toString(result.error());
        }
    }
    return ok_count;
}

tl::expected<SnapshotObjectSlice, ErrorCode> InterMasterRpcClient::ReadPartitionSnapshot(
    const std::string& peer, const std::string& cluster, uint32_t partition,
    const std::string& key, uint64_t offset, uint64_t length) {
    return InvokeSnapshotRpc<&PartitionSnapshotRpcService::Read,
                             &WrappedMasterService::InterMasterReadPartitionSnapshot,
                             SnapshotObjectSlice>(peer, cluster, partition, key, offset, length);
}

template <auto Method, auto LegacyMethod, typename ReturnType, typename... Args>
tl::expected<ReturnType, ErrorCode> InterMasterRpcClient::InvokeSnapshotRpc(
    const std::string& peer, Args&&... args) {
#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
    if (PeerRpcUnavailableForTest()) return tl::make_unexpected(ErrorCode::RPC_FAIL);
#endif
    std::shared_ptr<SnapshotPeerConnection> connection;
    std::string business_endpoint;
    {
        std::lock_guard<std::mutex> lock(members_mutex_);
        const auto entry = snapshot_peers_.find(peer);
        if (entry == snapshot_peers_.end()) {
            return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        connection = entry->second;
        business_endpoint = members_.at(peer);
    }
    // The advertised port can change at every restart. Keep a connection per
    // current peer instead of leaving old addresses in the process-wide pool.
    std::lock_guard<std::mutex> lock(connection->mutex);
    std::unique_ptr<coro_rpc::coro_rpc_client> legacy_client;
    if (!connection->client) {
        const auto config = detail::MakeMasterRpcClientPoolConfig(/*ha_enabled=*/true);
        auto client = std::make_unique<coro_rpc::coro_rpc_client>(
            GetStoreRpcClientIoContextPool().get_executor(), config.client_config);
        const auto error = async_simple::coro::syncAwait(
            client->connect(connection->endpoint));
        if (!error.val()) {
            connection->client = std::move(client);
        } else if (connection->dedicated) {
            // A network may allow the serving address only. Fall back before
            // any request is sent to avoid issuing a duplicate retention.
            legacy_client = std::make_unique<coro_rpc::coro_rpc_client>(
                GetStoreRpcClientIoContextPool().get_executor(),
                config.client_config);
            if (async_simple::coro::syncAwait(
                    legacy_client->connect(business_endpoint)).val()) {
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
        } else {
            VLOG(1) << "Snapshot RPC connect failed peer=" << peer
                    << " error=" << error.message();
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
    }
    auto& client = legacy_client ? *legacy_client : *connection->client;
    auto result = connection->dedicated && !legacy_client
        ? async_simple::coro::syncAwait(
              client.call<Method>(std::forward<Args>(args)...))
        : async_simple::coro::syncAwait(
              client.call<LegacyMethod>(std::forward<Args>(args)...));
    if (!result) {
        const auto error = result.error().code == coro_rpc::errc::timed_out
                               ? ErrorCode::RPC_TIMEOUT : ErrorCode::RPC_FAIL;
        connection->client.reset();
        return tl::make_unexpected(error);
    }
    return std::move(result.value());
}

tl::expected<PartitionMetadataExport, ErrorCode>
InterMasterRpcClient::ExportPartition(const std::string& master_id,
                                      uint16_t slot,
                                      const std::string& requester_master_id) {
    auto address = ResolveAddress(master_id);
    if (!address) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return invoke_rpc<&WrappedMasterService::InterMasterExportSlot,
                      PartitionMetadataExport>(*address, slot,
                                               requester_master_id);
}

tl::expected<bool, ErrorCode> InterMasterRpcClient::AckPartitionImported(
    const std::string& master_id, uint16_t slot,
    const std::string& importer_master_id) {
    auto address = ResolveAddress(master_id);
    if (!address) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return invoke_rpc<&WrappedMasterService::InterMasterAckSlotImported, bool>(
        *address, slot, importer_master_id);
}

tl::expected<std::vector<PartitionMetadataExport>, ErrorCode>
InterMasterRpcClient::ExportPartitionBatch(
    const std::string& master_id, uint16_t first_partition_id,
    uint16_t last_partition_id, const std::string& requester_master_id) {
    auto address = ResolveAddress(master_id);
    if (!address) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return invoke_rpc<&WrappedMasterService::InterMasterExportSlotBatch,
                      std::vector<PartitionMetadataExport>>(
        *address, first_partition_id, last_partition_id, requester_master_id);
}

tl::expected<std::vector<PartitionMetadataExport>, ErrorCode>
InterMasterRpcClient::ExportPartitionBatchGated(
    const std::string& master_id, uint16_t first_partition_id,
    uint16_t last_partition_id, const std::string& requester_master_id) {
    auto address = ResolveAddress(master_id);
    if (!address) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return invoke_rpc<&WrappedMasterService::InterMasterExportSlotBatchGated,
                      std::vector<PartitionMetadataExport>>(
        *address, first_partition_id, last_partition_id, requester_master_id);
}

tl::expected<bool, ErrorCode> InterMasterRpcClient::AckPartitionRangeImported(
    const std::string& master_id, uint16_t first_partition_id,
    uint16_t last_partition_id, const std::string& importer_master_id) {
    auto address = ResolveAddress(master_id);
    if (!address) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return invoke_rpc<&WrappedMasterService::InterMasterAckSlotRangeImported,
                      bool>(*address, first_partition_id, last_partition_id,
                            importer_master_id);
}

void InterMasterRpcClient::RefreshLoop() {
    while (running_.load()) {
        std::vector<MasterRegistration> masters;
        ViewVersionId version = 0;
        ErrorCode rc = EtcdViewStore::LoadAllMasters(cluster_namespace_,
                                                    masters, version);
        if (rc == ErrorCode::OK) {
            // Snapshot the previous table to detect newly joined peers.
            std::unordered_map<std::string, std::string> previous;
            {
                std::lock_guard<std::mutex> lock(members_mutex_);
                previous = members_;
            }
            UpdateMembers(masters);

            // Handshake newly joined peers: verifies the inter-master
            // channel and warms up the connection pools.
            std::vector<std::string> joined;
            for (const auto& m : masters) {
                if (m.master_id.empty() || m.master_id == self_master_id_) {
                    continue;
                }
                if (previous.find(m.master_id) == previous.end()) {
                    joined.push_back(m.master_id);
                }
            }
            for (const auto& peer_id : joined) {
                auto result = Handshake(peer_id);
                if (result.has_value()) {
                    LOG(INFO) << "InterMasterRpc handshake ok (new peer): peer="
                              << result.value().master_id
                              << " lease_id=" << result.value().lease_id
                              << " owned_partitions="
                              << result.value().owned_partition_count
                              << " version=" << result.value().version;
                } else {
                    LOG(WARNING)
                        << "InterMasterRpc handshake failed (new peer): peer="
                        << peer_id << " error=" << toString(result.error());
                }
            }
        } else {
            LOG(WARNING) << "InterMasterRpc: failed to load masters from "
                            "etcd: "
                         << toString(rc);
        }
        std::unique_lock<std::mutex> lock(cv_mutex_);
        cv_.wait_for(lock, std::chrono::milliseconds(kRefreshIntervalMs),
                     [this] { return !running_.load(); });
    }
}

template <auto ServiceMethod, typename ReturnType, typename... Args>
tl::expected<ReturnType, ErrorCode> InterMasterRpcClient::invoke_rpc(
    const std::string& address, Args&&... args) {
#ifdef MOONCAKE_ENABLE_TEST_FAILPOINTS
    if (PeerRpcUnavailableForTest()) return tl::make_unexpected(ErrorCode::RPC_FAIL);
#endif
    auto pool = pool_accessor_.GetOrCreateClientPool(address);
    auto rpc_result = async_simple::coro::syncAwait(
        [&]() -> async_simple::coro::Lazy<
                   tl::expected<ReturnType, ErrorCode>> {
            auto ret = co_await pool->send_request(
                [&](coro_io::client_reuse_hint,
                    coro_rpc::coro_rpc_client& client) {
                    return client.send_request<ServiceMethod>(
                        std::forward<Args>(args)...);
                });
            if (!ret.has_value()) {
                LOG(ERROR) << "InterMasterRpc: no available client for "
                           << address;
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            auto result = co_await std::move(ret.value());
            if (!result) {
                if (result.error().code == coro_rpc::errc::timed_out) {
                    co_return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
                }
                LOG(ERROR) << "InterMasterRpc call failed on " << address
                           << ": " << result.error().msg;
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            if constexpr (std::is_void_v<ReturnType>) {
                result->result();
                co_return tl::expected<ReturnType, ErrorCode>{};
            } else {
                co_return result->result();
            }
        }());
    return rpc_result;
}

tl::expected<bool, ErrorCode> InterMasterRpcClient::ProbeEtcdOutage(
    const std::string& address, const std::string& cluster,
    const std::string& master_id) {
    return invoke_rpc<&WrappedMasterService::InterMasterEtcdOutage, bool>(
        address, cluster, master_id);
}

// Explicit instantiation is not required: invoke_rpc is only used within
// this translation unit.

}  // namespace cvm
}  // namespace mooncake
