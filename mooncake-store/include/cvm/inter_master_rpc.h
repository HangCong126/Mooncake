#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "cvm/cvm_types.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "metadata_store.h"
#include "rpc_client_io_context.h"
#include "rpc_types.h"
#include "types.h"

namespace mooncake {

class WrappedMasterService;

namespace cvm {

// Peer discovery and RPCs for partition handoff, snapshots and CVM probes.
class InterMasterRpcClient {
   public:
    // Refresh period for the etcd-driven member table. Matches the CVM
    // membership/sync cadence (5s) so member add/remove is picked up with
    // comparable latency.
    static constexpr int kRefreshIntervalMs = 5000;

    explicit InterMasterRpcClient(bool control_probe = false);

    ~InterMasterRpcClient();

    InterMasterRpcClient(const InterMasterRpcClient&) = delete;
    InterMasterRpcClient& operator=(const InterMasterRpcClient&) = delete;

    // Starts the member-refresh loop. `cluster_namespace` selects the CVM
    // namespace in etcd; empty disables the refresh thread (manual updates
    // only). `self_master_id` is excluded from peer handshakes. The etcd
    // client must already be connected (the supervisor's CvmController
    // connects it before serve).
    ErrorCode Start(const std::string& cluster_namespace,
                    const std::string& self_master_id = "");

    void Stop();

    // Replaces the member table (master_id -> address). Safe to call from
    // any thread; drops addresses of members that disappeared.
    void UpdateMembers(const std::vector<MasterRegistration>& members);

    // Current member table snapshot.
    std::vector<MasterRegistration> GetMembers() const;

    // Resolves the RPC address of `master_id` from the cached member table.
    std::optional<std::string> ResolveAddress(
        const std::string& master_id) const;

    // Handshakes the target submaster: returns its identity + ownership
    // summary. Used both for channel verification and liveness probing.
    tl::expected<InterMasterHandshakeResponse, ErrorCode> Handshake(
        const std::string& master_id);

    tl::expected<bool, ErrorCode> ProbeEtcdOutage(const std::string& address,
                                                  const std::string& cluster,
                                                  const std::string& master_id);

    // Handshakes every known member except `self_master_id` (logging-only
    // helper for startup verification). Returns the number of successes.
    size_t HandshakeAll(const std::string& self_master_id);

    tl::expected<SnapshotObjectSlice, ErrorCode> ReadPartitionSnapshot(
        const std::string& peer, const std::string& cluster, uint32_t partition,
        const std::string& key, uint64_t offset, uint64_t length);
    // ----- Slot-metadata migration (确定性哈希方案 §15.7: RPC 直传) -----

    // Pulls the object-metadata export for `slot` from the previous owner
    // `master_id`. The previous owner keeps its local metadata and the staged
    // export until AckPartitionImported arrives.
    tl::expected<PartitionMetadataExport, ErrorCode> ExportPartition(
        const std::string& master_id, uint16_t slot,
        const std::string& requester_master_id);

    // Notifies the previous owner that `slot`'s metadata has been imported,
    // so it can drop its local metadata (and clear the staged export).
    // Returns true when the previous owner had a staged export.
    tl::expected<bool, ErrorCode> AckPartitionImported(
        const std::string& master_id, uint16_t slot,
        const std::string& importer_master_id);

    // ----- 段级批量迁移（§16.19.2，P4 reshard）-----

    // 一次拉取 [first_partition_id, last_partition_id] 闭区间内所有 slot
    // 的元数据快照。 服务端优先返回 staged 缓存，缺失时即时构建（kMigrating
    // 冻结写后 快照稳定）；重复拉取幂等——ack 前源不清数据。
    tl::expected<std::vector<PartitionMetadataExport>, ErrorCode>
    ExportPartitionBatch(const std::string& master_id,
                         uint16_t first_partition_id,
                         uint16_t last_partition_id,
                         const std::string& requester_master_id);

    // 心跳交接专用批量拉取（slot 就绪加速）：与 ExportPartitionBatch 的差异是
    // 源侧对未 staged 的 slot 施加「必须已失去归属」门控（心跳路径无
    // kMigrating 冻结写，仍持有归属时的即时构建会读到活快照）；仍持有归属
    // 的 slot 缺席于响应，调用方回退单 slot 路径。新方法独立于既有签名——
    // 滚动升级期间旧 peer 无此方法，返回 RPC 错误由调用方兜底。
    tl::expected<std::vector<PartitionMetadataExport>, ErrorCode>
    ExportPartitionBatchGated(const std::string& master_id,
                              uint16_t first_partition_id,
                              uint16_t last_partition_id,
                              const std::string& requester_master_id);

    // 段级 ack：目标安装完成后通知源删除 [first_partition_id,
    // last_partition_id] 内全部
    // 本地元数据（DropPartitionMetadataRange）。失败由目标侧重试（源不清数据，
    // 重发无损）。
    tl::expected<bool, ErrorCode> AckPartitionRangeImported(
        const std::string& master_id, uint16_t first_partition_id,
        uint16_t last_partition_id, const std::string& importer_master_id);

   private:
    // Generic sync RPC invocation against the pool of the target address.
    // Defined in the .cpp (needs the complete WrappedMasterService type).
    template <auto ServiceMethod, typename ReturnType, typename... Args>
    tl::expected<ReturnType, ErrorCode> invoke_rpc(const std::string& address,
                                                   Args&&... args);

    template <auto Method, auto LegacyMethod, typename ReturnType, typename... Args>
    tl::expected<ReturnType, ErrorCode> InvokeSnapshotRpc(
        const std::string& peer, Args&&... args);

    // Refreshes the member table from etcd and handshakes newly joined peers
    // (channel verification + connection warmup).
    void RefreshLoop();

    struct SnapshotPeerConnection {
        SnapshotPeerConnection(std::string endpoint, bool dedicated)
            : endpoint(std::move(endpoint)), dedicated(dedicated) {}
        std::string endpoint;
        bool dedicated;
        std::mutex mutex;
        std::unique_ptr<coro_rpc::coro_rpc_client> client;
    };

    mutable std::mutex members_mutex_;
    std::unordered_map<std::string, std::string> members_;  // id -> address
    std::unordered_map<std::string, std::shared_ptr<SnapshotPeerConnection>>
        snapshot_peers_;

    std::string cluster_namespace_;
    std::string self_master_id_;
    std::atomic<bool> running_{false};
    std::thread refresh_thread_;
    std::mutex cv_mutex_;
    std::condition_variable cv_;

    // Per-address cached coro_rpc client pools (see RpcClientPool).
    RpcClientPool pool_accessor_;
};

}  // namespace cvm
}  // namespace mooncake
