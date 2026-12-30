/**
 * Copyright (c) 2026 Alibaba Cloud Computing
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// ST cases of request routing in the multi-submaster layout: a key is served
// by the primary of its partition, clients discover the primaries from etcd
// and a non-owner returns a routing error for requests sent to it.

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include <glog/logging.h>
#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "cluster/test_port_allocator.h"
#include "cvm/cvm_types.h"
#include "cvm/cvm_keys.h"
#include "cvm/etcd_view_store.h"
#include "cvm/partition_hash.h"
#include "etcd_helper.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"
#include "master_client.h"
#include "submaster/submaster_test_base.h"
#include "tenant/quota_policy_store.h"
#include "vsegment/partition_quota_planner.h"

namespace mooncake {
namespace st {
namespace {

class SubmasterRoutingTest : public SubmasterTestBase {};

class SubmasterVSegmentRoutingTest : public SubmasterTestBase {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 420; }
};

class SubmasterMutationRoutingTest : public SubmasterTestBase {
   protected:
    int GetTestCaseTimeoutSecs() const override { return 420; }

    bool MountIndependentStores(std::vector<WriteStore>& stores,
                                ReplicateConfig& config) {
        for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
            auto store = AddWriteStore("default", MasterId(i));
            if (!store) return false;
            config.preferred_segments.push_back(store->segment);
            stores.push_back(std::move(*store));
        }
        return true;
    }
};

class SubmasterTenantRoutingTest : public SubmasterMutationRoutingTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        const auto partition = PartitionOf(kSharedKey);
        for (int i = 0; i < 20000; ++i) {
            const auto candidate = "tenant-" + std::to_string(i);
            if (cvm::KeyToPartitionId(TenantId(candidate), kSharedKey) ==
                partition) {
                tenant_ = candidate;
                break;
            }
        }
        ASSERT_FALSE(tenant_.empty());
        std::filesystem::create_directories(GetTestCaseDataDir());
        const auto file = GetTestCaseDataDir() + "/tenant-quotas.yaml";
        TenantQuotaPolicySnapshot policy;
        policy.tenant_quotas = {{"default", 64 * 1024 * 1024},
                                {tenant_, 64 * 1024 * 1024}};
        std::ofstream output(file);
        output << FormatTenantQuotaPolicyYaml(policy);
        ASSERT_TRUE(output.good());
        opts.masterFlags["enable_multi_tenants"] = "true";
        opts.masterFlags["tenant_quota_connector_uri"] = file;
    }

    static constexpr char kSharedKey[] = "tenant-collision-key";
    std::string tenant_;
};

class SubmasterMemoryTransferTest : public SubmasterMutationRoutingTest {
   protected:
    void ConfigureCluster(SubmasterClusterOptions& opts) override {
        opts.masterFlags["root_fs_dir"] = "";
    }
};

std::string ReadBytes(RealClient& client, const std::string& key) {
    const auto buffer = client.get_buffer(key);
    if (!buffer || !buffer->ptr()) return {};
    return std::string(static_cast<const char*>(buffer->ptr()), buffer->size());
}

uint32_t ReferencePartition(std::string_view bytes) {
    uint32_t crc = UINT32_MAX;
    for (const unsigned char byte : bytes) {
        crc ^= byte;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc >> 1) ^ ((crc & 1) ? 0x82f63b78u : 0u);
        }
    }
    return (~crc) % cvm::kPartitionCount;
}

}  // namespace

// A key is hashed to a partition, the partition is owned by one member and
// both the write and the read of the key are served by that layout.
TEST_F(SubmasterRoutingTest, KeyIsServedByThePrimaryOfItsPartition) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto route = LoadRoute();
    ASSERT_TRUE(route.has_value());
    ASSERT_EQ(route->entries.size(), cvm::kPartitionCount);

    std::set<std::string> owners;
    for (int i = 0; i < 16; ++i) {
        const std::string key = NewKey();
        const std::string value = "v-" + std::to_string(i);
        const uint32_t partition_id = PartitionOf(key);
        ASSERT_LT(partition_id, route->entries.size());
        const auto &entry = route->entries[partition_id];
        EXPECT_EQ(entry.partition_id, partition_id);
        EXPECT_EQ(entry.state,
                  static_cast<int32_t>(cvm::PartitionState::kStable));
        owners.insert(entry.owner_id);

        ASSERT_EQ(Put(key, value), ErrorCode::OK) << key;
        const auto got = Get(key);
        ASSERT_TRUE(got.has_value())
            << key << " is not readable through the layout";
        EXPECT_EQ(*got, value);
    }
    // 16 keys spread over 1024 partitions hit more than one owner.
    EXPECT_GE(owners.size(), 2u);
}

// The submaster entry ("etcd://host:port") makes a client resolve every
// primary from etcd instead of a single leader view.
TEST_F(SubmasterRoutingTest, ClientDiscoversEveryPrimaryFromEtcd) {
    MasterClient client(generate_uuid());
    ST_ASSERT_OK(
        client.LoadRoutingFromEtcd(cluster().EtcdEndpoints(), cluster().ns()));

    const auto primaries = client.GetSubmasterAddresses();
    std::set<std::string> expected;
    for (uint32_t i = 0; i < cluster().MasterCount(); ++i) {
        expected.insert(cluster().master(i).id);
    }
    EXPECT_EQ(std::set<std::string>(primaries.begin(), primaries.end()),
              expected);
    EXPECT_EQ(client.RoutingNamespace(), cluster().ns());
}

TEST_F(SubmasterRoutingTest, NonOwnerRejectsReadsAndWriteStarts) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("owned");
    ASSERT_EQ(Put(key, "owner-value"), ErrorCode::OK);
    const auto owner = PrimaryIndexOf(PartitionOf(key));
    ASSERT_GE(owner, 0);
    const auto other = (owner + 1) % cluster().MasterCount();
    const auto layout = LoadPartitions();
    const auto local = std::find_if(layout.begin(), layout.end(), [&](const auto& p) {
        return p.primary_id == MasterId(other);
    });
    ASSERT_NE(local, layout.end());
    const auto local_key = NewKeyOnPartition(local->partition_id);
    const auto missing = NewKeyOnPartition(local->partition_id);
    const auto new_key = NewKeyOnPartition(PartitionOf(key));
    ASSERT_FALSE(local_key.empty() || missing.empty() || new_key.empty());
    const auto local_store = AddWriteStore("default", MasterId(other));
    ASSERT_TRUE(local_store) << clientError();
    ASSERT_EQ(PutOnSegment(local_key, "local-value", local_store->segment),
              ErrorCode::OK);

    // A directly connected client sends requests to this member without
    // installing the partition route table.
    MasterClient non_owner(generate_uuid());
    ST_ASSERT_OK(non_owner.Connect(MasterId(other)));
    ASSERT_EQ(non_owner.RouteRevision(), 0);
    const auto read = non_owner.GetReplicaList(key);
    ASSERT_FALSE(read);
    EXPECT_EQ(read.error(), ErrorCode::PARTITION_NOT_OWNED);
    const auto batch = non_owner.BatchGetReplicaList({key, local_key, missing, key});
    ASSERT_EQ(batch.size(), 4u);
    ASSERT_FALSE(batch[0]);
    EXPECT_EQ(batch[0].error(), ErrorCode::PARTITION_NOT_OWNED);
    ASSERT_TRUE(batch[1]);
    EXPECT_FALSE(batch[1]->replicas.empty());
    ASSERT_FALSE(batch[2]);
    EXPECT_EQ(batch[2].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_FALSE(batch[3]);
    EXPECT_EQ(batch[3].error(), ErrorCode::PARTITION_NOT_OWNED);
    const auto put = non_owner.PutStart(new_key, {11}, ReplicateConfig{});
    ASSERT_FALSE(put);
    EXPECT_EQ(put.error(), ErrorCode::PARTITION_NOT_OWNED);
    const auto upsert = non_owner.UpsertStart(key, {11}, ReplicateConfig{});
    ASSERT_FALSE(upsert);
    EXPECT_EQ(upsert.error(), ErrorCode::PARTITION_NOT_OWNED);

    EXPECT_TRUE(WaitGetEquals(key, "owner-value"));
    EXPECT_EQ(Exists(new_key), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_EQ(Put(new_key, "correct-owner"), ErrorCode::OK);
    EXPECT_TRUE(WaitGetEquals(new_key, "correct-owner"));
}

// TC-F02. A collision in the partition hash must not merge tenant metadata,
// and tenant-scoped mutations must survive replay on a different owner.
TEST_F(SubmasterTenantRoutingTest, SameNameInTwoTenantsSurvivesTakeover) {
    const std::string shared_key = kSharedKey;
    const auto partition = PartitionOf(shared_key);
    const auto before = LoadPartition(partition);
    ASSERT_TRUE(before);
    ASSERT_FALSE(before->standby_ids.empty());
    const auto other_key = NewKey("different-partition-and-length");
    ASSERT_NE(cvm::KeyToPartitionId(TenantId(tenant_), other_key),
              PartitionOf(other_key));
    // Tenant quotas depend on local capacity. Give each master its own
    // backing range so independent allocators never share the same memory.
    std::vector<WriteStore> stores;
    for (uint32_t index = 0; index < cluster().MasterCount(); ++index) {
        auto store = AddWriteStore("default", MasterId(index));
        ASSERT_TRUE(store) << clientError();
        stores.push_back(std::move(*store));
    }
    const auto default_client = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(default_client) << clientError();
    const auto private_client = CreateClientWithStore(tenant_, {}, false);
    ASSERT_TRUE(private_client) << clientError();

    const std::string default_value = "original-default";
    const std::string private_value = "alternate-tenant-value";
    for (const auto& key : {shared_key, other_key}) {
        ASSERT_EQ(default_client->put(key, std::span<const char>(default_value)),
                  0) << key;
        ASSERT_EQ(private_client->put(key, std::span<const char>(private_value)),
                  0) << key;
        EXPECT_EQ(ReadBytes(*default_client, key), default_value) << key;
        EXPECT_EQ(ReadBytes(*private_client, key), private_value) << key;
    }
    MasterClient primary(generate_uuid());
    ST_ASSERT_OK(primary.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                             cluster().ns()));
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto before_remove = DurableBatchId(partition);
    auto removed = primary.BatchRemove({shared_key, other_key}, true);
    ASSERT_EQ(removed.size(), 2u);
    ASSERT_TRUE(removed[0]);
    ASSERT_TRUE(removed[1]);
    EXPECT_EQ(default_client->isExist(shared_key), 0);
    EXPECT_EQ(default_client->isExist(other_key), 0);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition) > before_remove; },
        kDefaultWaitMs));
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);
    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition, before->standby_ids.front()));
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return default_client->isExist(shared_key) == 0 &&
                   default_client->isExist(other_key) == 0 &&
                   ReadBytes(*private_client, shared_key) == private_value &&
                   ReadBytes(*private_client, other_key) == private_value;
        }, kDefaultWaitMs));
}

TEST_F(SubmasterMutationRoutingTest, OwnerRequiresLocalAllocationCapacity) {
    const auto layout = LoadPartitions();
    const auto peer = MasterId(0);
    const auto owner = std::find_if(layout.begin(), layout.end(), [&](const auto& p) {
        return p.primary_id != peer;
    });
    ASSERT_NE(owner, layout.end());
    const auto key = NewKeyOnPartition(owner->partition_id);
    ASSERT_FALSE(key.empty());
    const auto peer_store = AddWriteStore("default", peer);
    ASSERT_TRUE(peer_store) << clientError();
    const auto writer = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(writer) << clientError();
    ReplicateConfig config;
    config.preferred_segments = {peer_store->segment};
    const std::string payload = "local-allocator-data";
    const std::span<const char> data(payload.data(), payload.size());
    EXPECT_EQ(writer->put(key, data, config),
              static_cast<int>(ErrorCode::NO_AVAILABLE_HANDLE));
    EXPECT_EQ(writer->isExist(key), 0);

    const auto owner_store = AddWriteStore("default", owner->primary_id);
    ASSERT_TRUE(owner_store) << clientError();
    config.preferred_segments = {owner_store->segment};
    ASSERT_EQ(writer->put(key, data, config), 0);
    EXPECT_EQ(ReadBytes(*writer, key), payload);
}

// TC-F01. The reservation can succeed despite the transfer target being
// unreachable. Exercise the real client revoke path before retrying the key.
TEST_F(SubmasterMemoryTransferTest, FailedTransferRevokesTheReservation) {
    const auto key = NewKey("transfer-failure");
    const auto owner = PrimaryIndexOf(PartitionOf(key));
    ASSERT_GE(owner, 0);
    const auto healthy = AddWriteStore("default", MasterId(owner));
    ASSERT_TRUE(healthy) << clientError();
    const auto writer = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(writer) << clientError();
    const auto port = TestPortAllocator::Instance().Reserve("unreachable_transfer");
    ASSERT_GT(port, 0);
    Segment unavailable;
    unavailable.id = generate_uuid();
    unavailable.name = "unreachable-segment";
    unavailable.base = uintptr_t{1} << 32;
    unavailable.size = 16 * 1024 * 1024;
    unavailable.te_endpoint = "127.0.0.1:" + std::to_string(port);
    unavailable.protocol = "tcp";
    const auto unreachable_store = generate_uuid();
    EtcdLeaseId lease = 0;
    ST_ASSERT_OK(EtcdHelper::GrantLease(120, lease));
    ST_ASSERT_OK(cvm::EtcdViewStore::RegisterStoreWithLease(
        cluster().ns(), unavailable.te_endpoint, UuidToString(unreachable_store),
        lease));
    MasterClient remote(unreachable_store);
    ST_ASSERT_OK(remote.Connect(MasterId(owner)));
    const auto mount = remote.MountSegment(unavailable);
    ASSERT_TRUE(mount) << toString(mount.error());
    const auto control = NewKeyOnPartition(PartitionOf(key));
    ASSERT_FALSE(control.empty());
    const std::string payload = "payload-must-be-complete-after-retry";
    const std::span<const char> data(payload.data(), payload.size());
    ReplicateConfig config;
    config.preferred_segments = {healthy->segment};
    ASSERT_EQ(writer->put(control, data, config), 0);
    const auto partition = PartitionOf(key);
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    const auto before_revoke = DurableBatchId(partition);
    ASSERT_TRUE(before_revoke);
    config.preferred_segments = {unavailable.name};
    ASSERT_NE(writer->put(key, data, config), 0);
    const auto missing = remote.GetReplicaList(key);
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(ReadBytes(*writer, control), payload);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] { return DurableBatchId(partition) > before_revoke; },
        kDefaultWaitMs));
    config.preferred_segments = {healthy->segment};
    // Revocation hides the replica first and frees the reservation in the
    // durable callback. A successful idempotent Put alone proves neither.
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return writer->put(key, data, config) == 0 &&
                   ReadBytes(*writer, key) == payload;
        }, kDefaultWaitMs));
    EXPECT_TRUE(remote.UnmountSegment(unavailable.id));
    EXPECT_EQ(EtcdHelper::RevokeLease(lease), ErrorCode::OK);
}

// RT-02. Check input order through the real grouped read and remove paths.
TEST_F(SubmasterMutationRoutingTest, BatchOperationsPreserveInputOrderAcrossOwners) {
    // A single physical range must be managed by a single allocator when
    // different metadata owners write distinct payloads concurrently.
    std::vector<WriteStore> stores;
    ReplicateConfig config;
    ASSERT_TRUE(MountIndependentStores(stores, config)) << clientError();
    const auto client = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(client) << clientError();
    const auto route = LoadRoute();
    ASSERT_TRUE(route);
    std::set<std::string> owners;
    std::vector<std::string> first;
    std::vector<std::string> second;
    for (const auto& entry : route->entries) {
        if (owners.insert(entry.owner_address).second) {
            first.push_back(NewKeyOnPartition(entry.partition_id));
            second.push_back(NewKeyOnPartition(entry.partition_id));
        }
    }
    ASSERT_EQ(owners.size(), 3u);
    first.insert(first.end(), second.begin(), second.end());
    ASSERT_TRUE(std::none_of(first.begin(), first.end(),
                            [](const auto& key) { return key.empty(); }));
    std::vector<std::string> payloads;
    for (size_t i = 0; i < first.size(); ++i) {
        payloads.emplace_back(i + 16, static_cast<char>('a' + i));
    }
    std::vector<std::span<const char>> values;
    for (const auto& bytes : payloads) values.emplace_back(bytes.data(), bytes.size());
    ASSERT_EQ(client->put_batch(first, values, config), 0);
    std::vector<std::string> keys{first[5], first[1], NewKey("absent"),
                                  first[0], first[3], first[1]};
    const auto read = client->batch_get_buffer(keys);
    ASSERT_EQ(read.size(), keys.size());
    EXPECT_FALSE(read[2]);
    for (const size_t i : {0u, 1u, 3u, 4u, 5u}) {
        ASSERT_TRUE(read[i]);
        const size_t src = std::find(first.begin(), first.end(), keys[i]) - first.begin();
        EXPECT_EQ(std::string(static_cast<const char*>(read[i]->ptr()), read[i]->size()),
                  payloads[src]);
    }
    MasterClient metadata(generate_uuid());
    ST_ASSERT_OK(metadata.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                              cluster().ns()));
    keys.pop_back();  // The read above exercises fan-out of a duplicate key.
    const auto removed = metadata.BatchRemove(keys, true);
    ASSERT_EQ(removed.size(), keys.size());
    ASSERT_FALSE(removed[2]);
    EXPECT_EQ(removed[2].error(), ErrorCode::OBJECT_NOT_FOUND);
    for (const size_t i : {0u, 1u, 3u, 4u}) {
        EXPECT_TRUE(removed[i]) << keys[i];
        const auto result = metadata.GetReplicaList(keys[i]);
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    EXPECT_EQ(ReadBytes(*client, first[2]), payloads[2]);
    EXPECT_EQ(ReadBytes(*client, first[4]), payloads[4]);
}

// TC-F07. Reject an incomplete table before migration, then retry only the
// stale keys after its owner changes. Replaying a successful Remove would
// return OBJECT_NOT_FOUND.
TEST_F(SubmasterMutationRoutingTest, BatchRetriesStaleKeysAfterRejectingIncompleteRoute) {
    const auto pause = cluster().CvmPost(0, "/rebalance/pause");
    ASSERT_EQ(pause.status, 200) << pause.body;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            const auto control = LoadRebalanceControl();
            return control && control->paused;
        }, kDefaultWaitMs));
    auto route = LoadRoute();
    ASSERT_TRUE(route);
    std::set<std::string> owners;
    std::vector<uint32_t> partitions;
    for (const auto& entry : route->entries) {
        if (owners.insert(entry.owner_id).second) {
            partitions.push_back(entry.partition_id);
        }
    }
    ASSERT_EQ(partitions.size(), 3u);
    const auto moving = LoadPartition(partitions[1]);
    ASSERT_TRUE(moving);
    ASSERT_FALSE(moving->standby_ids.empty());
    const int donor = MasterIndexOf(moving->primary_id);
    ASSERT_GE(donor, 0);
    const auto receiver = moving->standby_ids.front();

    // Planned migration requires the receiver to have the donor's mounts.
    // Only the donor writes to this shared range before cutover. The other
    // owners use separate ranges so their allocations cannot overlap.
    const auto shared = AddWriteStore();
    ASSERT_TRUE(shared) << clientError();
    std::map<uint32_t, std::string> segments{
        {moving->partition_id, shared->segment}};
    std::vector<WriteStore> stores;
    ReplicateConfig config;
    for (const auto partition : partitions) {
        if (partition == moving->partition_id) continue;
        auto store = AddWriteStore("default", route->entries[partition].owner_id);
        ASSERT_TRUE(store) << clientError();
        segments.emplace(partition, store->segment);
        config.preferred_segments.push_back(store->segment);
        stores.push_back(std::move(*store));
    }
    config.preferred_segments.push_back(shared->segment);
    const auto writer = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(writer) << clientError();

    MasterClient reader(generate_uuid());
    MasterClient allocator(generate_uuid());
    MasterClient remover(generate_uuid());
    MasterClient probe(generate_uuid());
    for (auto* caller : {&reader, &allocator, &remover, &probe}) {
        ST_ASSERT_OK(caller->LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                                  cluster().ns()));
    }
    std::vector<std::string> keys;
    std::vector<std::string> new_keys;
    std::vector<std::string> values;
    for (const auto partition : {partitions[0], partitions[1], partitions[2],
                                 partitions[0], partitions[1], partitions[2]}) {
        keys.push_back(NewKeyOnPartition(partition));
        new_keys.push_back(NewKeyOnPartition(partition));
        ASSERT_FALSE(keys.back().empty() || new_keys.back().empty());
        const auto& value = values.emplace_back(16 + keys.size(), 'a' + keys.size());
        ReplicateConfig placement;
        placement.preferred_segments = {segments.at(partition)};
        ASSERT_EQ(writer->put(keys.back(), {value.data(), value.size()}, placement),
                  0);
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(ReadBytes(*writer, keys[i]), values[i]) << i;
    }
    ASSERT_TRUE(WaitStandbyCaughtUp(moving->partition_id));
    std::string raw;
    ST_ASSERT_OK(cvm::EtcdViewStore::SerializeRouteTable(*route, raw));
    Json::CharReaderBuilder builder;
    Json::StreamWriterBuilder writer_builder;
    Json::Value complete;
    std::string errors;
    std::istringstream input(raw);
    ASSERT_TRUE(Json::parseFromStream(builder, input, &complete, &errors)) << errors;

    const auto first_revision = reader.RouteRevision() + 1;
    const auto reject = [&](const Json::Value& candidate, EtcdRevisionId revision,
                            ErrorCode expected = ErrorCode::INVALID_VERSION) {
        const auto invalid = Json::writeString(writer_builder, candidate);
        for (auto* caller : {&reader, &allocator, &remover}) {
            const auto installed = caller->RouteRevision();
            EXPECT_EQ(caller->ApplyRouteTable(invalid, revision), expected);
            EXPECT_EQ(caller->RouteRevision(), installed);
            EXPECT_EQ(caller->ResolveSubmaster(keys[1]), moving->primary_id);
            EXPECT_EQ(caller->ResolveSubmaster(keys[4]), moving->primary_id);
        }
    };
    const auto row = static_cast<Json::ArrayIndex>(moving->partition_id);
    auto missing = complete;
    ASSERT_TRUE(missing["entries"].removeIndex(row, nullptr));
    reject(missing, first_revision);
    auto duplicate = complete;
    duplicate["entries"][row]["partition_id"] = partitions[0];
    reject(duplicate, first_revision + 1);
    auto out_of_range = complete;
    out_of_range["entries"][row]["partition_id"] = cvm::kPartitionCount;
    reject(out_of_range, first_revision + 2, ErrorCode::DESERIALIZE_FAIL);
    auto unknown_schema = complete;
    unknown_schema["schema_version"] = cvm::kPartitionLayoutVersion + 1;
    reject(unknown_schema, first_revision + 3);

    const auto request = cluster().CvmPost(donor, "/reshard?partition_id=" +
        std::to_string(moving->partition_id) + "&target=" + receiver);
    ASSERT_EQ(request.status, 200) << request.body;
    constexpr int kPlannedMigrationTimeoutMs = 180000;
    ASSERT_TRUE(WaitPrimaryIs(moving->partition_id, receiver,
                             kPlannedMigrationTimeoutMs))
        << DescribePartition(moving->partition_id);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            EtcdRevisionId revision = 0;
            return probe.ReloadRouteTable(false, revision) == ErrorCode::OK &&
                   probe.RouteRevision() >= first_revision &&
                   probe.ResolveSubmaster(keys[1]) == receiver;
        }, kDefaultWaitMs));

    keys.push_back(NewKeyOnPartition(partitions[0]));
    ASSERT_FALSE(keys.back().empty());
    const auto read = reader.BatchGetReplicaList(keys);
    ASSERT_EQ(read.size(), keys.size());
    for (size_t i = 0; i + 1 < keys.size(); ++i) {
        SCOPED_TRACE(i);
        ASSERT_TRUE(read[i]) << toString(read[i].error());
        EXPECT_EQ(ReadBytes(*writer, keys[i]), values[i]);
    }
    ASSERT_FALSE(read.back());
    EXPECT_EQ(read.back().error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(reader.ResolveSubmaster(keys[1]), receiver);

    const std::vector<std::vector<uint64_t>> sizes(new_keys.size(), {4096});
    const auto started = allocator.BatchPutStart(new_keys, sizes, config);
    ASSERT_EQ(started.size(), new_keys.size());
    for (size_t i = 0; i < started.size(); ++i) {
        SCOPED_TRACE(i);
        ASSERT_TRUE(started[i]) << toString(started[i].error());
        EXPECT_TRUE(std::any_of(started[i]->replicas.begin(), started[i]->replicas.end(),
            [](const auto& replica) { return replica.is_memory_replica(); }));
        EXPECT_TRUE(allocator.PutRevoke(new_keys[i], ReplicaType::MEMORY,
                                        started[i]->operation_id));
    }
    EXPECT_EQ(allocator.ResolveSubmaster(new_keys[1]), receiver);

    const auto removed = remover.BatchRemove(keys, true);
    ASSERT_EQ(removed.size(), keys.size());
    for (size_t i = 0; i + 1 < keys.size(); ++i) {
        SCOPED_TRACE(i);
        ASSERT_TRUE(removed[i]) << toString(removed[i].error());
        EXPECT_EQ(writer->isExist(keys[i]), 0);
    }
    ASSERT_FALSE(removed.back());
    EXPECT_EQ(removed.back().error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(remover.ResolveSubmaster(keys[1]), receiver);
}

// RT-01. Exercise every fixed partition through the public single-key path.
TEST_F(SubmasterMutationRoutingTest, EveryFixedPartitionSupportsSingleKeyLifecycle) {
    std::vector<WriteStore> stores;
    ReplicateConfig config;
    ASSERT_TRUE(MountIndependentStores(stores, config)) << clientError();
    const auto writer = CreateClientWithStore("default", {}, false);
    ASSERT_TRUE(writer) << clientError();
    MasterClient verifier(generate_uuid());
    ST_ASSERT_OK(verifier.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                               cluster().ns()));
    const auto route = LoadRoute();
    ASSERT_TRUE(route);
    ASSERT_EQ(route->entries.size(), cvm::kPartitionCount);
    for (uint32_t i = 0; i < cvm::kPartitionCount; ++i) {
        SCOPED_TRACE(i);
        const auto key = NewKeyOnPartition(i);
        ASSERT_FALSE(key.empty());
        EXPECT_EQ(ReferencePartition(key), i);
        EXPECT_EQ(verifier.ResolveSubmaster(key), route->entries[i].owner_address);
        const auto value = "payload-for-partition-" + std::to_string(i);
        ASSERT_EQ(writer->put(key, {value.data(), value.size()}, config), 0);
        EXPECT_EQ(writer->isExist(key), 1);
        EXPECT_EQ(ReadBytes(*writer, key), value);
        ErrorCode remove_error = ErrorCode::OK;
        ASSERT_TRUE(cluster().WaitForExpectedResult(
            [&] {
                const auto remove = verifier.Remove(key, true);
                remove_error = remove ? ErrorCode::OK : remove.error();
                return remove_error != ErrorCode::REPLICA_IS_NOT_READY &&
                       remove_error != ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
            }, kDefaultWaitMs)) << key << " " << toString(remove_error);
        ASSERT_EQ(remove_error, ErrorCode::OK) << key << " " << toString(remove_error);
        EXPECT_EQ(writer->isExist(key), 0);
    }
}

// RT-03. Run independent keys concurrently and keep a separate ordered hot
// key history. Compare the durable order with the values after warm takeover.
TEST_F(SubmasterMemoryTransferTest, ConcurrentHistoriesSurviveOwnerFailover) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto layout = LoadPartitions();
    const auto assignment = std::find_if(layout.begin(), layout.end(), [](const auto& p) {
        return !p.standby_ids.empty();
    });
    ASSERT_NE(assignment, layout.end());
    const auto partition = assignment->partition_id;
    const auto victim = MasterIndexOf(assignment->primary_id);
    ASSERT_GE(victim, 0);
    const auto store = AddWriteStore("default", assignment->standby_ids.front());
    ASSERT_TRUE(store) << clientError();
    const auto baseline = DurableBatchId(partition).value_or(0);
    std::vector<std::shared_ptr<RealClient>> clients;
    std::vector<std::string> keys;
    for (int i = 0; i < 3; ++i) {
        clients.push_back(CreateClientWithStore("default", {}, false));
        ASSERT_TRUE(clients.back()) << clientError();
        keys.push_back(NewKeyOnPartition(partition));
        ASSERT_FALSE(keys.back().empty());
    }
    MasterClient metadata(generate_uuid());
    ST_ASSERT_OK(metadata.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                               cluster().ns()));
    ReplicateConfig config;
    config.preferred_segments = {store->segment};
    std::promise<void> start;
    const auto trigger = start.get_future().share();
    std::vector<std::future<void>> workers;
    const auto removed = [&](const auto& key) {
        ErrorCode error = ErrorCode::OK;
        const bool complete = cluster().WaitForExpectedResult(
            [&] {
                const auto result = metadata.Remove(key, true);
                error = result ? ErrorCode::OK : result.error();
                return error != ErrorCode::REPLICA_IS_NOT_READY &&
                       error != ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
            }, kDefaultWaitMs);
        return complete ? error : ErrorCode::INTERNAL_ERROR;
    };
    for (size_t i = 0; i < clients.size(); ++i) {
        workers.push_back(std::async(std::launch::async, [&, i] {
            trigger.wait();
            SCOPED_TRACE(i);
            auto& client = *clients[i];
            const auto& key = keys[i];
            const auto first = "version-one-" + std::to_string(i);
            ASSERT_EQ(client.put(key, {first.data(), first.size()}, config), 0);
            ASSERT_EQ(ReadBytes(client, key), first);
            if (i > 1) return;
            ASSERT_EQ(removed(key), ErrorCode::OK);
            EXPECT_EQ(client.isExist(key), 0);
            if (i == 1) return;
            const std::string replacement = "hot-key-version-two";
            ASSERT_TRUE(cluster().WaitForExpectedResult(
                [&] {
                    return client.put(key, {replacement.data(), replacement.size()},
                                      config) == 0 &&
                           ReadBytes(client, key) == replacement;
                }, kDefaultWaitMs));
        }));
    }
    start.set_value();
    for (auto& worker : workers) worker.get();
    ASSERT_FALSE(HasFailure());

    const auto source = PartitionOpLogSourceId(partition);
    std::map<std::string, std::vector<OpType>> history;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            history.clear();
            const auto durable = DurableBatchId(partition).value_or(0);
            for (uint64_t id = baseline + 1; id <= durable; ++id) {
                OpLogBatchRecord batch;
                if (!DecodeOpLogBatchRecord(EtcdGet(BuildBatchRecordKey(
                        cluster().ns(), id, source)), &batch)) return false;
                for (const auto& entry : batch.entries) {
                    if (entry.op_type == OpType::PUT_END || entry.op_type == OpType::REMOVE) {
                        history[entry.object_key].push_back(entry.op_type);
                    }
                }
            }
            return history[keys[0]].size() >= 3 && history[keys[1]].size() >= 2 &&
                   !history[keys[2]].empty();
        }, kDefaultWaitMs));
    EXPECT_EQ(history[keys[0]], (std::vector<OpType>{OpType::PUT_END, OpType::REMOVE,
                                                   OpType::PUT_END}));
    EXPECT_EQ(history[keys[1]], (std::vector<OpType>{OpType::PUT_END, OpType::REMOVE}));
    EXPECT_EQ(history[keys[2]], (std::vector<OpType>{OpType::PUT_END}));
    ASSERT_TRUE(WaitStandbyCaughtUp(partition));
    cluster().KillMaster(victim);
    ASSERT_TRUE(WaitPrimaryIs(partition, assignment->standby_ids.front()));
    const auto recovered = LoadPartition(partition);
    ASSERT_TRUE(recovered);
    EXPECT_EQ(recovered->epoch, assignment->epoch + 1);
    EXPECT_EQ(recovered->cold_epoch, assignment->cold_epoch);
    EXPECT_TRUE(WaitGetEquals(keys[0], "hot-key-version-two"));
    EXPECT_EQ(Exists(keys[1]), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(WaitGetEquals(keys[2], "version-one-2"));
}

// TC-F06/TC-F23. Run a late subscription from a real route revision, then
// restart a second subscription behind the etcd compaction boundary.
TEST_F(SubmasterMutationRoutingTest, RouteWatchReplaysUpdatesAndRecoversAfterCompaction) {
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto key = NewKey("route-watch");
    ASSERT_EQ(Put(key, "read-across-route-change"), ErrorCode::OK);
    const auto partition = PartitionOf(key);
    const auto original = LoadPartition(partition);
    ASSERT_TRUE(original);
    ASSERT_FALSE(original->standby_ids.empty());
    const auto target = original->standby_ids.front();
    const auto route_key = cvm::RouteTableKey(cluster().ns());
    const auto old_route = EtcdGet(route_key);
    ASSERT_FALSE(old_route.empty());
    MasterClient client(generate_uuid());
    ST_ASSERT_OK(client.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                            cluster().ns()));
    const auto first_revision = client.RouteRevision();
    MasterClient stale(generate_uuid());
    ST_ASSERT_OK(stale.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                            cluster().ns()));
    ASSERT_EQ(stale.RouteRevision(), first_revision);
    ASSERT_GT(first_revision, 0);
    EXPECT_EQ(client.ResolveSubmaster(key), original->primary_id);
    const int owner = MasterIndexOf(original->primary_id);
    ASSERT_GE(owner, 0);
    const auto request = cluster().CvmPost(owner, "/reshard?partition_id=" +
        std::to_string(partition) + "&target=" + target);
    ASSERT_EQ(request.status, 200) << request.body;
    ASSERT_TRUE(WaitPrimaryIs(partition, target));
    ASSERT_TRUE(WaitRouteOwnerIs(partition, target));
    ASSERT_TRUE(WaitGetEquals(key, "read-across-route-change"));

    struct WatchResult {
        MasterClient* client;
        std::atomic<bool> compacted{false};
    } result{&client};
    const auto callback = +[](void* ctx, const char*, size_t, const char* data,
                             size_t size, int event, int64_t revision) {
        auto& watch = *static_cast<WatchResult*>(ctx);
        if (event == 0) {
            (void)watch.client->ApplyRouteTable({data, size}, revision);
        } else if (event == 3) {
            watch.compacted.store(true);
        }
    };
    const auto delayed = route_key + "/late-subscription";
    ST_ASSERT_OK(EtcdHelper::WatchKeyFromRevision(
        route_key, delayed, first_revision + 1, &result, callback));
    const bool delivered = cluster().WaitForExpectedResult(
        [&] { return client.ResolveSubmaster(key) == target; }, kDefaultWaitMs);
    ST_ASSERT_OK(EtcdHelper::StopWatchWithPrefix(delayed, 1000));
    ASSERT_TRUE(delivered);
    const auto new_revision = client.RouteRevision();
    ASSERT_GT(new_revision, first_revision);

    const auto endpoints = cluster().EtcdEndpoints();
    const auto port = static_cast<uint16_t>(
        std::stoul(endpoints.substr(endpoints.rfind(':') + 1)));
    const auto compact = HttpPost(port, "/v3/kv/compaction",
        "{\"revision\":\"" + std::to_string(new_revision) + "\"}");
    ASSERT_EQ(compact.status, 200) << compact.error << " " << compact.body;
    const auto expired = route_key + "/compacted-subscription";
    result.client = &stale;
    const auto watch_error = EtcdHelper::WatchKeyFromRevision(
        route_key, expired, first_revision + 1, &result, callback);
    const bool compacted = cluster().WaitForExpectedResult(
        [&] { return result.compacted.load(); }, kDefaultWaitMs);
    (void)EtcdHelper::StopWatchWithPrefix(expired, 1000);
    ASSERT_TRUE(compacted) << toString(watch_error);
    EXPECT_EQ(stale.RouteRevision(), first_revision);
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            EtcdRevisionId read_revision = 0;
            return stale.ReloadRouteTable(true, read_revision) == ErrorCode::OK &&
                   read_revision >= new_revision &&
                   stale.ResolveSubmaster(key) == target;
        }, kDefaultWaitMs));
    const auto recovered = stale.RouteRevision();
    EXPECT_GT(recovered, first_revision);
    EXPECT_EQ(stale.ApplyRouteTable(old_route, first_revision), ErrorCode::OK);
    EXPECT_NE(stale.ApplyRouteTable("invalid route", recovered + 1),
              ErrorCode::OK);
    EXPECT_EQ(stale.RouteRevision(), recovered);
    EXPECT_TRUE(WaitGetEquals(key, "read-across-route-change"));
}

TEST_F(SubmasterVSegmentRoutingTest, FixedPartitionRoutingAndEpochFence) {
    constexpr uint32_t first = 0;
    constexpr uint32_t last = cvm::kPartitionCount - 1;
    constexpr uint64_t stripe = 4096;
    constexpr uint64_t extent = 64 * 1024;
    ASSERT_TRUE(EnsureClient()) << clientError();
    const auto extra_store = AddWriteStore();
    ASSERT_TRUE(extra_store) << clientError();

    std::vector<cvm::SegmentDescriptor> segments;
    ViewVersionId revision = 0;
    ST_ASSERT_OK(cvm::EtcdViewStore::LoadAllSegmentDescriptors(
        cluster().ns(), segments, revision));
    ASSERT_EQ(segments.size(), 2u);
    ASSERT_FALSE(segments.front().medium.empty());
    ASSERT_EQ(segments.front().medium, segments.back().medium);
    const auto& medium = segments.front().medium;
    vsegment::PartitionPhysicalQuotaSnapshot quota;
    quota.config_generation = 1;
    quota.policy_digest = "f04-routing";
    quota.default_profile = "default";
    quota.profile_specs = {{.name = "default",
                            .member_count = 2,
                            .stripe_size = stripe,
                            .member_extent_size = extent,
                            .io_alignment = stripe,
                            .required_medium = medium,
                            .initial_vsegment_count = 1}};
    for (const auto partition_id : {first, last}) {
        const uint64_t offset = partition_id == first ? 0 : 2 * extent;
        vsegment::PartitionPhysicalQuota row{
            std::to_string(partition_id), "default", medium, {}};
        for (const auto& segment : segments) {
            ASSERT_GE(segment.capacity, offset + 2 * extent);
            row.extents.push_back({segment.segment_id, offset, 2 * extent});
        }
        quota.quotas.push_back(std::move(row));
    }
    vsegment::EtcdPartitionQuotaSnapshotStore quota_store(cluster().ns());
    std::string detail;
    ASSERT_EQ(quota_store.Create(quota, 1024 * 1024, &detail), ErrorCode::OK)
        << detail;

    const auto before = LoadPartition(first);
    const auto last_assign = LoadPartition(last);
    ASSERT_TRUE(before);
    ASSERT_TRUE(last_assign);
    ASSERT_FALSE(before->standby_ids.empty());
    const auto contains_entry = [&](uint32_t partition, uint64_t after_batch,
                                    OpType type, const std::string& object_key) {
        const auto durable = DurableBatchId(partition);
        if (!durable) return false;
        const auto source = PartitionOpLogSourceId(partition);
        for (uint64_t id = after_batch + 1; id <= *durable; ++id) {
            OpLogBatchRecord batch;
            if (!DecodeOpLogBatchRecord(
                    EtcdGet(BuildBatchRecordKey(cluster().ns(), id, source)),
                    &batch)) {
                continue;
            }
            for (const auto& entry : batch.entries) {
                if (entry.op_type == type && entry.object_key == object_key) {
                    return true;
                }
            }
        }
        return false;
    };
    const auto target = before->standby_ids.front();
    const int victim = MasterIndexOf(before->primary_id);
    ASSERT_GE(victim, 0);

    MasterClient routed(generate_uuid());
    ST_ASSERT_OK(routed.LoadRoutingFromEtcd(cluster().EtcdEndpoints(),
                                            cluster().ns()));
    ASSERT_GT(routed.RouteRevision(), 0);
    vsegment::VSegmentPutStartResult old_end, last_start;
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            old_end = routed.VSegmentPutStart(
                "0", before->epoch, "before-cutover-end", stripe, "default");
            last_start = routed.VSegmentPutStart(
                std::to_string(last), last_assign->epoch, "last-partition",
                stripe, "default");
            return old_end && last_start;
        },
        kDefaultWaitMs))
        << old_end.detail << " / " << last_start.detail;
    EXPECT_EQ(old_end.replica.partition_id, "0");
    EXPECT_EQ(last_start.replica.partition_id, "1023");
    EXPECT_EQ(routed.VSegmentPutRevoke(
                  "1023", last_start.replica.vsegment_id, last_assign->epoch,
                  last_start.operation_id),
              ErrorCode::OK);

    MasterClient old_owner(generate_uuid());
    ST_ASSERT_OK(old_owner.Connect(before->primary_id));
    ASSERT_EQ(old_owner.RouteRevision(), 0);
    for (auto* endpoint : {&routed, &old_owner}) {
        SCOPED_TRACE(endpoint == &routed ? "routed client" : "direct RPC");
        for (const std::string invalid : {"1024", "00", "bad"}) {
            SCOPED_TRACE(invalid);
            auto descriptor = old_end.replica;
            descriptor.partition_id = invalid;
            EXPECT_EQ(endpoint->VSegmentPutStart(
                          invalid, before->epoch, "invalid", stripe, "default")
                          .error,
                      ErrorCode::INVALID_PARAMS);
            EXPECT_EQ(endpoint->VSegmentPutEnd(descriptor, before->epoch,
                                               "invalid", "invalid-object"),
                      ErrorCode::INVALID_PARAMS);
            EXPECT_EQ(endpoint->VSegmentPutRevoke(
                          invalid, descriptor.vsegment_id, before->epoch,
                          "invalid"),
                      ErrorCode::INVALID_PARAMS);
        }
    }

    auto old_revoke = routed.VSegmentPutStart(
        "0", before->epoch, "before-cutover-revoke", stripe, "default");
    ASSERT_TRUE(old_revoke) << old_revoke.detail;
    // A planned migration exports the source's VSegment state and isolates
    // the epoch fence from failures to recover the source's log.
    const auto move = cluster().CvmPost(
        victim, "/reshard?partition_id=0&target=" + target + "&force=true");
    ASSERT_EQ(move.status, 200) << move.body;
    ASSERT_TRUE(WaitPrimaryIs(first, target, 90000)) << DescribePartition(first);
    const auto after = LoadPartition(first);
    ASSERT_TRUE(after);
    ASSERT_EQ(after->epoch, before->epoch + 1);
    EXPECT_EQ(after->cold_epoch, before->cold_epoch);

    // Probe without touching either reservation until the old owner's local
    // view has applied the cutover.
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return old_owner.VSegmentPutRevoke(
                       "0", "missing-view", before->epoch, "unused") ==
                   ErrorCode::PARTITION_NOT_OWNED;
        },
        kDefaultWaitMs));
    EXPECT_EQ(old_owner.VSegmentPutEnd(old_end.replica, before->epoch,
                                       old_end.operation_id, "old-object"),
              ErrorCode::PARTITION_NOT_OWNED);
    EXPECT_EQ(old_owner.VSegmentPutRevoke("0", old_revoke.replica.vsegment_id,
                                          before->epoch, old_revoke.operation_id),
              ErrorCode::PARTITION_NOT_OWNED);

    const auto key = NewKeyOnPartition(first);
    ASSERT_FALSE(key.empty());
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            EtcdRevisionId read_revision = 0;
            return routed.ReloadRouteTable(true, read_revision) == ErrorCode::OK &&
                   routed.ResolveSubmaster(key) == target;
        },
        kDefaultWaitMs));
    EXPECT_EQ(routed.VSegmentPutEnd(old_end.replica, before->epoch,
                                    old_end.operation_id, "old-object"),
              ErrorCode::STALE_ROUTE);
    EXPECT_EQ(routed.VSegmentPutRevoke("0", old_revoke.replica.vsegment_id,
                                       before->epoch, old_revoke.operation_id),
              ErrorCode::STALE_ROUTE);

    const auto new_epoch_baseline = DurableBatchId(first).value_or(0);
    auto new_start = routed.VSegmentPutStart(
        "0", after->epoch, "after-cutover", stripe, "default");
    ASSERT_TRUE(new_start) << new_start.detail;
    const auto allocator_only_key = NewKeyOnPartition(first);
    ASSERT_FALSE(allocator_only_key.empty());
    EXPECT_EQ(routed.VSegmentPutEnd(new_start.replica, after->epoch,
                                    new_start.operation_id, allocator_only_key),
              ErrorCode::OK);
    auto allocator_only = routed.GetReplicaList(allocator_only_key);
    ASSERT_FALSE(allocator_only);
    EXPECT_EQ(allocator_only.error(), ErrorCode::OBJECT_NOT_FOUND);

    // The normal object path must transfer and publish the data separately
    // from the allocator-only End above.
    const std::string payload = std::string(stripe, 'x') + std::string(stripe, 'y');
    ASSERT_EQ(Put(key, payload), ErrorCode::OK);
    ASSERT_TRUE(WaitGetEquals(key, payload));
    const auto replicas = routed.GetReplicaList(key);
    ASSERT_TRUE(replicas);
    ASSERT_EQ(replicas->replicas.size(), 1u);
    ASSERT_TRUE(replicas->replicas.front().is_vsegment_replica());
    EXPECT_EQ(replicas->replicas.front().get_vsegment_descriptor().partition_id,
              "0");
    ASSERT_TRUE(cluster().WaitForExpectedResult(
        [&] {
            return contains_entry(first, new_epoch_baseline,
                                  OpType::VSEGMENT_RESERVE, "0") &&
                   contains_entry(first, new_epoch_baseline, OpType::PUT_END,
                                  key) &&
                   contains_entry(last, 0, OpType::VSEGMENT_RELEASE, "1023");
        },
        kDefaultWaitMs));
}

}  // namespace st
}  // namespace mooncake
