// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "install.h"
#include "../tests/fake_urma.h"
#include "tent/transfer_engine.h"
#include "tent/transport/ub/device_selection.h"
#include <cstdlib>
#include <optional>
#include <gtest/gtest.h>
#include <array>
#include <thread>

namespace mooncake::tent::ub {
namespace {
using Json = nlohmann::json;
std::shared_ptr<Config> engineConfig(bool pool, bool probe) {
    auto cfg = std::make_shared<Config>();
    cfg->set("metadata_type", "p2p");
    cfg->set("metadata_servers", "P2PHANDSHAKE");
    for (const auto* name : {"tcp", "rdma", "shm", "io_uring"})
        cfg->set(std::string("transports/") + name + "/enable", false);
    cfg->set("transports/ub/enable", true);
    cfg->set("transports/ub/trans_mode", "rm");
    cfg->set("transports/ub/worker_count", 1);
    cfg->set("transports/ub/poller_count", 1);
    cfg->set("transports/ub/jetty_pool/enable", pool);
    cfg->set("transports/ub/probe/enabled", probe);
    if (!pool && probe)
        cfg->set("transports/ub/device_filter",
                 std::vector<std::string>{"udma1", "udma2"});
    return cfg;
}

struct Switches {
    bool pool, probe, declared;
};

class DefaultLoader : public ::testing::TestWithParam<Switches> {};

TEST_P(DefaultLoader, DiscoversPhysicalPortsAndTransfersThroughDefaultFactory) {
    ASSERT_EQ(fake::state.live, 0);
    fake::state = {};
    fake::state.loopback = true;
    auto [pool, probe, declared] = GetParam();
    auto cfg = engineConfig(pool, probe);
    if (declared) {
        cfg->set("transports/ub/probe/local_ports",
                 Json::array({"udma1", "udma2"}));
        cfg->set("transports/ub/probe/peers",
                 Json::parse(R"({"remote":{"ports":[
            {"id":"a","eid":"0000:0000:0000:0000:0000:0000:0000:0002"},
            {"id":"b","eid":"0000:0000:0000:0000:0000:0000:0000:0003"}]}})"));
        cfg->set("transports/ub/probe/adjacency",
                 Json::parse(R"({"remote":{"udma1":["b"],"udma2":["a"]}})"));
    }
    {
        // Real loader, topology and native adapter. Only SDK calls are fake.
        TransferEngine engine(cfg);
        ASSERT_TRUE(engine.available());
        ASSERT_TRUE(engine.hasTransport(UB));
        EXPECT_EQ(fake::state.send_cq.size(), pool ? 14u : 2u);
        EXPECT_TRUE(fake::state.calls.empty());
        std::array<uint8_t, 128> data{};
        data[0] = 77;
        ASSERT_TRUE(engine.registerLocalMemory(data.data(), data.size()).ok());
        fake::state.reject = EIO;
        Request req{Request::WRITE,
                    data.data(),
                    LOCAL_SEGMENT_ID,
                    reinterpret_cast<uint64_t>(data.data() + 64),
                    64,
                    PRIO_HIGH,
                    std::nullopt,
                    UB};
        auto batch = engine.allocateBatch(1);
        auto st = engine.submitTransfer(batch, {req});
        ASSERT_TRUE(st.ok()) << st.ToString();
        TransferStatus result{PENDING, 0};
        for (int i = 0; i < 3000 && result.s == PENDING; ++i) {
            ASSERT_TRUE(engine.getTransferStatus(batch, result).ok());
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(result.s, COMPLETED);
        EXPECT_EQ(data[64], 77);
        EXPECT_TRUE(engine.freeBatch(batch).ok());
        EXPECT_TRUE(
            engine.unregisterLocalMemory(data.data(), data.size()).ok());
    }
    EXPECT_EQ(fake::state.live, 0);
    ASSERT_EQ(fake::state.calls.size(), probe ? 3u : 2u);
    EXPECT_EQ(fake::state.calls.front().rail, 1u);
    EXPECT_EQ(fake::state.calls[1].rail, 2u);
    EXPECT_EQ(fake::state.lengths.front(), 64u);
    if (probe) {
        EXPECT_EQ(fake::state.lengths.back(), 1u);
        EXPECT_NE(fake::state.calls.back().jfc, fake::state.calls.front().jfc);
    }
}

INSTANTIATE_TEST_SUITE_P(IndependentSwitches, DefaultLoader,
                         ::testing::Values(Switches{true, false, false},
                                           Switches{true, true, false},
                                           Switches{false, true, false},
                                           Switches{true, true, true}));

class Selection : public ::testing::Test {
   protected:
    std::vector<DeviceInfo> devices;
    std::set<std::string> topology;
    InstallPlan plan;
    void SetUp() override {
        auto native = createDefaultUrmaAdapter();
        ASSERT_TRUE(native->initialize().ok());
        ASSERT_TRUE(native->discoverDevices(devices).ok());
        ASSERT_TRUE(native->shutdown().ok());
        ASSERT_EQ(devices.size(), 3u);
        for (const auto& d : devices) topology.insert(d.topology_name);
    }
    Status select(const Config& cfg) {
        UbParams params;
        CHECK_STATUS(UbParams::FromConfig(cfg, params));
        return planInstallation(cfg, params, devices, topology, plan);
    }
};

TEST_F(Selection, NativeDefaultAndPhysicalOnlyRollback) {
    Config cfg;
    ASSERT_TRUE(select(cfg).ok());
    EXPECT_FALSE(plan.reliable());
    EXPECT_FALSE(plan.physical_only);
    auto adapter = createDefaultUrmaAdapter();
    auto before = adapter;
    ASSERT_TRUE(adapter->initialize().ok());
    ReliabilityBinding binding;
    auto snapshot = devices;
    auto config = engineConfig(false, false);
    UbParams params;
    ASSERT_TRUE(UbParams::FromConfig(*config, params).ok());
    ASSERT_TRUE(
        binding.install(*config, params, topology, snapshot, adapter).ok());
    EXPECT_EQ(adapter, before);
    auto preferred = preferBondingDevicesIfPresent(snapshot, false);
    ASSERT_EQ(preferred.size(), 1u);
    EXPECT_TRUE(isBondingDevice(preferred.front()));
    ASSERT_TRUE(binding.release(adapter).ok());
    for (auto mode : {"rc", "rm"}) {
        cfg.set("transports/ub/trans_mode", mode);
        cfg.set("transports/ub/physical_only", true);
        ASSERT_TRUE(select(cfg).ok());
        EXPECT_FALSE(plan.reliable());
        EXPECT_EQ(plan.selected.size(), 2u);
    }
}

TEST_F(Selection, ProbeOnlyUsesNativePreferenceAndRequiresPhysicalBinding) {
    auto cfg = engineConfig(false, false);
    cfg->set("transports/ub/probe/enabled", true);
    EXPECT_FALSE(select(*cfg).ok());
    cfg->set("transports/ub/device_filter", Json::array({"udma1"}));
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.selected.size(), 1u);
    EXPECT_EQ(plan.selected.front().native_device_name, "udma1");
    EXPECT_TRUE(plan.probe);
    EXPECT_FALSE(plan.pool);
    cfg->set("transports/ub/device_filter", Json::array({"bonding0"}));
    EXPECT_FALSE(select(*cfg).ok());
    cfg->set("transports/ub/device_filter", Json::array({"udma2", "missing"}));
    EXPECT_FALSE(select(*cfg).ok());
}

TEST_F(Selection, RejectsIncompatibleModesAndOverrides) {
    for (auto key : {"jetty_pool/enable", "probe/enabled"}) {
        Config cfg;
        cfg.set(std::string("transports/ub/") + key, true);
        EXPECT_FALSE(select(cfg).ok());
    }
    for (const auto& [key, value] : std::vector<std::pair<std::string, Json>>{
             {"physical_only", false},
             {"jetty_pool/force_disable", true},
             {"jetty_pool/async_drain", false},
             {"send_pool/background_refill", false},
             {"send_pool/background_delete", false},
             {"jetty_reuse/enable", true},
             {"runtime_profile", "rm"},
             {"jetty_pool/enable", "false"},
             {"jetty_pool/business_desired_serving", -1},
             {"max_target_jetties_per_node", 1},
             {"native_budget/max_jetty_per_device", 9},
             {"native_budget/max_jetty_per_device", 513},
             {"probe/interval_ms", 1},
             {"probe/provider", "unknown"},
             {"probe/jfc_mode", "unknown"},
             {"probe/local_ports", Json::array({"udma1"})}}) {
        auto cfg = engineConfig(true, true);
        cfg->set("transports/ub/" + key, value);
        EXPECT_FALSE(select(*cfg).ok()) << key;
    }
    auto cfg = engineConfig(true, false);
    cfg->set("transports/ub/probe/local_ports", Json::array({"udma1"}));
    EXPECT_FALSE(select(*cfg).ok());
}

TEST_F(Selection, RequiresTrustedPhysicalRmResources) {
    auto cfg = engineConfig(true, true);
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_TRUE(plan.physical_only);
    ASSERT_EQ(plan.selected.size(), 2u);
    auto port = plan.selected.front();
    auto saved = devices;
    devices = preferBondingDevicesIfPresent(saved, false);
    EXPECT_FALSE(select(*cfg).ok());
    devices = {port};
    devices[0].capabilities.transport_modes = 0;
    EXPECT_FALSE(select(*cfg).ok());
    devices = {port};
    devices[0].capabilities.max_jetty = 7;
    EXPECT_FALSE(select(*cfg).ok());
    devices = {port};
    devices[0].capabilities.max_jfc = 1;
    EXPECT_FALSE(select(*cfg).ok());
    devices = saved;
    Json record = {{"kind", "physical"},
                   {"native_device_name", port.native_device_name},
                   {"native_device_path", port.native_device_path},
                   {"eid", port.eid},
                   {"eid_index", port.eid_index},
                   {"transport_modes", port.capabilities.transport_modes}};
    cfg->set("transports/ub/device_identities", Json::array({record}));
    ASSERT_TRUE(select(*cfg).ok());
    EXPECT_EQ(plan.selected.size(), 1u);
    record["eid_index"] = 33;
    cfg->set("transports/ub/device_identities", Json::array({record}));
    EXPECT_FALSE(select(*cfg).ok());
}

TEST_F(Selection, SharesPhysicalBudgetAcrossEids) {
    auto cfg = engineConfig(true, true);
    cfg->set("transports/ub/auto_import/eids_per_device", 2);
    ASSERT_TRUE(select(*cfg).ok());
    devices = plan.selected;
    devices[1].native_device_path = devices[0].native_device_path;
    devices[1].native_device_name = devices[0].native_device_name;
    devices[1].eid_index = 34;
    cfg->set("transports/ub/native_budget/max_jetty_per_device", 17);
    EXPECT_FALSE(select(*cfg).ok());
    cfg->set("transports/ub/native_budget/max_jetty_per_device", 18);
    ASSERT_TRUE(select(*cfg).ok());
    ASSERT_EQ(plan.selected.size(), 2u);
    EXPECT_EQ(plan.selected.front().eid_index, 34u);
}

TEST_F(Selection, ReleasesNodeQuotaAcrossFailedInstalls) {
    auto cfg = engineConfig(true, false);
    cfg->set("transports/ub/max_target_jetties_per_node", 2);
    auto start = [&](ReliabilityBinding& binding,
                     std::shared_ptr<UrmaAdapter>& adapter) -> Status {
        auto snapshot = devices;
        UbParams params;
        CHECK_STATUS(UbParams::FromConfig(*cfg, params));
        CHECK_STATUS(adapter->initialize());
        return binding.install(*cfg, params, topology, snapshot, adapter);
    };
    ReliabilityBinding a, b;
    auto first = createDefaultUrmaAdapter();
    auto second = createDefaultUrmaAdapter();
    ASSERT_TRUE(start(a, first).ok());
    EXPECT_FALSE(start(b, second).ok());
    ASSERT_TRUE(b.release(second).ok());
    ASSERT_TRUE(a.release(first).ok());
    ASSERT_TRUE(start(b, second).ok());
    ASSERT_TRUE(b.release(second).ok());
    EXPECT_EQ(fake::state.live, 0);
}

struct ScopedEnv {
    const char* name;
    std::optional<std::string> saved;
    ScopedEnv(const char* key, const char* value) : name(key) {
        if (auto old = std::getenv(key)) saved = old;
        setenv(key, value, 1);
    }
    ~ScopedEnv() {
        if (saved)
            setenv(name, saved->c_str(), 1);
        else
            unsetenv(name);
    }
};

TEST_F(Selection, EnvironmentOverridesJsonBeforeValidation) {
    ScopedEnv json(
        "MC_TENT_CONF",
        R"({"transports":{"ub":{"trans_mode":"rc","jetty_pool":{"enable":false}}}})");
    ScopedEnv mode("MC_URMA_TRANS_MODE", "rm");
    ScopedEnv pool("MC_URMA_JETTY_POOL_ENABLE", "1");
    Config cfg;
    ConfigHelper helper;
    ASSERT_TRUE(helper.loadFromEnv(cfg).ok());
    ASSERT_TRUE(select(cfg).ok());
    EXPECT_TRUE(plan.pool);
    EXPECT_FALSE(plan.probe);
    setenv("MC_TENT_CONF", R"({"transports/ub/jetty_pool/enable":true})", 1);
    setenv("MC_URMA_JETTY_POOL_ENABLE", "off", 1);
    ASSERT_TRUE(helper.loadFromEnv(cfg).ok());
    ASSERT_TRUE(select(cfg).ok());
    EXPECT_FALSE(plan.reliable());
    setenv("MC_URMA_JETTY_POOL_ENABLE", "invalid", 1);
    EXPECT_FALSE(helper.loadFromEnv(cfg).ok());
    Config flat;
    ASSERT_TRUE(
        flat.load(
                R"({"transports/ub/jetty_pool/enable":true,"transports/ub/trans_mode":"rm"})")
            .ok());
    ASSERT_TRUE(select(flat).ok());
    EXPECT_TRUE(plan.pool);
}

}  // namespace
}  // namespace mooncake::tent::ub
