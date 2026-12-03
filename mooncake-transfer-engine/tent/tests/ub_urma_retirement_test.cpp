// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

// Exercise the real native owners with a tiny SDK shim, without UB hardware.
// Including the implementation keeps private provider types out of the API.
#define TENT_HAS_REAL_URMA 1
#include "../src/transport/ub/urma_adapter.cpp"

#include <gtest/gtest.h>

namespace {
int modifies = 0;
int resets = 0;
int deletes = 0;
int flushes = 0;
bool fail_delete = false;
}

extern "C" {
urma_jfc_t* urma_create_jfc(urma_context_t*, urma_jfc_cfg_t*) {
    return new urma_jfc_t{};
}
urma_status_t urma_delete_jfc(urma_jfc_t* jfc) {
    delete jfc;
    return URMA_SUCCESS;
}
urma_jfr_t* urma_create_jfr(urma_context_t*, urma_jfr_cfg_t* cfg) {
    auto* jfr = new urma_jfr_t{};
    jfr->jfr_cfg = *cfg;
    return jfr;
}
urma_status_t urma_delete_jfr(urma_jfr_t* jfr) {
    delete jfr;
    return URMA_SUCCESS;
}
urma_jfce_t* urma_create_jfce(urma_context_t*) { return new urma_jfce_t{}; }
urma_status_t urma_delete_jfce(urma_jfce_t* jfce) {
    delete jfce;
    return URMA_SUCCESS;
}
urma_status_t urma_delete_context(urma_context_t* ctx) {
    delete ctx;
    return URMA_SUCCESS;
}
urma_jetty_t* urma_create_jetty(urma_context_t*, urma_jetty_cfg_t* cfg) {
    auto* jetty = new urma_jetty_t{};
    jetty->jetty_id.id = 1;
    jetty->jetty_cfg = *cfg;
    return jetty;
}
urma_status_t urma_modify_jetty(urma_jetty_t*, urma_jetty_attr_t* attr) {
    ++modifies;
    if (attr->state == URMA_JETTY_STATE_RESET) ++resets;
    return URMA_SUCCESS;
}
int urma_flush_jetty(urma_jetty_t*, int, urma_cr_t*) {
    ++flushes;
    return 0;
}
urma_status_t urma_delete_jetty(urma_jetty_t* jetty) {
    ++deletes;
    if (fail_delete) return URMA_FAIL;
    delete jetty;
    return URMA_SUCCESS;
}
urma_status_t urma_unimport_jetty(urma_target_jetty_t*) { return URMA_SUCCESS; }
}

namespace mooncake::tent::ub {
namespace {
class NativeJettyRetirementTest : public testing::Test {
   protected:
    void SetUp() override {
        modifies = resets = deletes = flushes = 0;
        fail_delete = false;
        context = std::make_shared<RealContext>(
            nullptr, DeviceInfo{}, new urma_context_t{}, 0);
        jfc = std::make_shared<RealJfc>(context);
        JfcOptions jfc_options;
        jfc_options.trans_mode = kUrmaTransportModeRm;
        ASSERT_TRUE(jfc->initialize(jfc_options).ok());
        jetty = std::make_shared<RealJetty>(context, jfc);
        JettyOptions options;
        options.trans_mode = kUrmaTransportModeRm;
        options.bind_tp_type_mask = kUrmaTpTypeCtpMask;
        ASSERT_TRUE(jetty->initialize(options).ok());
    }

    void expectRetainedDependencies() {
        std::weak_ptr<RealContext> weak_context = context;
        std::weak_ptr<RealJfc> weak_jfc = jfc;
        jetty.reset();
        jfc.reset();
        context.reset();
        EXPECT_FALSE(weak_context.expired());
        EXPECT_FALSE(weak_jfc.expired());
    }

    std::shared_ptr<RealContext> context;
    std::shared_ptr<RealJfc> jfc;
    std::shared_ptr<RealJetty> jetty;
};

TEST_F(NativeJettyRetirementTest, ReadyDestructorNeverIssuesControlOperations) {
    expectRetainedDependencies();
    EXPECT_EQ(modifies, 0);
    EXPECT_EQ(flushes, 0);
    EXPECT_EQ(deletes, 0);
}

TEST_F(NativeJettyRetirementTest, EmptySoftwareSqWithoutMarkerIsNotAFence) {
    ASSERT_TRUE(jetty->beginError().ok());
    urma_cr_t cr{};
    ASSERT_EQ(urma_flush_jetty(jetty->native(), 1, &cr), 0);
    jetty->markSoftwareSqEmpty();
    EXPECT_FALSE(jetty->markFlushFenced(false).ok());
    EXPECT_FALSE(jetty->reset().ok());
    expectRetainedDependencies();
    EXPECT_EQ(modifies, 1);
    EXPECT_EQ(resets, 0);
    EXPECT_EQ(flushes, 1);
    EXPECT_EQ(deletes, 0);
}

TEST_F(NativeJettyRetirementTest, ProvenRetirementDeletesExactlyOnce) {
    ASSERT_TRUE(jetty->beginError().ok());
    jetty->markSoftwareSqEmpty();
    ASSERT_TRUE(jetty->markFlushFenced(true).ok());
    ASSERT_TRUE(jetty->reset().ok());
    ASSERT_TRUE(jetty->close().ok());
    jetty.reset();
    EXPECT_EQ(resets, 1);
    EXPECT_EQ(deletes, 1);
    std::weak_ptr<RealJfc> weak_jfc = jfc;
    jfc.reset();
    EXPECT_TRUE(weak_jfc.expired());
}

TEST_F(NativeJettyRetirementTest, FailedDeleteIsNotRetriedByDestructor) {
    ASSERT_TRUE(jetty->beginError().ok());
    jetty->markSoftwareSqEmpty();
    ASSERT_TRUE(jetty->markFlushFenced(true).ok());
    ASSERT_TRUE(jetty->reset().ok());
    fail_delete = true;
    EXPECT_FALSE(jetty->close().ok());
    expectRetainedDependencies();
    EXPECT_EQ(resets, 1);
    EXPECT_EQ(deletes, 1);
}

TEST_F(NativeJettyRetirementTest, MarkerWithoutEmptySoftwareSqIsNotAFence) {
    ASSERT_TRUE(jetty->beginError().ok());
    EXPECT_FALSE(jetty->markFlushFenced(true).ok());
    EXPECT_FALSE(jetty->reset().ok());
    expectRetainedDependencies();
    EXPECT_EQ(resets, 0);
    EXPECT_EQ(deletes, 0);
}

TEST_F(NativeJettyRetirementTest, FailedDeletePreservesTerminalFenceForRetry) {
    ASSERT_TRUE(jetty->beginError().ok());
    jetty->markSoftwareSqEmpty();
    ASSERT_TRUE(jetty->markFlushFenced(true).ok());
    ASSERT_TRUE(jetty->reset().ok());
    fail_delete = true;
    EXPECT_FALSE(jetty->close().ok());
    EXPECT_TRUE(jetty->flushFenced());
    ASSERT_TRUE(jetty->reset().ok());
    fail_delete = false;
    ASSERT_TRUE(jetty->close().ok());
    jetty.reset();
    EXPECT_EQ(modifies, 2);
    EXPECT_EQ(resets, 1);
    EXPECT_EQ(deletes, 2);
}
}  // namespace
}  // namespace mooncake::tent::ub
