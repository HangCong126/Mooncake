add_library(ub_reliability_headers INTERFACE)
target_include_directories(
  ub_reliability_headers
  INTERFACE $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>)
target_compile_features(ub_reliability_headers INTERFACE cxx_std_20)

# The host-facing contract and the Status type are TENT-free. YLT and SPDK can
# link ub_reliability_portable without pulling in TENT's RPC, runtime,
# topology, JSON or config types. TENT keeps mooncake::tent::Status as an alias
# of ub_reliability::Status and tent_common links this target for its
# implementation.
add_library(ub_reliability_portable STATIC
  src/pooled_host_api.cpp
  src/status.cpp)
target_link_libraries(ub_reliability_portable PUBLIC ub_reliability_headers
                                                      glog::glog)
set_target_properties(ub_reliability_portable
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)

if(BUILD_UNIT_TESTS)
  add_executable(ub_reliability_host_api_test
                 tests/pooled_host_api_test.cpp)
  target_link_libraries(ub_reliability_host_api_test
                        PRIVATE ub_reliability_portable)
  add_test(NAME ub_reliability_host_api_test
           COMMAND ub_reliability_host_api_test)
endif()

# Pooled send-lane implementation: Jetty pool lease, shared-JFC credit ledger,
# post-right claim and provider-verifiable async drain. The native URMA
# adapter, including BONDP handling, is compiled only by the TENT transport.
# This target does not link tent_common or Urma::urma. Its headers consume the
# provider-neutral adapter contract (ub_reliability/provider_adapter.h); TENT's
# bonding policy extension lives only in the legacy ub_reliability/urma_adapter.h
# compatibility header and is not part of this target's include closure.
add_library(ub_reliability_pool STATIC
  src/control_executor.cpp
  src/jetty_drain_controller.cpp
  src/jetty_lane_service.cpp
  src/jetty_refill_coordinator.cpp
  src/jetty_retire_worker.cpp
  src/jfc.cpp
  src/native_budget.cpp
  src/send_jetty_pool.cpp
  src/tombstone.cpp)
target_link_libraries(ub_reliability_pool
                      PUBLIC ub_reliability_portable glog::glog)
if(TARGET SpDiag::spdiag_lib)
  target_link_libraries(ub_reliability_pool PUBLIC SpDiag::spdiag_lib)
endif()
set_target_properties(ub_reliability_pool
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)

if(USE_UB)
# Non-bonding pooled data-plane components. Keep this as an object library
# while UbWorkers still owns the mixed legacy/pooled scheduling entry point:
# its objects are compiled independently of TENT and then included in the
# TENT runtime without creating a static-library link cycle.
add_library(ub_reliability_pooled_runtime OBJECT
  src/path_registry.cpp
  src/pooled_plane.cpp
  src/probe_link_manager.cpp
  src/reliable_path_selection.cpp)
target_link_libraries(ub_reliability_pooled_runtime
                      PUBLIC ub_reliability_pool)
if(TARGET mooncake_common)
  target_link_libraries(ub_reliability_pooled_runtime
                        PRIVATE mooncake_common)
endif()
set_target_properties(ub_reliability_pooled_runtime
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)

# Complete reliable_dev runtime. The remaining sources still live in the
# historical TENT directory while RC/unpooled and pooled entry points share
# Device/Workers. They compile and link here without a TENT target or native
# BONDP adapter; TENT supplies its native adapter at its transport boundary.
set(UB_RELIABILITY_LEGACY_SOURCE_DIR
    "${CMAKE_CURRENT_SOURCE_DIR}/../tent/src/transport/ub")
add_library(ub_reliability_device STATIC
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/admission.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/attempt_gate.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/bootstrap.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/buffers.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/cold_resolve_scheduler.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/completion_record.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/context.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/device.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/endpoint.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/endpoint_store.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/identity_import.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/jetty_pool.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/jetty_refill_worker.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/node_target_quota.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/path_load_ledger.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/probe_bootstrap.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/probe_peer_coordinator.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/probe_peer_handshake.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/probe_peer_registry.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/probe_peer_source.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/probe_poster_urma.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/probe_provider_standalone.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/probe_scheduler.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/probe_topology.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/quota.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/rail_monitor.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/sha256.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/target_registry.cpp
  ${UB_RELIABILITY_LEGACY_SOURCE_DIR}/workers.cpp)
target_link_libraries(ub_reliability_device
                      PUBLIC ub_reliability_pooled_runtime ub_reliability_pool)
if(TARGET mooncake_common)
  target_link_libraries(ub_reliability_device PRIVATE mooncake_common)
endif()
set_target_properties(ub_reliability_device
                      PROPERTIES POSITION_INDEPENDENT_CODE ON)

if(BUILD_UNIT_TESTS)
  add_executable(ub_reliability_device_link_test
                 tests/device_link_test.cpp)
  target_link_libraries(ub_reliability_device_link_test
                        PRIVATE ub_reliability_device)
  add_test(NAME ub_reliability_device_link_test
           COMMAND ub_reliability_device_link_test)
endif()
endif() # USE_UB
