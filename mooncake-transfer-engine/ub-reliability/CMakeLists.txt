add_library(ub_reliability_headers INTERFACE)
target_include_directories(
  ub_reliability_headers
  INTERFACE $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>)
target_compile_features(ub_reliability_headers INTERFACE cxx_std_20)

# The host-facing contract is a separate, TENT-free target. YLT and SPDK can
# link it without pulling in TENT's RPC, runtime, topology or config types.
add_library(ub_reliability_portable STATIC src/pooled_host_api.cpp)
target_link_libraries(ub_reliability_portable PUBLIC ub_reliability_headers)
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

if(NOT USE_UB)
  return()
endif()

add_library(ub_reliability STATIC
  src/admission.cpp
  src/attempt_gate.cpp
  src/bootstrap.cpp
  src/buffers.cpp
  src/cold_resolve_scheduler.cpp
  src/completion_record.cpp
  src/context.cpp
  src/control_executor.cpp
  src/device.cpp
  src/endpoint.cpp
  src/endpoint_store.cpp
  src/identity_import.cpp
  src/jetty_drain_controller.cpp
  src/jetty_pool.cpp
  src/jetty_refill_coordinator.cpp
  src/jetty_refill_worker.cpp
  src/jetty_retire_worker.cpp
  src/jfc.cpp
  src/native_budget.cpp
  src/node_target_quota.cpp
  src/path_load_ledger.cpp
  src/path_registry.cpp
  src/probe_bootstrap.cpp
  src/probe_link_manager.cpp
  src/probe_peer_coordinator.cpp
  src/probe_peer_handshake.cpp
  src/probe_peer_registry.cpp
  src/probe_peer_source.cpp
  src/probe_poster_urma.cpp
  src/probe_provider_standalone.cpp
  src/probe_scheduler.cpp
  src/probe_topology.cpp
  src/quota.cpp
  src/rail_monitor.cpp
  src/send_jetty_pool.cpp
  src/sha256.cpp
  src/target_registry.cpp
  src/tombstone.cpp
  src/urma_adapter.cpp
  src/workers.cpp
  # TENT host adapter for the portable pooled reliability core. It is built
  # into this library because UbWorkers owns and drives it, while the source
  # lives next to the TENT UB transport it adapts.
  ${CMAKE_CURRENT_SOURCE_DIR}/../tent/src/transport/ub/pooled/tent_pooled_plane.cpp
)
target_include_directories(ub_reliability PRIVATE
  ${CMAKE_CURRENT_SOURCE_DIR}/../tent/src/transport/ub/pooled)
target_link_libraries(ub_reliability
                      PUBLIC ub_reliability_portable tent_common Urma::urma)
set_target_properties(ub_reliability PROPERTIES POSITION_INDEPENDENT_CODE ON)
if(TARGET mooncake_common)
  target_link_libraries(ub_reliability PRIVATE mooncake_common)
endif()

# The real adapter covers both native and BONDP devices. FindUrma.cmake
# supplies the BONDP headers even on build hosts without liburma.
if(URMA_LIBRARY)
  target_compile_definitions(ub_reliability PRIVATE TENT_HAS_REAL_URMA=1)
endif()
if(URMA_INCLUDE_DIR)
  add_library(tent_ub_real_urma_syntax OBJECT EXCLUDE_FROM_ALL
              src/urma_adapter.cpp)
  target_link_libraries(tent_ub_real_urma_syntax
                        PRIVATE ub_reliability_headers tent_common Urma::urma)
  target_compile_definitions(tent_ub_real_urma_syntax
                             PRIVATE TENT_HAS_REAL_URMA=1)
endif()

if(USE_UB_MOCK)
  target_sources(ub_reliability
                 PRIVATE tests/support/loopback_urma_adapter.cpp)
  target_include_directories(ub_reliability PUBLIC
                             ${CMAKE_CURRENT_SOURCE_DIR}/tests/support)
  target_compile_definitions(ub_reliability PRIVATE TENT_UB_MOCK_ADAPTER=1)
  message(WARNING "USE_UB_MOCK is ON: TENT UB includes a test-only "
                  "loopback adapter (MC_TENT_UB_MOCK=1 enables it)")
endif()
