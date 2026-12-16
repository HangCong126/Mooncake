if(NOT USE_UB)
  return()
endif()

# The existing PooledPlane and JettyLaneService adapt TENT resources to
# the same portable engine as the standalone URMA device. Do not link the
# device itself: its queues and poller would duplicate TENT's resources.
if(USE_UB_RELIABILITY)
  if(NOT TARGET ub_reliability_portable)
    add_subdirectory(ub-reliability)
  endif()
  add_library(tent_ub_portable INTERFACE)
  target_link_libraries(tent_ub_portable INTERFACE ub_reliability_portable)
else()
  set(UB_RELIABILITY_CORE_TARGET tent_ub_portable)
  include(ub-reliability-core/portable.cmake)
endif()

target_include_directories(
  tent_ub_portable
  INTERFACE $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../../../include>)
target_compile_features(tent_ub_portable INTERFACE cxx_std_20)
target_link_libraries(tent_interface INTERFACE ub_reliability_core_headers)

add_library(
  tent_ub_pool STATIC
  admission.cpp
  control_executor.cpp
  jetty_drain_controller.cpp
  jetty_lane_service.cpp
  jetty_refill_coordinator.cpp
  jetty_retire_worker.cpp
  jfc.cpp
  native_budget.cpp
  send_jetty_pool.cpp
  tombstone.cpp)
target_link_libraries(tent_ub_pool PUBLIC tent_ub_portable tent_status)
if(TARGET SpDiag::spdiag_lib)
  target_link_libraries(tent_ub_pool PUBLIC SpDiag::spdiag_lib)
endif()

add_library(
  tent_ub_runtime STATIC
  path_registry.cpp
  pooled_host_api.cpp
  pooled_plane.cpp
  probe_link_manager.cpp
  reliable_path_selection.cpp
  attempt_gate.cpp
  bootstrap.cpp
  buffers.cpp
  cold_resolve_scheduler.cpp
  completion_record.cpp
  context.cpp
  device.cpp
  endpoint.cpp
  endpoint_store.cpp
  identity_import.cpp
  jetty_pool.cpp
  jetty_refill_worker.cpp
  node_target_quota.cpp
  path_load_ledger.cpp
  probe_bootstrap.cpp
  probe_peer_coordinator.cpp
  probe_peer_handshake.cpp
  probe_peer_registry.cpp
  probe_peer_source.cpp
  probe_poster_urma.cpp
  probe_provider_standalone.cpp
  probe_scheduler.cpp
  probe_topology.cpp
  quota.cpp
  rail_monitor.cpp
  sha256.cpp
  target_registry.cpp
  workers.cpp)
target_link_libraries(tent_ub_runtime PUBLIC tent_ub_pool)
if(TARGET mooncake_common)
  target_link_libraries(tent_ub_runtime PRIVATE mooncake_common)
endif()

# Both builds of urma_adapter.cpp include the inline SpDiag instrumentation.
add_library(tent_ub_adapter_deps INTERFACE)
target_link_libraries(
  tent_ub_adapter_deps INTERFACE tent_status ub_reliability_core_headers
                                 Urma::urma)
if(TARGET SpDiag::spdiag_lib)
  target_link_libraries(tent_ub_adapter_deps INTERFACE SpDiag::spdiag_lib)
endif()

add_library(tent_ub_native_adapter STATIC urma_adapter.cpp)
target_link_libraries(tent_ub_native_adapter PUBLIC tent_ub_adapter_deps)
if(URMA_LIBRARY)
  target_compile_definitions(tent_ub_native_adapter
                             PRIVATE TENT_HAS_REAL_URMA=1)
endif()
if(URMA_INCLUDE_DIR)
  add_library(tent_ub_real_urma_syntax OBJECT EXCLUDE_FROM_ALL urma_adapter.cpp)
  target_link_libraries(tent_ub_real_urma_syntax PRIVATE tent_ub_adapter_deps)
  target_compile_definitions(tent_ub_real_urma_syntax
                             PRIVATE TENT_HAS_REAL_URMA=1)
endif()
if(USE_UB_MOCK)
  target_sources(
    tent_ub_native_adapter
    PRIVATE
      ${CMAKE_CURRENT_SOURCE_DIR}/../../../tests/ub_mock/loopback_urma_adapter.cpp
  )
  target_include_directories(
    tent_ub_native_adapter
    PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/../../../tests/ub_mock)
  target_compile_definitions(tent_ub_native_adapter
                             PRIVATE TENT_UB_MOCK_ADAPTER=1)
endif()

add_library(tent_xport_ub STATIC ub_transport.cpp)
target_link_libraries(tent_xport_ub PUBLIC tent_ub_runtime tent_common
                                           tent_ub_native_adapter)
