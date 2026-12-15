if(USE_UB)
  # Native URMA and BONDP behavior belongs to TENT's provider adapter, not
  # the reusable physical pooled-lane library.
  add_library(tent_ub_native_adapter STATIC urma_adapter.cpp)
  target_link_libraries(tent_ub_native_adapter
                        PUBLIC ub_reliability_pool Urma::urma)
  if(URMA_LIBRARY)
    target_compile_definitions(tent_ub_native_adapter
                               PRIVATE TENT_HAS_REAL_URMA=1)
  endif()
  if(URMA_INCLUDE_DIR)
    add_library(tent_ub_real_urma_syntax OBJECT EXCLUDE_FROM_ALL
                urma_adapter.cpp)
    target_link_libraries(tent_ub_real_urma_syntax
                          PRIVATE ub_reliability_pool Urma::urma)
    target_compile_definitions(tent_ub_real_urma_syntax
                               PRIVATE TENT_HAS_REAL_URMA=1)
  endif()
  if(USE_UB_MOCK)
    target_sources(tent_ub_native_adapter PRIVATE
                   ${UB_RELIABILITY_DIR}/tests/support/loopback_urma_adapter.cpp)
    target_include_directories(tent_ub_native_adapter PUBLIC
                               ${UB_RELIABILITY_DIR}/tests/support)
    target_compile_definitions(tent_ub_native_adapter
                               PRIVATE TENT_UB_MOCK_ADAPTER=1)
  endif()

  # TENT runtime contains RC, unpooled and bonding behavior. It owns the
  # provider integration and consumes only the reusable pooled core.
  add_library(tent_ub_runtime STATIC
              admission.cpp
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
              path_registry.cpp
              pooled_plane.cpp
              probe_bootstrap.cpp
              probe_link_manager.cpp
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
  target_link_libraries(tent_ub_runtime
                        PUBLIC ub_reliability_portable ub_reliability_pool)
  if(TARGET mooncake_common)
    target_link_libraries(tent_ub_runtime PRIVATE mooncake_common)
  endif()
  set_target_properties(tent_ub_runtime
                        PROPERTIES POSITION_INDEPENDENT_CODE ON)

  add_library(tent_xport_ub STATIC ub_transport.cpp)
  # The module itself is host-neutral; the TENT host adapter in
  # ub_transport.cpp supplies ControlService/SegmentManager and thus links
  # tent_common here instead of through ub_reliability.
  target_link_libraries(tent_xport_ub PUBLIC tent_ub_runtime tent_common
                                             tent_ub_native_adapter)
endif()
