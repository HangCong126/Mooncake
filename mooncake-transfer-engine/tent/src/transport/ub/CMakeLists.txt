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

  # Preserve the existing TENT target name for consumers. The runtime itself
  # now lives in ub_reliability_device; only the TENT provider stays here.
  add_library(tent_ub_runtime INTERFACE)
  target_link_libraries(tent_ub_runtime INTERFACE ub_reliability_device)

  add_library(tent_xport_ub STATIC ub_transport.cpp)
  # The module itself is host-neutral; the TENT host adapter in
  # ub_transport.cpp supplies ControlService/SegmentManager and thus links
  # tent_common here instead of through ub_reliability.
  target_link_libraries(tent_xport_ub PUBLIC tent_ub_runtime tent_common
                                             tent_ub_native_adapter)
endif()
