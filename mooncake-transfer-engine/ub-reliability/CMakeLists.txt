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
