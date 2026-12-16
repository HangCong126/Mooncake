# External host API. No TENT target consumes these compatibility names.
add_library(ub_reliability_headers INTERFACE)
target_include_directories(
  ub_reliability_headers
  INTERFACE $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
            $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../../../../include>)
target_compile_features(ub_reliability_headers INTERFACE cxx_std_20)

add_library(ub_reliability_portable INTERFACE)
target_link_libraries(ub_reliability_portable INTERFACE ub_reliability_headers
                                                        tent_ub_portable)
add_library(ub_reliability_pool INTERFACE)
target_link_libraries(ub_reliability_pool INTERFACE ub_reliability_headers
                                                    tent_ub_pool)
add_library(ub_reliability_device INTERFACE)
target_link_libraries(ub_reliability_device INTERFACE ub_reliability_headers
                                                      tent_ub_runtime)
add_library(ub_reliability_pooled_runtime ALIAS ub_reliability_device)

if(BUILD_UNIT_TESTS)
  add_executable(ub_reliability_host_api_test tests/pooled_host_api_test.cpp)
  target_link_libraries(ub_reliability_host_api_test
                        PRIVATE ub_reliability_portable)
  add_test(NAME ub_reliability_host_api_test
           COMMAND ub_reliability_host_api_test)

  add_executable(ub_reliability_device_link_test tests/device_link_test.cpp)
  target_link_libraries(ub_reliability_device_link_test
                        PRIVATE ub_reliability_device)
  add_test(NAME ub_reliability_device_link_test
           COMMAND ub_reliability_device_link_test)
endif()
