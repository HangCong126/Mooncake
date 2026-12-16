add_library(ub_reliability_tent STATIC adapter.cpp)
target_compile_features(ub_reliability_tent PUBLIC cxx_std_20)
target_include_directories(ub_reliability_tent
                           PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(ub_reliability_tent PUBLIC ub_reliability_device
                                                 tent_xport_ub)
if(BUILD_UNIT_TESTS)
  add_executable(ub_reliability_tent_test adapter_test.cpp
                                          ../tests/fake_urma.cpp)
  target_link_libraries(
    ub_reliability_tent_test PRIVATE ub_reliability_tent gtest gtest_main
                                     tent_link_group)
  add_test(NAME ub_reliability_tent_test COMMAND ub_reliability_tent_test)
  set_tests_properties(ub_reliability_tent_test PROPERTIES TIMEOUT 30)
endif()
