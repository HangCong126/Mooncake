# Entry point for -DCMAKE_PROJECT_mooncake_INCLUDE=<this file>. Only adds
# targets. The stock loader and all existing transport targets are unchanged.
if(CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
  if(BUILD_UNIT_TESTS)
    enable_testing()
  endif()
  add_subdirectory(
    mooncake-transfer-engine/tent/src/transport/ub/ub-reliability)
endif()
