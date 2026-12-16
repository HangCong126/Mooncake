# The UB device can use Status without pulling in the rest of tent_common.
add_library(tent_status STATIC status.cpp)
target_include_directories(
  tent_status
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../../include>)
target_compile_features(tent_status PUBLIC cxx_std_20)
target_link_libraries(tent_status PUBLIC glog::glog)

file(GLOB TENT_COMMON_SOURCES CONFIGURE_DEPENDS "*.cpp")
list(REMOVE_ITEM TENT_COMMON_SOURCES "${CMAKE_CURRENT_SOURCE_DIR}/status.cpp")
add_library(tent_common OBJECT ${TENT_COMMON_SOURCES})
target_link_libraries(tent_common PUBLIC tent_status pthread numa
                                         tent_interface)
