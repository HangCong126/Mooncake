file(GLOB TENT_COMMON_SOURCES CONFIGURE_DEPENDS "*.cpp")
add_library(tent_common OBJECT ${TENT_COMMON_SOURCES})
# Status is implemented by the shared ub_reliability module
# (ub_reliability::Status, aliased as mooncake::tent::Status), so tent_common
# no longer compiles its own status.cpp.
target_link_libraries(tent_common PUBLIC glog::glog pthread numa tent_interface
                                         ub_reliability_portable)
