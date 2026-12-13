file(GLOB TENT_COMMON_SOURCES CONFIGURE_DEPENDS "*.cpp")
add_library(tent_common OBJECT ${TENT_COMMON_SOURCES})
target_link_libraries(tent_common PUBLIC glog::glog pthread numa tent_interface)
