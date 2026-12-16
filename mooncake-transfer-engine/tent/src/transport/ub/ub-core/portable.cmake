# Both hosts build the same C++17 engine. The embedding project chooses the
# archive name so an SDK-free TENT build needs only this directory.
find_package(Threads REQUIRED)
add_library(ub_core_headers INTERFACE)
target_include_directories(ub_core_headers
                           INTERFACE "${CMAKE_CURRENT_LIST_DIR}/include")
target_compile_features(ub_core_headers INTERFACE cxx_std_17)
add_library(
  ${UB_CORE_TARGET} STATIC "${CMAKE_CURRENT_LIST_DIR}/path_router.cpp"
                           "${CMAKE_CURRENT_LIST_DIR}/pooled_host_api.cpp")
target_link_libraries(${UB_CORE_TARGET} PUBLIC ub_core_headers Threads::Threads)
set_target_properties(${UB_CORE_TARGET} PROPERTIES POSITION_INDEPENDENT_CODE ON)
