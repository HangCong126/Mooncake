if(USE_UB)
  file(GLOB TENT_UB_SOURCES CONFIGURE_DEPENDS "*.cpp")
  set(TENT_UB_ADAPTER "${CMAKE_CURRENT_SOURCE_DIR}/ub_transport.cpp")
  list(REMOVE_ITEM TENT_UB_SOURCES "${TENT_UB_ADAPTER}")
  add_library(ub_reliability STATIC ${TENT_UB_SOURCES})
  target_link_libraries(ub_reliability PUBLIC tent_common Urma::urma)
  if(TARGET mooncake_common)
    target_link_libraries(ub_reliability PRIVATE mooncake_common)
  endif()

  add_library(tent_xport_ub STATIC "${TENT_UB_ADAPTER}")
  target_link_libraries(tent_xport_ub PUBLIC ub_reliability)
  if(URMA_LIBRARY)
    target_compile_definitions(ub_reliability PRIVATE TENT_HAS_REAL_URMA=1)
  endif()
  # BONDP bonding control is always compiled: FindUrma.cmake requires the
  # bonding headers (urma_ubagg.h) for every USE_UB build and puts them on
  # Urma::urma's include path, so there is no physical-only or not-built
  # variant to select. A native bonding device therefore always gets its
  # bonding mode set through urma_user_ctl(SET_BONDING_MODE) and joins the
  # extended bondp_jfs_wr_t work request path.
  # TENT_HAS_REAL_URMA is only defined when the real liburma is found, so the
  # RealUrmaAdapter class is normally never parsed and a broken edit can hide
  # behind the stub. Parsing it needs headers only, and the fetched UMDK tree
  # always provides those: keep an on-demand target that compiles the real
  # provider code without linking it. EXCLUDE_FROM_ALL keeps the default build
  # unchanged; CI builds this target by name.
  if(URMA_INCLUDE_DIR)
    add_library(tent_ub_real_urma_syntax OBJECT EXCLUDE_FROM_ALL
                "${CMAKE_CURRENT_SOURCE_DIR}/urma_adapter.cpp")
    target_link_libraries(tent_ub_real_urma_syntax PRIVATE tent_common
                                                          Urma::urma)
    target_compile_definitions(tent_ub_real_urma_syntax
                               PRIVATE TENT_HAS_REAL_URMA=1)
  endif()
  # Test-only loopback adapter. Its source lives under tests/ and is linked in
  # only when USE_UB_MOCK=ON, so normal builds are unchanged.
  if(USE_UB_MOCK)
    set(TENT_UB_MOCK_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../../../tests/ub_mock)
    target_sources(ub_reliability
                   PRIVATE ${TENT_UB_MOCK_DIR}/loopback_urma_adapter.cpp)
    target_include_directories(ub_reliability PUBLIC ${TENT_UB_MOCK_DIR})
    target_compile_definitions(ub_reliability PRIVATE TENT_UB_MOCK_ADAPTER=1)
    message(WARNING "USE_UB_MOCK is ON: TENT UB includes a test-only "
                    "loopback adapter (MC_TENT_UB_MOCK=1 enables it)")
  endif()
endif()
