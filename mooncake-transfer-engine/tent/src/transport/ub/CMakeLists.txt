if(USE_UB)
  add_library(tent_xport_ub STATIC ub_transport.cpp)
  # The module itself is host-neutral; the TENT host adapter in
  # ub_transport.cpp supplies ControlService/SegmentManager and thus links
  # tent_common here instead of through ub_reliability.
  target_link_libraries(tent_xport_ub PUBLIC ub_reliability tent_common)
endif()
