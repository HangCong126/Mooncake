if(USE_UB)
  add_library(tent_xport_ub STATIC ub_transport.cpp)
  target_link_libraries(tent_xport_ub PUBLIC ub_reliability)
endif()
