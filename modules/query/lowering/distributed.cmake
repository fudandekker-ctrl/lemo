# Existing AQE candidate/statistics implementations remain with runtime for now.
lemo_module(lemo_master_planning modules/query/runtime/master/src/planning/physical_adaptive.cpp
  modules/query/runtime/master/src/planning/dataset.cpp modules/query/runtime/master/src/query/stage_statistics.cpp)
target_link_libraries(lemo_master_planning PUBLIC lemo_compilation_contracts lemo_master_headers)
target_include_directories(lemo_master_planning PUBLIC modules/query/runtime/master/include)
