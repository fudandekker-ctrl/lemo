# Included from the project root; source paths remain root-relative.
lemo_module(lemo_master_planning modules/query/runtime/master/src/planning/physical_stages.cpp
  modules/query/runtime/master/src/planning/physical_fragment.cpp modules/query/runtime/master/src/planning/physical_regions.cpp modules/query/runtime/master/src/planning/physical_rdd.cpp modules/query/runtime/master/src/planning/physical.cpp
  modules/query/runtime/master/src/planning/physical_adaptive.cpp modules/query/runtime/master/src/planning/adaptive_compilation.cpp modules/query/runtime/master/src/planning/dataset.cpp modules/query/runtime/master/src/planning/output.cpp modules/query/runtime/master/src/query/stage_statistics.cpp)
target_link_libraries(lemo_master_planning PUBLIC lemo_plan lemo_master_headers)
target_include_directories(lemo_master_planning PUBLIC modules/query/runtime/master/include)
