# Included from the project root; source paths remain root-relative.
lemo_module(lemo_master_planning modules/distributed/master/src/planning/physical_stages.cpp
  modules/distributed/master/src/planning/physical_fragment.cpp modules/distributed/master/src/planning/physical_regions.cpp modules/distributed/master/src/planning/physical_rdd.cpp modules/distributed/master/src/planning/physical.cpp
  modules/distributed/master/src/planning/physical_adaptive.cpp modules/distributed/master/src/planning/adaptive_compilation.cpp modules/distributed/master/src/planning/dataset.cpp modules/distributed/master/src/planning/output.cpp modules/distributed/master/src/query/stage_statistics.cpp)
target_link_libraries(lemo_master_planning PUBLIC lemo_plan)
target_include_directories(lemo_master_planning PUBLIC modules/distributed/master/include)
