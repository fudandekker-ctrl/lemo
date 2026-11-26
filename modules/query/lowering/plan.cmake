# Included from the project root; source paths remain root-relative.
lemo_module(lemo_plan modules/query/plan/src/source_inputs.cpp modules/query/plan/src/plan.cpp modules/query/plan/src/plan_codec.cpp modules/query/plan/src/typed_execution.cpp
  modules/query/plan/src/physical_nodes.cpp modules/query/plan/src/physical_plan.cpp modules/query/plan/src/physical_estimates.cpp modules/query/plan/src/physical_properties.cpp modules/query/plan/src/physical_rdd.cpp
  modules/query/plan/src/physical_reuse.cpp modules/query/plan/src/physical_optimization.cpp)
target_link_libraries(lemo_plan PUBLIC lemo_query_plan lemo_protocol)
target_link_libraries(lemo_plan PUBLIC lemo_duckdb_types)
target_link_libraries(lemo_plan PRIVATE lemo_storage_base)
