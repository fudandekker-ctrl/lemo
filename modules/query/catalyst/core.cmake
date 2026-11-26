# Included from the project root; source paths remain root-relative.
lemo_module(lemo_catalyst modules/query/catalyst/src/identifiers.cpp modules/query/catalyst/src/trees/origin.cpp modules/query/catalyst/src/trees/tree_node.cpp modules/query/catalyst/src/rules/rule_id.cpp
  modules/query/catalyst/src/rules/query_execution_metering.cpp modules/query/catalyst/src/rules/rule_executor_settings.cpp modules/query/catalyst/src/query_planning_tracker.cpp
  modules/query/catalyst/src/analysis/planning_failure.cpp)
target_link_libraries(lemo_catalyst PUBLIC Threads::Threads lemo_planning_heap)
target_link_libraries(lemo_catalyst PUBLIC lemo_sql_configuration PRIVATE lemo_common_headers)
target_include_directories(lemo_catalyst PUBLIC modules/query/catalyst/include)
