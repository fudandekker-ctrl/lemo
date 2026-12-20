# Included from the project root; source paths remain root-relative.
lemo_module(lemo_catalyst_ingress modules/query/native_planning/src/catalyst_ingress/catalyst_query.cpp
  modules/query/native_planning/src/catalyst_ingress/catalyst_query_blocks.cpp
  modules/query/native_planning/src/catalyst_ingress/catalyst_query_inputs.cpp
  modules/query/native_planning/src/catalyst_ingress/catalyst_query_analytics.cpp
  modules/query/native_planning/src/catalyst_ingress/catalyst_query_scalar.cpp
  modules/query/native_planning/src/catalyst_ingress/catalyst_window_keys.cpp
  modules/query/native_planning/src/catalyst_ingress/catalyst_read_checks.cpp
  modules/query/native_planning/src/catalyst_ingress/catalyst_grouping_sets.cpp modules/query/native_planning/src/catalyst_ingress/catalyst_analyzer_read.cpp modules/query/native_planning/src/catalyst_ingress/fixed_scan.cpp modules/query/native_planning/src/catalyst_ingress/catalyst_analyzer_settings.cpp modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_read.cpp modules/query/native_planning/src/catalyst_ingress/catalyst_optimizer_settings.cpp modules/query/native_planning/src/catalyst_ingress/fixed_input.cpp)
target_link_libraries(lemo_catalyst_ingress PUBLIC lemo_catalyst_analysis lemo_catalyst_duckdb lemo_query_plan lemo_native_source lemo_sql_configuration lemo_configuration PRIVATE lemo_catalyst_optimizer)
