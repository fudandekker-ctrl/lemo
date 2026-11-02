# Exactly one boundary layer, plus owner and optional scenario labels.
# Costs live in TestResources.cmake and never follow layer changes.
function(cspark_label_tests label)
  foreach(name IN LISTS ARGN)
    if(TEST ${name})
      set_property(TEST ${name} APPEND PROPERTY LABELS ${label})
    endif()
  endforeach()
endfunction()
cspark_label_tests(ut
  worker_input_budget
  catalog catalog_gc console_diagnostics dataset executor
  immutable_file native_physical_contract native_plan native_query_contract
  partition_rows pg_adapter result_batch result_stream stage_statistics
  task_protocol
)
cspark_label_tests(it
  native_physical_reuse native_physical_adaptive
  native_physical_optimizations
  worker_input_binding worker_output_contract worker_shuffle_contract
  catalog_service cluster_membership_gc cluster_membership_scale cluster_registry cluster_service
  consumption hdfs_bridge hdfs_transport iceberg_scan iceberg_store
  internal_transaction master_control membership_wire metadata_runtime native_analysis
  native_analysis_network native_fragment_codec native_fragment_network native_insert_contract native_physical_pipeline
  native_source_layout native_window_group_limit network_cluster network_concurrent_recovery network_lifecycle
  partitioned_output partitioned_output_types pg_custom_scan pg_gateway plan_service
  result_cursor s3_scan s3_write scheduler_retry scheduler_scale
  shuffle_materialization transport_depot_churn transport_depot_cross_process transport_endpoint_reuse transport_rpc
  typed_execution worker_execution worker_node worker_resources
)
cspark_label_tests(e2e
  pg_native_query_scalars pg_native_query_joins pg_native_query_scopes pg_native_query_windows pg_native_query_aggregates
  pg_native_query_grouping_sets pg_native_query_counts pg_native_query_aggregate_execution
  pg_native_query_range pg_native_query_parameters pg_native_query_types
  pg_native_query_join_keys pg_native_query_join_trees pg_native_query_set_operations
  pg_native_query_ordering pg_native_query_protocol pg_native_query_window_values
  pg_resident_windows pg_resident_relations pg_resident_values pg_resident_aqe
  pg_resident_protocol
  console_resident external_catalog pg_aggregate_demand pg_boolean_exists pg_calendar_expression
  pg_comparison_exists pg_compound_exists pg_conditional_decimal_avg pg_domain_adoption pg_expression_exists
  pg_extension_assessment pg_fractional_ranking pg_internal pg_lag_lead pg_lazy_offset
  pg_native_analyzer pg_native_default pg_native_generators pg_native_insert pg_native_lifecycle
  pg_native_query pg_native_relations pg_native_set_scope pg_native_sql_udf pg_native_subqueries
  pg_native_values pg_native_with_ties pg_network_frontend pg_quantified_subquery pg_resident
  pg_resident_blob pg_resident_catalog pg_resident_integer_types pg_resident_temporal pg_resident_timestamp
  pg_resident_uuid pg_sql_udf pg_window_frames pg_window_initialization pg_window_prefix
  pg_window_values
)
cspark_label_tests(engineering
  module_boundaries
)
cspark_label_tests(master
  pg_native_query_scalars pg_native_query_joins pg_native_query_scopes pg_native_query_windows pg_native_query_aggregates
  pg_native_query_grouping_sets pg_native_query_counts pg_native_query_aggregate_execution
  pg_native_query_range pg_native_query_parameters pg_native_query_types
  pg_native_query_join_keys pg_native_query_join_trees pg_native_query_set_operations
  pg_native_query_ordering pg_native_query_protocol pg_native_query_window_values
  pg_resident_windows pg_resident_relations pg_resident_values pg_resident_aqe
  pg_resident_protocol
  cluster_membership_gc cluster_membership_scale cluster_registry cluster_service consumption
  dataset master_control membership_wire native_analysis_network native_insert_contract
  network_cluster network_concurrent_recovery network_lifecycle pg_aggregate_demand pg_boolean_exists
  pg_calendar_expression pg_comparison_exists pg_compound_exists pg_conditional_decimal_avg pg_domain_adoption
  pg_expression_exists pg_extension_assessment pg_fractional_ranking pg_lag_lead pg_lazy_offset
  pg_native_analyzer pg_native_default pg_native_generators pg_native_insert pg_native_lifecycle
  pg_native_query pg_native_relations pg_native_set_scope pg_native_sql_udf pg_native_subqueries
  pg_native_values pg_native_with_ties pg_network_frontend pg_quantified_subquery pg_sql_udf
  pg_window_frames pg_window_initialization pg_window_prefix pg_window_values plan_service
  result_cursor scheduler_retry scheduler_scale stage_statistics
)
cspark_label_tests(worker
  pg_native_query_scalars pg_native_query_joins pg_native_query_scopes pg_native_query_windows pg_native_query_aggregates
  pg_native_query_grouping_sets pg_native_query_counts pg_native_query_aggregate_execution
  pg_native_query_range pg_native_query_parameters pg_native_query_types
  pg_native_query_join_keys pg_native_query_join_trees pg_native_query_set_operations
  pg_native_query_ordering pg_native_query_protocol pg_native_query_window_values
  pg_resident_windows pg_resident_relations pg_resident_values pg_resident_aqe
  pg_resident_protocol
  worker_input_budget worker_input_binding worker_output_contract worker_shuffle_contract
  executor native_fragment_network native_plan network_cluster network_concurrent_recovery
  network_lifecycle partition_rows partitioned_output partitioned_output_types pg_aggregate_demand
  pg_boolean_exists pg_calendar_expression pg_comparison_exists pg_compound_exists pg_conditional_decimal_avg
  pg_domain_adoption pg_expression_exists pg_extension_assessment pg_fractional_ranking pg_lag_lead
  pg_lazy_offset pg_native_analyzer pg_native_default pg_native_generators pg_native_insert
  pg_native_lifecycle pg_native_set_scope pg_native_sql_udf pg_native_with_ties pg_network_frontend
  pg_quantified_subquery pg_sql_udf pg_window_frames pg_window_initialization pg_window_prefix
  pg_window_values scheduler_retry shuffle_materialization task_protocol typed_execution
  worker_execution worker_node worker_resources
)
cspark_label_tests(frontend
  pg_native_query_scalars pg_native_query_joins pg_native_query_scopes pg_native_query_windows pg_native_query_aggregates
  pg_native_query_grouping_sets pg_native_query_counts pg_native_query_aggregate_execution
  pg_native_query_range pg_native_query_parameters pg_native_query_types
  pg_native_query_join_keys pg_native_query_join_trees pg_native_query_set_operations
  pg_native_query_ordering pg_native_query_protocol pg_native_query_window_values
  pg_resident_windows pg_resident_relations pg_resident_values pg_resident_aqe
  pg_resident_protocol
  console_resident native_analysis_network pg_adapter pg_aggregate_demand pg_boolean_exists
  pg_calendar_expression pg_comparison_exists pg_compound_exists pg_conditional_decimal_avg pg_custom_scan
  pg_domain_adoption pg_expression_exists pg_extension_assessment pg_fractional_ranking pg_gateway
  pg_internal pg_lag_lead pg_lazy_offset pg_native_analyzer pg_native_default
  pg_native_generators pg_native_insert pg_native_lifecycle pg_native_query pg_native_relations
  pg_native_set_scope pg_native_sql_udf pg_native_subqueries pg_native_values pg_native_with_ties
  pg_network_frontend pg_quantified_subquery pg_resident pg_resident_blob pg_resident_catalog
  pg_resident_integer_types pg_resident_temporal pg_resident_timestamp pg_resident_uuid pg_sql_udf
  pg_window_frames pg_window_initialization pg_window_prefix pg_window_values
)
cspark_label_tests(table
  catalog catalog_gc catalog_service external_catalog iceberg_scan
  iceberg_store internal_transaction metadata_runtime native_insert_contract pg_internal
  pg_native_insert pg_resident_catalog
)
cspark_label_tests(storage
  hdfs_bridge hdfs_transport iceberg_scan iceberg_store immutable_file
  metadata_runtime s3_scan s3_write
)
cspark_label_tests(plan
  pg_native_query_scalars pg_native_query_joins pg_native_query_scopes pg_native_query_windows pg_native_query_aggregates
  pg_native_query_grouping_sets pg_native_query_counts pg_native_query_aggregate_execution
  pg_native_query_range pg_native_query_parameters pg_native_query_types
  pg_native_query_join_keys pg_native_query_join_trees pg_native_query_set_operations
  pg_native_query_ordering pg_native_query_protocol pg_native_query_window_values
  pg_resident_windows pg_resident_relations pg_resident_values pg_resident_aqe
  native_physical_reuse native_physical_adaptive
  native_physical_optimizations
  dataset native_analysis native_analysis_network native_fragment_codec
  native_fragment_network native_insert_contract native_physical_contract native_physical_pipeline native_plan
  native_query_contract native_source_layout native_window_group_limit pg_aggregate_demand pg_boolean_exists
  pg_calendar_expression pg_comparison_exists pg_compound_exists pg_conditional_decimal_avg pg_domain_adoption
  pg_expression_exists pg_extension_assessment pg_fractional_ranking pg_lag_lead pg_lazy_offset
  pg_native_analyzer pg_native_default pg_native_generators pg_native_insert pg_native_lifecycle
  pg_native_query pg_native_relations pg_native_set_scope pg_native_sql_udf pg_native_subqueries
  pg_native_values pg_native_with_ties pg_network_frontend pg_quantified_subquery pg_sql_udf
  pg_window_frames pg_window_initialization pg_window_prefix pg_window_values task_protocol
  typed_execution
)
cspark_label_tests(protocol
  pg_native_query_scalars pg_native_query_joins pg_native_query_scopes pg_native_query_windows pg_native_query_aggregates
  pg_native_query_grouping_sets pg_native_query_counts pg_native_query_aggregate_execution
  pg_native_query_range pg_native_query_parameters pg_native_query_types
  pg_native_query_join_keys pg_native_query_join_trees pg_native_query_set_operations
  pg_native_query_ordering pg_native_query_protocol pg_native_query_window_values
  pg_resident_windows pg_resident_relations pg_resident_values pg_resident_aqe
  pg_resident_protocol
  membership_wire native_analysis_network pg_adapter pg_aggregate_demand pg_boolean_exists
  pg_calendar_expression pg_comparison_exists pg_compound_exists pg_conditional_decimal_avg pg_domain_adoption
  pg_expression_exists pg_extension_assessment pg_fractional_ranking pg_gateway pg_lag_lead
  pg_lazy_offset pg_native_analyzer pg_native_default pg_native_generators pg_native_insert
  pg_native_lifecycle pg_native_query pg_native_relations pg_native_set_scope pg_native_sql_udf
  pg_native_subqueries pg_native_values pg_native_with_ties pg_network_frontend pg_quantified_subquery
  pg_sql_udf pg_window_frames pg_window_initialization pg_window_prefix pg_window_values
  result_batch result_stream task_protocol transport_depot_churn transport_depot_cross_process
  transport_endpoint_reuse transport_rpc
)
cspark_label_tests(console
  console_diagnostics console_resident
)
cspark_label_tests(tooling
  module_boundaries
)
cspark_label_tests(recovery
  network_cluster network_concurrent_recovery scheduler_retry
)
cspark_label_tests(capacity
  cluster_membership_gc cluster_membership_scale scheduler_scale
)
cspark_label_tests(interop
  external_catalog hdfs_bridge iceberg_scan iceberg_store metadata_runtime
  s3_scan s3_write
)
include("${CMAKE_CURRENT_LIST_DIR}/TestResources.cmake")
get_property(registered_tests DIRECTORY PROPERTY TESTS)
set(CSPARK_TEST_PARALLEL_JOBS 8 CACHE STRING "Test runner resource slots; independent of build jobs")
if(NOT CSPARK_TEST_PARALLEL_JOBS MATCHES "^[1-9][0-9]*$")
  message(FATAL_ERROR "CSPARK_TEST_PARALLEL_JOBS must be positive")
endif()
foreach(name IN LISTS registered_tests)
  get_property(labels TEST ${name} PROPERTY LABELS)
  set(layer_count 0)
  set(area_count 0)
  set(cost_count 0)
  foreach(label IN LISTS labels)
    if(label MATCHES "^(ut|it|e2e|engineering)$")
      math(EXPR layer_count "${layer_count} + 1")
    elseif(label MATCHES "^(master|worker|frontend|table|storage|plan|protocol|console|tooling)$")
      math(EXPR area_count "${area_count} + 1")
    elseif(label MATCHES "^resource_(1|2|4)$")
      math(EXPR cost_count "${cost_count} + 1")
      set(slots ${CMAKE_MATCH_1})
    endif()
  endforeach()
  if(NOT layer_count EQUAL 1 OR area_count EQUAL 0 OR NOT cost_count EQUAL 1)
    message(FATAL_ERROR "Test ${name} needs exactly one layer, an owner and one resource class")
  endif()
  if(slots GREATER CSPARK_TEST_PARALLEL_JOBS)
    set(slots ${CSPARK_TEST_PARALLEL_JOBS})
  endif()
  set_property(TEST ${name} PROPERTY PROCESSORS ${slots})
endforeach()
