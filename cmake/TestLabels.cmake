# One cost/fixture tier and one or more affected areas for every registered test.
# Optional tests are labelled only when registered; unknown tests fail configure.
function(cspark_label_tests label)
  foreach(name IN LISTS ARGN)
    if(TEST ${name})
      set_property(TEST ${name} APPEND PROPERTY LABELS ${label})
    endif()
  endforeach()
endfunction()
cspark_label_tests(core
  native_query_contract
  partitioned_output_types
  partition_rows
  transport_rpc transport_endpoint_reuse transport_depot_churn transport_depot_cross_process
  internal_transaction module_boundaries worker_node worker_local_plan master_control cluster_registry cluster_membership_scale
  catalog_gc immutable_file console_diagnostics catalog_service catalog native_insert_contract
  stage_statistics dataset result_batch result_stream pg_gateway
  pg_adapter consumption result_cursor plan_service typed_execution  executor
  native_join_policy native_plan native_fragment native_analysis native_adaptive native_raw_query native_source_layout task_protocol local_plan)
cspark_label_tests(integration
  native_adaptive_network native_adaptive_skew_network
  native_join_cli native_join_network native_auto_join_network native_range_sort_network
  native_scan_cli native_scan_network
  pg_native_query pg_native_values pg_native_relations pg_native_subqueries pg_native_generators
  native_fragment_network native_extended_network native_analysis_network native_raw_query_network native_subquery_network native_table_output_network native_generator_network
  partitioned_output
  shuffle_materialization
  membership_wire
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_native_sql_udf pg_native_with_ties pg_native_lifecycle pg_native_analyzer pg_native_set_scope pg_native_default pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  scheduler_scale
   pg_internal pg_native_insert worker_resources hdfs_transport  console_resident
  pg_resident_catalog pg_resident pg_resident_uuid pg_resident_blob pg_resident_timestamp pg_resident_temporal pg_resident_integer_types cluster_service
    s3_write
  pg_custom_scan  scheduler_retry
   network_lifecycle network_dag_recovery cluster_membership_gc)
cspark_label_tests(system
  external_catalog hdfs_bridge    s3_scan iceberg_scan
  network_cluster
  )
cspark_label_tests(master
  native_insert_contract
  pg_native_insert native_table_output_network native_raw_query_network
  native_analysis_network
  membership_wire
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_native_sql_udf pg_native_with_ties pg_native_lifecycle pg_native_analyzer pg_native_set_scope pg_native_default pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
       master_control cluster_registry cluster_membership_scale cluster_membership_gc stage_statistics dataset
  scheduler_scale cluster_service consumption result_cursor plan_service scheduler_retry
    network_cluster network_lifecycle
  network_dag_recovery
  )
cspark_label_tests(worker
  pg_native_insert native_table_output_network native_raw_query_network
  native_fragment_network native_raw_query_network
  partitioned_output
  partitioned_output_types
  partition_rows
  shuffle_materialization
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_native_sql_udf pg_native_with_ties pg_native_lifecycle pg_native_analyzer pg_native_set_scope pg_native_default pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
      worker_node worker_local_plan worker_resources  typed_execution executor native_plan
  task_protocol local_plan scheduler_retry
   network_cluster network_lifecycle network_dag_recovery
  )
cspark_label_tests(frontend
  native_analysis_network
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_native_sql_udf pg_native_with_ties pg_native_lifecycle pg_native_analyzer pg_native_set_scope pg_native_default pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  pg_internal pg_native_insert pg_gateway pg_adapter pg_custom_scan
  pg_resident pg_resident_uuid pg_resident_blob pg_resident_timestamp pg_resident_temporal pg_resident_integer_types pg_resident_catalog
  console_resident   )
cspark_label_tests(table
  pg_native_insert native_table_output_network native_raw_query_network
      internal_transaction  pg_internal external_catalog catalog_gc catalog_service catalog native_insert_contract
    iceberg_scan
  pg_resident_catalog )
cspark_label_tests(storage
   immutable_file hdfs_transport hdfs_bridge s3_write  s3_scan
  iceberg_scan    )
cspark_label_tests(plan
  native_query_contract
  native_insert_contract
  pg_native_insert native_table_output_network native_raw_query_network
  native_adaptive native_fragment native_fragment_network native_analysis native_analysis_network native_raw_query native_source_layout native_raw_query_network
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_native_sql_udf pg_native_with_ties pg_native_lifecycle pg_native_analyzer pg_native_set_scope pg_native_default pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
       dataset   typed_execution native_plan task_protocol local_plan
   )
cspark_label_tests(protocol
  pg_native_insert native_table_output_network native_raw_query_network
  native_analysis_network
  membership_wire
  transport_rpc transport_endpoint_reuse transport_depot_churn transport_depot_cross_process
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_native_sql_udf pg_native_with_ties pg_native_lifecycle pg_native_analyzer pg_native_set_scope pg_native_default pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  task_protocol local_plan result_batch result_stream pg_gateway pg_adapter)
cspark_label_tests(console console_diagnostics console_resident)
cspark_label_tests(tooling module_boundaries)
cspark_label_tests(recovery
  scheduler_retry network_dag_recovery
  network_cluster
   )
cspark_label_tests(frontend pg_native_query pg_native_values pg_native_relations pg_native_subqueries)
cspark_label_tests(master pg_native_query pg_native_values pg_native_relations pg_native_subqueries)
cspark_label_tests(plan pg_native_query pg_native_values pg_native_relations pg_native_subqueries)
cspark_label_tests(protocol pg_native_query pg_native_values pg_native_relations pg_native_subqueries)
cspark_label_tests(master native_subquery_network)
cspark_label_tests(worker native_subquery_network)
cspark_label_tests(plan native_subquery_network)
cspark_label_tests(protocol native_subquery_network)
cspark_label_tests(frontend pg_native_generators)
cspark_label_tests(master pg_native_generators native_generator_network)
cspark_label_tests(worker pg_native_generators native_generator_network)
cspark_label_tests(plan pg_native_generators native_generator_network)
cspark_label_tests(protocol pg_native_generators native_generator_network)
cspark_label_tests(master native_scan_cli native_scan_network)
cspark_label_tests(plan native_scan_cli native_scan_network)
cspark_label_tests(table native_scan_cli native_scan_network)
cspark_label_tests(worker native_scan_network)
cspark_label_tests(protocol native_scan_network)
cspark_label_tests(master native_join_cli native_join_network native_auto_join_network native_range_sort_network)
cspark_label_tests(worker native_join_cli native_join_network native_auto_join_network native_range_sort_network)
cspark_label_tests(plan native_join_cli native_join_network native_auto_join_network native_range_sort_network)
cspark_label_tests(protocol native_join_cli native_join_network native_auto_join_network native_range_sort_network)
cspark_label_tests(master native_adaptive_network native_adaptive_skew_network)
cspark_label_tests(worker native_adaptive_network native_adaptive_skew_network)
cspark_label_tests(plan native_adaptive_network native_adaptive_skew_network)
cspark_label_tests(protocol native_adaptive_network native_adaptive_skew_network)
cspark_label_tests(master native_join_policy)
cspark_label_tests(plan native_join_policy)
cspark_label_tests(master native_extended_network)
cspark_label_tests(worker native_extended_network)
cspark_label_tests(plan native_extended_network)
cspark_label_tests(protocol native_extended_network)
cspark_label_tests(recovery native_extended_network)
include("${CMAKE_CURRENT_LIST_DIR}/TestResources.cmake")
get_property(registered_tests DIRECTORY PROPERTY TESTS)
set(CSPARK_TEST_PARALLEL_JOBS 8 CACHE STRING "Test runner resource slots; independent of build jobs")
if(NOT CSPARK_TEST_PARALLEL_JOBS MATCHES "^[1-9][0-9]*$")
  message(FATAL_ERROR "CSPARK_TEST_PARALLEL_JOBS must be positive")
endif()
foreach(name IN LISTS registered_tests)
  get_property(labels TEST ${name} PROPERTY LABELS)
  set(tier_count 0)
  set(area_count 0)
  foreach(label IN LISTS labels)
    if(label MATCHES "^(core|integration|system)$")
      math(EXPR tier_count "${tier_count} + 1")
    else()
      math(EXPR area_count "${area_count} + 1")
    endif()
  endforeach()
  if(NOT tier_count EQUAL 1 OR area_count EQUAL 0)
    message(FATAL_ERROR "Test ${name} needs exactly one tier and at least one area in cmake/TestLabels.cmake")
  endif()
  # Account for nested Worker/DuckDB/JVM processes without weakening assertions
  # or bypassing TestResources.cmake mutual exclusion. CTest owns the queue.
  if("system" IN_LIST labels)
    set(slots 4)
  elseif("integration" IN_LIST labels OR name STREQUAL "typed_execution")
    set(slots 2)
  else()
    set(slots 1)
  endif()
  if(slots GREATER CSPARK_TEST_PARALLEL_JOBS)
    set(slots ${CSPARK_TEST_PARALLEL_JOBS})
  endif()
  set_property(TEST ${name} PROPERTY PROCESSORS ${slots})
endforeach()
