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
  partitioned_output_types
  partition_rows
  project_set_demand domain_prefix domain_demand slice_semantics aggregate_semantics window_semantics series_semantics mark_lowering subquery_consumer_lowering domain_lowering scoped_cte_domain bound_graph_metadata
  transport_rpc bound_subquery
  internal_transaction module_boundaries worker_node worker_local_plan master_control cluster_registry cluster_membership_scale
  catalog_gc immutable_file console_diagnostics catalog_service catalog insert_context
  coordinator_checkpoint stage_statistics dataset result_batch result_stream pg_gateway
  pg_adapter consumption result_cursor plan_service typed_execution bound_plan executor
  native_plan native_fragment native_analysis task_protocol local_plan)
cspark_label_tests(integration
  pg_native_query pg_native_values pg_native_relations
  native_fragment_network native_analysis_network
  partitioned_output
  shuffle_materialization
  membership_wire
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  scheduler_scale
  internal_tables pg_internal worker_resources hdfs_transport metadata_loop console_resident file_tables
  pg_resident_catalog pg_resident pg_resident_uuid pg_resident_blob pg_resident_timestamp pg_resident_temporal pg_resident_integer_types cluster_service bound_plan_contracts relational_contracts
  aggregation_contracts catalog_contracts s3_write iceberg_encoding typed_recovery
  pg_custom_scan planning_contracts scheduler_retry bound_aggregation_network bound_plan_network
  aggregation network_lifecycle network_dag_recovery cluster_membership_gc)
cspark_label_tests(system
  external_catalog hdfs_bridge hudi_cow hudi_distributed s3_table_write s3_scan iceberg_scan
  network_cluster network_resume_mirror network_resume_remote network_resume_recompute
  network_resume_repeated network_resume_budget network_resume_table)

cspark_label_tests(master
  native_analysis_network
  membership_wire
  bound_subquery
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  aggregation_contracts catalog_contracts relational_contracts bound_plan_contracts planning_contracts master_control cluster_registry cluster_membership_scale cluster_membership_gc coordinator_checkpoint stage_statistics dataset
  scheduler_scale cluster_service consumption result_cursor plan_service typed_recovery scheduler_retry
  bound_aggregation_network bound_plan_network network_cluster network_lifecycle
  network_dag_recovery network_resume_mirror network_resume_remote network_resume_recompute
  network_resume_repeated network_resume_budget network_resume_table aggregation)
cspark_label_tests(worker
  native_fragment_network
  partitioned_output
  partitioned_output_types
  partition_rows
  shuffle_materialization
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  aggregation_contracts catalog_contracts relational_contracts bound_plan_contracts worker_node worker_local_plan worker_resources typed_execution executor native_plan
  task_protocol local_plan typed_recovery scheduler_retry bound_aggregation_network
  bound_plan_network network_cluster network_lifecycle network_dag_recovery
  network_resume_mirror network_resume_remote network_resume_recompute
  network_resume_repeated network_resume_budget network_resume_table hudi_distributed)
cspark_label_tests(frontend
  native_analysis_network
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  pg_internal pg_gateway pg_adapter pg_custom_scan
  pg_resident pg_resident_uuid pg_resident_blob pg_resident_timestamp pg_resident_temporal pg_resident_integer_types pg_resident_catalog metadata_loop
  console_resident bound_plan bound_aggregation_network bound_plan_network)
cspark_label_tests(table
  aggregation_contracts catalog_contracts relational_contracts bound_plan_contracts internal_transaction internal_tables pg_internal external_catalog catalog_gc catalog_service catalog insert_context file_tables hudi_cow
  hudi_distributed s3_table_write iceberg_scan iceberg_encoding metadata_loop
  pg_resident_catalog catalog_contracts network_resume_table)
cspark_label_tests(storage
  planning_contracts immutable_file hdfs_transport hdfs_bridge s3_write s3_table_write s3_scan
  iceberg_scan iceberg_encoding file_tables hudi_cow hudi_distributed)
cspark_label_tests(plan
  native_fragment native_fragment_network native_analysis native_analysis_network
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  aggregation_contracts catalog_contracts relational_contracts bound_plan_contracts planning_contracts dataset bound_plan typed_execution native_plan task_protocol local_plan
  bound_aggregation_network bound_plan_network)
cspark_label_tests(protocol
  native_analysis_network
  membership_wire
  transport_rpc
  pg_network_frontend pg_scalar_boundary pg_domain_adoption pg_expression_exists pg_boolean_exists pg_compound_exists pg_comparison_exists pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_conditional_decimal_avg pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_window_prefix pg_window_initialization pg_calendar_expression pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  task_protocol local_plan result_batch result_stream pg_gateway pg_adapter)
cspark_label_tests(console console_diagnostics console_resident)
cspark_label_tests(tooling module_boundaries)
cspark_label_tests(recovery
  coordinator_checkpoint typed_recovery scheduler_retry network_dag_recovery
  network_resume_mirror network_resume_remote network_resume_recompute
  network_resume_repeated network_resume_budget network_resume_table network_cluster
  hudi_cow hudi_distributed)

cspark_label_tests(master project_set_demand domain_prefix domain_demand slice_semantics aggregate_semantics window_semantics series_semantics mark_lowering subquery_consumer_lowering domain_lowering scoped_cte_domain)
cspark_label_tests(plan bound_graph_metadata)

cspark_label_tests(frontend pg_native_query pg_native_values pg_native_relations)
cspark_label_tests(master pg_native_query pg_native_values pg_native_relations)
cspark_label_tests(plan pg_native_query pg_native_values pg_native_relations)
cspark_label_tests(protocol pg_native_query pg_native_values pg_native_relations)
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
