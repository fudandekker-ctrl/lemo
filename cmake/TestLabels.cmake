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
  internal_transaction module_boundaries worker_node worker_local_plan master_control cluster_registry
  catalog_gc immutable_file console_diagnostics catalog_service catalog insert_context
  coordinator_checkpoint stage_statistics dataset result_batch result_stream pg_gateway
  pg_adapter consumption result_cursor plan_service typed_execution bound_plan executor
  native_plan task_protocol local_plan)
cspark_label_tests(integration
  pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  internal_tables pg_internal worker_resources hdfs_transport metadata_loop console_resident file_tables
  pg_resident_catalog pg_resident pg_resident_uuid pg_resident_blob pg_resident_timestamp pg_resident_temporal pg_resident_integer_types cluster_service pg_bound_plan pg_relational
  pg_aggregation catalog_frontend s3_write iceberg_encoding typed_recovery
  pg_custom_scan pg_private_session frontend scheduler_retry bound_aggregation_network bound_plan_network
  aggregation network_lifecycle network_dag_recovery)
cspark_label_tests(system
  external_catalog hdfs_bridge hudi_cow hudi_distributed s3_table_write s3_scan iceberg_scan
  network_cluster network_resume_mirror network_resume_remote network_resume_recompute
  network_resume_repeated network_resume_budget network_resume_table)

cspark_label_tests(master
  pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  master_control cluster_registry coordinator_checkpoint stage_statistics dataset
  cluster_service consumption result_cursor plan_service typed_recovery scheduler_retry
  bound_aggregation_network bound_plan_network network_cluster network_lifecycle
  network_dag_recovery network_resume_mirror network_resume_remote network_resume_recompute
  network_resume_repeated network_resume_budget network_resume_table aggregation)
cspark_label_tests(worker
  pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  worker_node worker_local_plan worker_resources typed_execution executor native_plan
  task_protocol local_plan typed_recovery scheduler_retry bound_aggregation_network
  bound_plan_network network_cluster network_lifecycle network_dag_recovery
  network_resume_mirror network_resume_remote network_resume_recompute
  network_resume_repeated network_resume_budget network_resume_table hudi_distributed)
cspark_label_tests(frontend
  pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  pg_internal pg_gateway pg_adapter pg_custom_scan pg_private_session frontend pg_bound_plan pg_relational
  pg_aggregation pg_resident pg_resident_uuid pg_resident_blob pg_resident_timestamp pg_resident_temporal pg_resident_integer_types pg_resident_catalog catalog_frontend metadata_loop
  console_resident bound_plan bound_aggregation_network bound_plan_network)
cspark_label_tests(table
  internal_transaction internal_tables pg_internal external_catalog catalog_gc catalog_service catalog insert_context file_tables hudi_cow
  hudi_distributed s3_table_write iceberg_scan iceberg_encoding metadata_loop
  pg_resident_catalog catalog_frontend network_resume_table)
cspark_label_tests(storage
  immutable_file hdfs_transport hdfs_bridge s3_write s3_table_write s3_scan
  iceberg_scan iceberg_encoding file_tables hudi_cow hudi_distributed)
cspark_label_tests(plan
  pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  dataset bound_plan typed_execution native_plan task_protocol local_plan
  bound_aggregation_network bound_plan_network)
cspark_label_tests(protocol
  pg_correlated_subquery pg_scalar_consumers pg_deferred_scalar pg_values_subqueries pg_count_domains pg_regr_demand pg_aggregate_demand pg_integer_series pg_instant_range pg_time_range pg_calendar_range pg_floating_range pg_range_offsets pg_ntile pg_sql_udf pg_extension_assessment pg_exists_subquery pg_literal_values pg_cast_boundary pg_lazy_offset pg_window_values pg_window_frames pg_quantified_subquery pg_fractional_ranking pg_lag_lead
  task_protocol local_plan result_batch result_stream pg_gateway pg_adapter)
cspark_label_tests(console console_diagnostics console_resident)
cspark_label_tests(tooling module_boundaries)
cspark_label_tests(recovery
  coordinator_checkpoint typed_recovery scheduler_retry network_dag_recovery
  network_resume_mirror network_resume_remote network_resume_recompute
  network_resume_repeated network_resume_budget network_resume_table network_cluster
  hudi_cow hudi_distributed)

get_property(registered_tests DIRECTORY PROPERTY TESTS)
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
endforeach()
