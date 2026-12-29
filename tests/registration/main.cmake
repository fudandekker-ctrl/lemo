# Module-owned registration; macros preserve the original caller scope.

macro(lemo_register_integration_tests_part_001)
  lemo_register_application_tests()
  lemo_register_file_io_api_tests()
  lemo_register_read_environment_api_tests()
  lemo_register_task_contract_tests()
  lemo_register_metadata_model_tests()
  lemo_register_query_preparation_tests()
  lemo_register_physical_compilation_api_tests()
  lemo_register_adaptive_api_tests()
  lemo_register_query_handoff_api_tests()
  lemo_register_aqe_observer_api_tests()
  lemo_register_rdd_graph_api_tests()
  lemo_register_query_write_preparation_tests()
  lemo_register_legacy_catalog_contract_tests()
  add_executable(query_compilation_api_fixture tests/query_integration_api_fixture.cpp)
  target_link_libraries(query_compilation_api_fixture PRIVATE lemo_query_compilation)
  add_test(NAME query_compilation_api COMMAND "${LEMO_PYTEST_PYTHON}"
    "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" query_compilation_api -- $<TARGET_FILE:query_compilation_api_fixture>)
  add_executable(native_read_api_fixture tests/native_read_api_fixture.cpp)
  target_link_libraries(native_read_api_fixture PRIVATE lemo_spark_read_application)
  add_test(NAME native_read_api COMMAND "${LEMO_PYTEST_PYTHON}"
    "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" native_read_api -- $<TARGET_FILE:native_read_api_fixture>)
  add_executable(native_read_result_api_fixture tests/native_read_result_api_fixture.cpp)
  target_link_libraries(native_read_result_api_fixture PRIVATE lemo_native_read_result_headers)
  add_test(NAME native_read_result_api COMMAND "${LEMO_PYTEST_PYTHON}"
    "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" native_read_result_api -- $<TARGET_FILE:native_read_result_api_fixture>)
  set_tests_properties(query_compilation_api native_read_api native_read_result_api PROPERTIES TIMEOUT 30)
# Included in the root source scope; original ordering/conditions are preserved.
  lemo_register_foundation_tests()
endmacro()

macro(lemo_register_integration_tests_part_073)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(log_record_test tests/log_record_test.cpp)
  target_link_libraries(log_record_test PRIVATE lemo_common)
  add_test(NAME log_record COMMAND log_record_test)
  lemo_use_googletest(log_record_test log_record)
endmacro()

macro(lemo_register_integration_tests_part_075)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(parameter_environment_fixture tests/parameter_environment_fixture.cpp)
  target_link_libraries(parameter_environment_fixture PRIVATE lemo_common)
  add_dependencies(lemo parameter_environment_fixture)
  add_test(NAME lemo_identity COMMAND "${LEMO_PYTEST_PYTHON}"
    "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" lemo_identity --
    "${Python3_EXECUTABLE}" "${CMAKE_SOURCE_DIR}/scripts/test_lemo_identity.py" $<TARGET_FILE:lemo>)
  set_tests_properties(lemo_identity PROPERTIES TIMEOUT 30)
  add_test(NAME module_boundaries COMMAND "${LEMO_PYTEST_PYTHON}"
    "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" module_boundaries -- "${Python3_EXECUTABLE}" "${CMAKE_SOURCE_DIR}/scripts/check_module_boundaries.py")
  add_test(NAME console_diagnostics COMMAND "${LEMO_PYTEST_PYTHON}"
    "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" console_diagnostics --pytest
    "${CMAKE_SOURCE_DIR}/scripts/test_console_diagnostics.py")
  add_executable(protocol_wire_fixture tests/protocol_wire_fixture.cpp)
  target_link_libraries(protocol_wire_fixture PRIVATE lemo_task_wire)
  target_link_libraries(protocol_wire_fixture PRIVATE lemo_protocol lemo_query_plan_wire lemo_duckdb_types lemo_native_query_analysis)
  add_dependencies(lemo protocol_wire_fixture)
endmacro()

macro(lemo_register_integration_tests_part_083)
# Included in the root source scope; original ordering/conditions are preserved.

  if(LEMO_S3_TEST_PYTHON)
  endif()
endmacro()

macro(lemo_register_integration_tests_part_088)
# Included in the root source scope; original ordering/conditions are preserved.

  if(LEMO_S3_TEST_PYTHON)
    if(EXISTS "${LEMO_METADATA_ORACLE}" AND EXISTS "${LEMO_HUDI_BRIDGE}" AND EXISTS "${LEMO_HUDI_TEST_ORACLE}" AND EXISTS "${LEMO_METADATA_BINARY}")
      lemo_add_e2e_workflows(external_catalog --cases
        iceberg_discovery_read_only hudi_discovery_read_only management_identity_conflict management_receipt_atomicity legacy_receipt_name_reuse
        -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_external_catalog.py"
        $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}" "${LEMO_HUDI_BRIDGE}"
        "${LEMO_METADATA_ORACLE}" "${LEMO_HUDI_TEST_ORACLE}")
      set_tests_properties(external_catalog PROPERTIES TIMEOUT 240)
      lemo_add_e2e_workflows(external_catalog_iceberg --cases
        iceberg_schema_spec_evolution iceberg_missing_version_hint iceberg_compressed_metadata iceberg_source_offline
        -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_external_catalog.py"
        $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}" "${LEMO_HUDI_BRIDGE}"
        "${LEMO_METADATA_ORACLE}" "${LEMO_HUDI_TEST_ORACLE}")
      set_tests_properties(external_catalog_iceberg PROPERTIES TIMEOUT 240)
      lemo_add_e2e_workflows(external_catalog_hudi --cases
        hudi_commit_refresh hudi_empty_read_records hudi_committed_read_records
        -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_external_catalog.py"
        $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}" "${LEMO_HUDI_BRIDGE}"
        "${LEMO_METADATA_ORACLE}" "${LEMO_HUDI_TEST_ORACLE}")
      set_tests_properties(external_catalog_hudi PROPERTIES TIMEOUT 240)
      lemo_add_e2e_workflows(external_catalog_lifecycle --cases
        committed_sources_after_service_restart detach_receipt_after_reattach
        -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_external_catalog.py"
        $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}" "${LEMO_HUDI_BRIDGE}"
        "${LEMO_METADATA_ORACLE}" "${LEMO_HUDI_TEST_ORACLE}")
      set_tests_properties(external_catalog_lifecycle PROPERTIES TIMEOUT 240)
    endif()
    lemo_add_e2e_workflows(pg_catalog_result_deadlines --cases
      remote_read_default remote_read_disabled_task_timeout remote_read_extended_task_timeout
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_catalog_result_deadlines PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_shuffle_coalescing --cases
      compact_on compact_off medium_off medium_on expanded_on expanded_off
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_shuffle_coalescing PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_initial_shuffle_partitions --cases
      uniform_off uniform_on skew_off skew_on sparse_off sparse_on small_files_off small_files_on
      low_cardinality_off low_cardinality_on high_cardinality_off high_cardinality_on
      noisy_off noisy_on count_only_off count_only_on single_key_off single_key_on
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_initial_shuffle_partitions PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_row_group_targets --cases
      single_default single_medium single_minimum
      even_medium even_minimum even_default
      uneven_minimum uneven_default uneven_medium
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_row_group_targets PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_small_file_packing --cases
      few_default few_low few_high few_off
      many_high many_default many_low
      mixed_low mixed_high mixed_default
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_small_file_packing PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_scan_runtime_filter --cases
      small_sparse_on small_sparse_off large_sparse_off large_sparse_on large_dense_on large_dense_off
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_scan_runtime_filter PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_adaptive_broadcast --cases
      dense_small_on dense_small_off dense_large_off dense_large_on sparse_probe_on sparse_probe_off
      two_buckets_on two_buckets_off
      merged_dense_small_on merged_dense_small_off merged_dense_large_off merged_dense_large_on
      merged_sparse_probe_on merged_sparse_probe_off merged_two_buckets_on merged_two_buckets_off
      default_two_buckets_on default_two_buckets_off
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_adaptive_broadcast PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_initial_broadcast --cases
      tiny_one_auto tiny_one_disabled tiny_one_forced
      tiny_two_forced tiny_two_disabled tiny_two_auto
      larger_one_disabled larger_one_auto larger_one_forced
      larger_two_auto larger_two_forced larger_two_disabled
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_initial_broadcast PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_aggregate_stages --cases
      low_narrow_on low_narrow_off low_wide_off low_wide_on
      striped_narrow_off striped_narrow_on striped_wide_on striped_wide_off
      clustered_narrow_on clustered_narrow_off clustered_wide_off clustered_wide_on
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_aggregate_stages PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_catalog_scan_policy --cases
      scan_policy_defaults scan_policy_groups scan_policy_whole scan_policy_unpacked scan_policy_cost
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_catalog_scan_policy PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_resident_catalog --cases
      row_description projection_aliases bound_column_reads compiled_source_identity
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_resident_catalog PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_resident_catalog_snapshots --cases
      prepared_snapshot_advance prepared_schema_change_fence rename_and_move_mapping invalid_source_options
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_resident_catalog_snapshots PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_resident_catalog_rpc --cases
      lost_submit_reply lost_wait_reply lost_fetch_reply cancel_during_submit cancel_during_fetch
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_resident_catalog_rpc PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_resident_catalog_result_errors --cases
      invalid_text_datum row_exceeds_batch_bytes drop_and_rebind_mapping
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident_catalog.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_resident_catalog_result_errors PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_subqueries_correlation --subcases
      disjunctive_correlated_count joined_alias_scalar correlated_numeric_cast correlated_max correlated_empty_count correlated_null_safe_count nested_outer_reference nested_alias_shadowing materialized_outer_reference correlated_values_max
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-subqueries)
    set_tests_properties(pg_native_subqueries_correlation PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_subqueries_scalar --subcases
      grouped_scalar_cardinality distinct_scalar_cardinality distinct_scalar_overflow distinct_scalar_boundary shared_materialized_scalar empty_scalar scalar_cardinality_session_recovery
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-subqueries)
    set_tests_properties(pg_native_subqueries_scalar PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_subqueries_quantified --subcases
      row_aggregate_quantified row_sum_quantified row_window_quantified row_having_quantified lazy_projection_quantified scalar_aggregate_quantified scalar_window_quantified scalar_having_quantified exists_and_not_exists filter_in quantified_null_and_empty correlated_any_all row_in
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-subqueries)
    set_tests_properties(pg_native_subqueries_quantified PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_subqueries_values --subcases
      values_scalar derived_values_scalar materialized_values_scalar values_scalar_exists values_scalar_integer_division values_integer_division values_typed_null values_lazy_case values_lazy_coalesce wide_scalar_aggregate values_scalar_limit_zero values_scalar_limit_one
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-subqueries)
    set_tests_properties(pg_native_subqueries_values PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_subqueries_prepared --subcases
      prepared_correlated_scalar_one prepared_correlated_scalar_two prepared_values_scalar_one prepared_values_scalar_two
      prepared_values_scalar_null describe_cached_subquery_generic describe_cached_subquery_custom
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-subqueries)
    set_tests_properties(pg_native_subqueries_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_subqueries_permissions --subcases
      nested_exists_permission_granted nested_scalar_permission_denied nested_column_permission_revocation
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-subqueries)
    set_tests_properties(pg_native_subqueries_permissions PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_subqueries_planning --subcases
      native_subquery_plan
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-subqueries)
    set_tests_properties(pg_native_subqueries_planning PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_generators_from --subcases
      series_ordinality_integer_default_step series_ordinality_integer_ascending_step series_ordinality_integer_descending_step series_ordinality_integer_equal_positive_step
      series_ordinality_integer_equal_negative_step series_ordinality_integer_inverted_ascending series_ordinality_integer_inverted_descending series_ordinality_integer_null_start
      series_ordinality_integer_null_stop series_ordinality_integer_null_start_with_step series_ordinality_integer_null_stop_with_step series_ordinality_integer_null_step
      series_ordinality_bigint_default_step series_ordinality_bigint_ascending_step series_ordinality_bigint_descending_step series_ordinality_bigint_equal_positive_step
      series_ordinality_bigint_equal_negative_step series_ordinality_bigint_inverted_ascending series_ordinality_bigint_inverted_descending series_ordinality_bigint_null_start
      series_ordinality_bigint_null_stop series_ordinality_bigint_null_start_with_step series_ordinality_bigint_null_stop_with_step series_ordinality_bigint_null_step
      series_rows_from_integer_ascending_value series_rows_from_integer_ascending_ordinality series_rows_from_integer_descending_value series_rows_from_integer_descending_ordinality
      series_rows_from_integer_empty_value series_rows_from_integer_empty_ordinality series_rows_from_integer_null_start_value series_rows_from_integer_null_start_ordinality
      series_rows_from_bigint_ascending_value series_rows_from_bigint_ascending_ordinality series_rows_from_bigint_descending_value series_rows_from_bigint_descending_ordinality
      series_rows_from_bigint_empty_value series_rows_from_bigint_empty_ordinality series_rows_from_bigint_null_start_value series_rows_from_bigint_null_start_ordinality
      series_qualified_integer_singleton_direct series_qualified_integer_singleton_rows_from series_qualified_integer_empty_direct series_qualified_integer_empty_rows_from
      series_qualified_bigint_empty_direct series_qualified_bigint_empty_rows_from series_qualified_bigint_null_stop_direct series_qualified_bigint_null_stop_rows_from
      series_mixed_integer_controls_ascending series_mixed_integer_controls_descending series_descending_integer_ordinality series_descending_integer_filtered
      series_descending_bigint_ordinality series_descending_bigint_filtered series_bigint_descending_upper series_bigint_descending_lower
      series_extrema_integer_upper_ascending series_extrema_integer_upper_descending series_extrema_integer_lower_ascending series_extrema_integer_lower_descending
      series_extrema_bigint_upper_ascending series_extrema_bigint_upper_descending series_extrema_bigint_lower_ascending series_extrema_bigint_lower_descending
      ascending_step descending_step single_value_ordinality ordinality_column_oids_integer
      ordinality_column_oids_bigint bigint_upper_boundary bigint_lower_boundary
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-generators)
    set_tests_properties(pg_native_generators_from PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_generators_errors --subcases
      unsupported_unnest project_set_zero_step count_requires_project_set_evaluation input_cast_error_precedes_zero_step_and_session_recovers
      series_multiple_projection_rejected series_multiple_rows_from_rejected unsupported_numeric_series unsupported_numeric_step
      unsupported_timestamp_series unsupported_timestamptz_series unsupported_timestamptz_with_timezone null_integer_start_with_zero_step
      null_bigint_stop_with_zero_step null_step from_limit_zero_step from_filtered_zero_step
      from_ordinality_limit_zero_step count_demands_from_zero_step demanded_bigint_ordinality_zero_step project_set_filtered_zero_step
      project_set_limit_zero_step from_zero_step scalar_projection_zero_step
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-generators)
    set_tests_properties(pg_native_generators_errors PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_generators_composition --subcases
      window_single_partition materialized_series_shared_gather distinct_on_unspecified_tie sort_after_global_aggregation
      sort_after_empty_global_aggregation group_by_expanded_value carry_original_window_row_numbers window_over_expanded_values
      distinct_expanded_values distinct_on_then_project_set count_expanded_values count_empty_zero_step_projection
      distinct_on_expanded_values expanded_values_offset count_large_correlated_expansion default_series
      descending_series empty_series negative_step_ordinality sparse_filter
      aggregate_series window_multiple_partitions cross_join_series ordered_slice
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-generators)
    set_tests_properties(pg_native_generators_composition PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_generators_lateral --subcases
      left_join_empty_series cross_join_series_sources cross_join_series_sources_no_broadcast
      filter_per_input_ordinality repeat_and_null_bounds
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-generators)
    set_tests_properties(pg_native_generators_lateral PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_generators_project_set --subcases
      null_control_with_input bare_series_projection series_projection_integer_singleton series_projection_integer_empty
      series_projection_integer_null_start series_projection_bigint_singleton series_projection_bigint_empty series_projection_bigint_null_start
      carry_input_rows unary_series_start null_control_suppresses_zero_step arithmetic_and_global_order descending_global_order
      global_order_with_empty_input cast_expanded_value reuse_identical_generators sorted_billion_row_series_limit
      billion_row_series_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-generators)
    set_tests_properties(pg_native_generators_project_set PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_generators_prepared --subcases
      prepared_series_custom_integer_2_arguments prepared_series_custom_integer_3_arguments prepared_series_custom_bigint_2_arguments prepared_series_custom_bigint_3_arguments
      prepared_series_generic_integer_2_arguments prepared_series_generic_integer_3_arguments prepared_series_generic_bigint_2_arguments prepared_series_generic_bigint_3_arguments
      prepared_series_permission_revocation_execute prepared_series_permission_revocation_limit_zero
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-generators)
    set_tests_properties(pg_native_generators_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_relations_cross_join --subcases
      cross_values cross_duplicates_and_nulls cross_empty comma_join
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-relations)
    set_tests_properties(pg_native_relations_cross_join PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_relations_merged_join_keys --subcases
      full_using_duplicates_and_nulls left_using natural_join full_using_alias full_using_alias_projection full_using_numeric_coercion
      merged_key_permission_granted natural_join_permission_denied merged_key_permission_revocation
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-relations)
    set_tests_properties(pg_native_relations_merged_join_keys PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_relations_distinct_on --subcases
      distinct_on_nulls distinct_on_expression distinct_on_hidden_order_slice distinct_on_multiple_keys distinct_on_order_prefix_error
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-relations)
    set_tests_properties(pg_native_relations_distinct_on PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_relations_distinct_on_protocol --subcases
      describe_cached_distinct_on_generic describe_cached_distinct_on_custom
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-relations)
    set_tests_properties(pg_native_relations_distinct_on_protocol PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_relations_distinct_on_planning --subcases
      native_distinct_on_plan
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-relations)
    set_tests_properties(pg_native_relations_distinct_on_planning PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_values_ordering --subcases
      sort_key_and_null_placement limit_all null_limit null_offset offset_at_end
      ties_non_null ties_null ties_after_offset ties_limit_zero slice_description
      slice_empty_description
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-values)
    set_tests_properties(pg_native_values_ordering PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_values_types --subcases
      bytea_with_null timestamptz_with_null decimal_typmod_through_relation_and_cte smallint_integer integer_bigint
      integer_numeric real_double boolean text null_first_integer
      null_first_bigint null_first_double null_first_boolean null_first_text null_first_date
      null_first_time null_first_timestamp null_first_uuid null_first_numeric untyped_null_rows
      untyped_null_derived_rows null_smallint null_integer null_bigint null_numeric
      null_real null_double null_boolean null_text null_bytea
      null_uuid null_date null_time null_timestamp null_timestamptz
      decimal_narrow_then_wide decimal_wide_then_narrow mixed_columns_common_types aliased_columns_common_types values_column_coercion
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-values)
    set_tests_properties(pg_native_values_types PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_values_protocol --subcases
      values_division_binding values_division_parameters values_column_parameters
      integer_division_result_oid prepared_numeric_reuse describe_generic_and_custom_plan native_values_plan
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-values)
    set_tests_properties(pg_native_values_protocol PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_values_composition --subcases
      decimal_rows computed_decimal exact_fraction_38 conditional_result_binding division implicit_cte aggregate
      window empty_filter null_only_numeric left_join union_all
      derived_duplicate_aliases cte_duplicate_aliases
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-values)
    set_tests_properties(pg_native_values_composition PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_values_errors --subcases
      row_width derived_row_width ambiguous_derived_alias ambiguous_cte_alias too_many_derived_aliases
      too_many_cte_aliases too_many_cte_reference_aliases order_by_zero negative_limit negative_offset
      order_by_out_of_range unknown_order_column incompatible_values incompatible_derived_values
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-values)
    set_tests_properties(pg_native_values_errors PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_query --subcases
      native_query_result_and_plan scan_result_native_values scan_result_native_empty projection_duplicate_identifiers
      projection_escaped_quote projection_unicode_labels projection_duplicate_expression_labels cached_join_plan
      cross_join_plan range_join_plan prepared_join_one_row prepared_join_null
      prepared_join_two_rows single_input_scan single_input_grouped_aggregate single_input_global_aggregate
      single_input_group_key single_input_group_count single_input_expression_group_having single_input_empty_global_aggregate
      single_input_empty_grouped_aggregate single_input_empty_projection single_input_filtered_empty_count single_input_filtered_empty_group
      single_input_constant_projection single_input_having_removes_result single_input_composition_and_cli_plan_only prepared_scan_one_row
      prepared_scan_null prepared_scan_cached_plan distinct_count_exchange revoked_join_execute
      revoked_join_explain revoked_scan_execute revoked_scan_explain revoked_function_execute
      bind_function_revocation_generic_local bind_function_revocation_generic_business bind_function_revocation_custom_local bind_function_revocation_custom_business
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query)
    set_tests_properties(pg_native_query PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_ordering_distributed --subcases
      single_bucket_range_sort range_sort single_input_sort
      topn_global_gather topn_single_source topn_local_candidates
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-ordering)
    set_tests_properties(pg_native_query_ordering_distributed PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_ordering_cte --subcases
      cte_topn_global_gather cte_topn_single_source cte_topn_reduced_source
      cte_packed_sort cte_single_bucket_gather_sort cte_two_target_range_sort cte_topn_local_candidates
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-ordering)
    set_tests_properties(pg_native_query_ordering_cte PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_ordering_bounds --subcases
      unordered_limit_offset_overflow materialized_cte_limit_offset_overflow limit_offset_sum_equals_bigint_max offset_exceeds_rows unordered_limit_with_offset
      unordered_offset_only
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-ordering)
    set_tests_properties(pg_native_query_ordering_bounds PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_ordering --subcases
      nulls_first_and_last hidden_order_keys descending_source_slice positional_order grouped_alias_order
      grouped_hidden_order zero_limit large_offset empty_source null_bounds
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-ordering)
    set_tests_properties(pg_native_query_ordering PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_ordering_prepared --subcases
      prepared_limits_and_recovery prepared_constant_sort_key fetch_first_with_ties
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-ordering)
    set_tests_properties(pg_native_query_ordering_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_protocol --subcases
      portal_suspension_and_resume cancel_hot_join_and_recover_connection
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-protocol)
    set_tests_properties(pg_native_query_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_window_values_results --subcases
      lag_lead_defaults negative_lag_and_lead bounded_first_last_nth dynamic_nth dynamic_ntile
      ntile_more_buckets exclusion_range_and_groups empty_lag filtered_count_and_sum filtered_statistics
      window_variance_covariance_and_regression window_boolean_aggregates window_over_materialized_cte window_set_difference window_over_join
      window_after_rollup
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-window-values)
    set_tests_properties(pg_native_query_window_values_results PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_window_values_protocol --subcases
      prepared_window_values_generic prepared_window_values_custom window_values_portal_description prepared_window_function_permissions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-window-values)
    set_tests_properties(pg_native_query_window_values_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_window_values --subcases
      bounded_window_frame_exclusion global_window_input_safety global_window_native_plan materialized_cte_windows finite_shared_filter_demand
      fallible_window_offsets global_window_join_plan navigation_over_join bounded_and_cumulative_join_frames range_overflow_uses_public_order_key
      single_partition_shared_filter_execution
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-window-values)
    set_tests_properties(pg_native_query_window_values PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_global_windows --subcases
      full_count full_aggregates filtered full_ordered_frame unordered
      consumer aggregate_empty aggregate_singleton
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-global-windows)
    set_tests_properties(pg_global_windows PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_global_windows_ranking --subcases
      rank_peers fractional row_number ntile ntile_dynamic
      ntile_null mixed_aggregate_rank all_peers rank_empty fraction_singleton
      ntile_mixed_rank ntile_empty
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-global-windows)
    set_tests_properties(pg_global_windows_ranking PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_global_windows_frames --subcases
      sliding bounded_both bounded_empty bounded_exclude bounded_groups
      bounded_groups_ties bounded_range_peers bounded_values
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-global-windows)
    set_tests_properties(pg_global_windows_frames PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_global_windows_navigation --subcases
      navigation navigation_dynamic navigation_null value_prefix value_suffix_exclude
      value_group_exclude
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-global-windows)
    set_tests_properties(pg_global_windows_navigation PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_global_windows_cumulative --subcases
      cumulative_rows cumulative_suffix cumulative_range cumulative_groups cumulative_offset_rows
      cumulative_offset_suffix cumulative_offset_groups cumulative_offset_empty
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-global-windows)
    set_tests_properties(pg_global_windows_cumulative PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_global_windows_range_forward --subcases
      halo_range_both halo_range_desc halo_range_null_peers halo_range_values halo_range_calendar
      halo_range_empty_frame
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-global-windows)
    set_tests_properties(pg_global_windows_range_forward PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_global_windows_range_tail --subcases
      tail_range_prefix tail_range_suffix tail_range_calendar tail_range_null mixed_frame_families
      mixed_prefix_families
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-global-windows)
    set_tests_properties(pg_global_windows_range_tail PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_global_windows_state --subcases
      state_exclude_prefix state_exclude_suffix state_exclude_group state_exclude_ties state_exclude_range
      state_exclude_whole state_ordered_whole text_state_whole
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-global-windows)
    set_tests_properties(pg_global_windows_state PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_global_windows_invalid_frames --subcases
      invalid_dynamic_ntile invalid_negative_ntile ntile_zero_empty_demand negative_preceding negative_following
      negative_range_empty_demand
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-global-windows)
    set_tests_properties(pg_global_windows_invalid_frames PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_partitioned_window --subcases
      integer_rank nullable_composite rank_filter_keeps_peers wide_sum wide_sum_filtered
      float_partition
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case partitioned-window)
    set_tests_properties(pg_partitioned_window PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_partitioned_window_frames --subcases
      rows_frame range_peers range_desc_nullable_peers groups_frame groups_extreme_offset
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case partitioned-window)
    set_tests_properties(pg_partitioned_window_frames PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_partitioned_window_consumers --subcases
      different_windows join_consumer global_window empty empty_ordered
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case partitioned-window)
    set_tests_properties(pg_partitioned_window_consumers PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_partitioned_window_execution_policy --subcases
      partitioned_window_execution_modes window_worker_coverage
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case partitioned-window)
    set_tests_properties(pg_partitioned_window_execution_policy PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_distributed_subqueries --subcases
      correlated_any_domains correlated_not_in_domains mark_null mark_empty correlated_mark
      correlated_not_in
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-subqueries)
    set_tests_properties(pg_distributed_subqueries PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_subqueries_scalar_results --subcases
      single count_empty nullable_domain multiple_keys wide_state
      scalar_global nested
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-subqueries)
    set_tests_properties(pg_distributed_subqueries_scalar_results PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_subqueries_consumers --subcases
      duplicate_outer consumer_group consumer_distinct consumer_window consumer_union
      consumer_intersect
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-subqueries)
    set_tests_properties(pg_distributed_subqueries_consumers PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_subqueries_mark_controls --subcases
      outer_grouping_without_mark mark_without_outer_grouping mark_integer
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-subqueries)
    set_tests_properties(pg_distributed_subqueries_mark_controls PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_subqueries_cardinality --subcases
      scalar_zero_or_one mixed_scalar_cardinality cardinality_error scalar_duplicate_error scalar_filtered_error
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-subqueries)
    set_tests_properties(pg_distributed_subqueries_cardinality PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_subqueries_demand --subcases
      scalar_filter_group scalar_checked_projection scalar_unreached_projection scalar_checked_join scalar_matched_overflow
      scalar_zero scalar_null
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-subqueries)
    set_tests_properties(pg_distributed_subqueries_demand PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_subqueries_boundaries --subcases
      scalar_case_demand scalar_zero_demand scalar_finite_input scalar_unmatched_checked_join grouped_runtime_filter
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-subqueries)
    set_tests_properties(pg_distributed_subqueries_boundaries PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_subqueries_worker_coverage --subcases
      subquery_worker_coverage
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-subqueries)
    set_tests_properties(pg_distributed_subqueries_worker_coverage PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_set_ops --subcases
      distinct_nullable distinct_computed distinct_collision distinct_float wide_window_distinct
      wide_window_distinct_peers wide_window_distinct_ordered
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-set-ops)
    set_tests_properties(pg_distributed_set_ops PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_distributed_set_ops_multiset --subcases
      except except_all intersect intersect_all empty_right
      empty_left except_all_nullable_right same_input float_all
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-set-ops)
    set_tests_properties(pg_distributed_set_ops_multiset PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_distributed_set_ops_consumers --subcases
      nested window_consumer join_input_except_all grouped_inputs_intersect_all
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-set-ops)
    set_tests_properties(pg_distributed_set_ops_consumers PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_distributed_set_ops_runtime_ntile --subcases
      runtime_ntile_union runtime_ntile_original invalid_runtime_ntile runtime_ntile_finite_demand
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-set-ops)
    set_tests_properties(pg_distributed_set_ops_runtime_ntile PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_distributed_set_ops_execution_policy --subcases
      except_all_exchange_reuse set_worker_coverage
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-set-ops)
    set_tests_properties(pg_distributed_set_ops_execution_policy PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_distributed_order --subcases
      multi hidden text nullable_peers computed
      all_null empty
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-order)
    set_tests_properties(pg_distributed_order PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_order_types --subcases
      wide hidden_decimal hidden_wide boolean date
      floating duplicates
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-order)
    set_tests_properties(pg_distributed_order_types PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_topn --subcases
      basic hidden_key computed_key nulls_first nulls_last
      floating
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-topn)
    set_tests_properties(pg_distributed_topn PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_topn_bounds --subcases
      offset_past large_limit empty zero duplicate_bag
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-topn)
    set_tests_properties(pg_distributed_topn_bounds PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_topn_consumers --subcases
      join distinct set wide_aggregate wide_window
      nested window_consumer
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-topn)
    set_tests_properties(pg_distributed_topn_consumers PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_topn_deferred --subcases
      hidden_wide_sort hidden_wide_aggregate deferred_case deferred_nested deferred_computed_key
      deferred_reordered deferred_desc
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-topn)
    set_tests_properties(pg_distributed_topn_deferred PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_topn_errors --subcases
      deferred_empty deferred_case_zero deferred_case_offset hidden_decimal_aggregate selected_case_error
      order_case_error
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-topn)
    set_tests_properties(pg_distributed_topn_errors PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_topn_ties --subcases
      ties_cross_peer_boundary ties_aliases ties_multikey ties_desc ties_empty
      ties
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-topn)
    set_tests_properties(pg_distributed_topn_ties PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_limit --subcases
      unordered unordered_past unordered_large sorted nulls
      duplicates middle_project
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-limit)
    set_tests_properties(pg_distributed_limit PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_limit_offset --subcases
      offset_unordered offset_hidden offset_duplicates offset_grouped offset_join
      offset_non_equi offset_middle_project join_after_offset
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-limit)
    set_tests_properties(pg_distributed_limit_offset PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_limit_bounds --subcases
      zero_offset null_offset empty_offset offset_nested offset_only
      offset_past wide empty zero
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-limit)
    set_tests_properties(pg_distributed_limit_bounds PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_limit_worker_coverage --subcases
      offset_worker_coverage
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-limit)
    set_tests_properties(pg_distributed_limit_worker_coverage PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_generators --subcases
      seed_rows seed_negative seed_expression seed_expression_reverse wide_seeds
      seed_empty seed_null
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-generators)
    set_tests_properties(pg_distributed_generators PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_generators_constant --subcases
      constant negative ordinal max_endpoint min_endpoint
      min_step addition_overflow
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-generators)
    set_tests_properties(pg_distributed_generators_constant PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_generators_consumers --subcases
      duplicate_seeds count grouped
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-generators)
    set_tests_properties(pg_distributed_generators_consumers PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_aggregates --subcases
      global grouped computed_groups decimal statistics
      filtered empty empty_grouped nulls
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-aggregates)
    set_tests_properties(pg_distributed_aggregates PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_aggregates_distinct --subcases
      single_distinct multi_distinct distinct_filter
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-aggregates)
    set_tests_properties(pg_distributed_aggregates_distinct PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_aggregates_groups --subcases
      rollup cube repeated_sets empty_sets group_only
      having
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-aggregates)
    set_tests_properties(pg_distributed_aggregates_groups PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_distributed_aggregates_consumers --subcases
      nested wide_result_reordered window_consumer
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distributed-aggregates)
    set_tests_properties(pg_distributed_aggregates_consumers PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_query_scalars --subcases
      joined_numeric_expressions floating_round_to_even numeric_overflow_and_session_recovery integer_arithmetic double_division_as_numeric
      decimal_rounding comparison_operand_binding nullif_and_extrema date_fields
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-scalars)
    set_tests_properties(pg_native_query_scalars PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_scalars_text --subcases
      comparison_with_upper comparison_with_lower lower_and_upper substring length_functions
      trim_functions btrim_dialect ltrim_dialect rtrim_dialect scalar_type_adaptation replace_position_reverse left_and_right concat_null_handling padding_and_repeat
      conditional_text like_null_semantics
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-scalars)
    set_tests_properties(pg_native_query_scalars_text PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_scalars_membership --subcases
      computed_constant_in computed_constant_not_in decimal_list_in decimal_list_not_in
      overflowing_candidate overflowing_candidate_null_probe membership_and_distinct
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-scalars)
    set_tests_properties(pg_native_query_scalars_membership PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_scalars_temporal --subcases
      timestamp_epoch_and_seconds time_epoch_and_microseconds
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-scalars)
    set_tests_properties(pg_native_query_scalars_temporal PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_scalars_prepared --subcases
      scalar_generic_plan scalar_custom_plan
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-scalars)
    set_tests_properties(pg_native_query_scalars_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_joins --subcases
      left_inequality left_disjunction right_inequality right_disjunction full_inequality
      full_disjunction exists_inequality not_exists_inequality grouped_alias_positive grouped_alias_null
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-joins)
    set_tests_properties(pg_native_query_joins PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_joins_left --subcases
      left_equality left_right_on_filter left_right_where_filter left_unmatched_right left_mixed_residual
      left_grouped_right left_grouped_left left_empty_right left_empty_left left_empty_left_aggregate
      left_false_on left_false_on_aggregate left_nonmatching_right_predicate left_ordered_slice left_grouped_ordered_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-joins)
    set_tests_properties(pg_native_query_joins_left PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_joins_right --subcases
      right_equality right_left_on_filter right_left_where_filter right_unmatched_left right_unmatched_right
      right_grouped_left right_grouped_right right_empty_right right_empty_left right_both_empty_aggregate
      right_false_on right_ordered_slice right_grouped_ordered_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-joins)
    set_tests_properties(pg_native_query_joins_right PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_joins_full --subcases
      full_equality full_left_on_filter full_left_where_filter full_unmatched_left full_unmatched_right
      full_grouped_left full_grouped_right full_empty_right full_empty_left full_both_empty_aggregate
      full_false_on full_ordered_slice full_grouped_ordered_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-joins)
    set_tests_properties(pg_native_query_joins_full PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_joins_prepared --subcases
      prepared_outer_join_and_permissions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-joins)
    set_tests_properties(pg_native_query_joins_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_join_keys --subcases
      inner_inequality inner_double_cast inner_case_text inner_bigint_arithmetic inner_fixed_numeric_cast
      left_inequality left_double_cast left_case_text left_bigint_arithmetic left_fixed_numeric_cast
      right_inequality right_double_cast right_case_text right_bigint_arithmetic right_fixed_numeric_cast
      full_inequality full_double_cast full_case_text
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-join-keys)
    set_tests_properties(pg_native_query_join_keys PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_join_keys_boundaries --subcases
      full_bigint_arithmetic full_fixed_numeric_cast full_constant_false full_constant_null inequality_left_filter_on
      inequality_left_filter_where full_empty_right right_empty_left full_empty_aggregate three_way_inequality
      full_inequality_grouping
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-join-keys)
    set_tests_properties(pg_native_query_join_keys_boundaries PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_join_keys_protocol --subcases
      date_expression_keys mixed_decimal_keys ordered_computed_keys prepared_generic_keys prepared_custom_keys
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-join-keys)
    set_tests_properties(pg_native_query_join_keys_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_join_trees --subcases
      inner_left_deep inner_right_deep residual_and_filter full_then_left right_over_left
      right_unmatched left_unmatched inner_group_having outer_group_having right_group
      empty_inner_input empty_full_input empty_right_input empty_left_aggregate bushy_inner
      false_outer_join_condition grouped_false_outer_join_condition empty_outer_where
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-join-trees)
    set_tests_properties(pg_native_query_join_trees PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_join_trees_ordered --subcases
      left_deep_ordered_slice grouped_outer_ordered_slice bushy_ordered_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-join-trees)
    set_tests_properties(pg_native_query_join_trees_ordered PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_join_trees_prepared --subcases
      prepared_join_tree_true_slice prepared_join_tree_false_condition prepared_join_tree_null_condition prepared_join_tree_unbounded_limit
      prepared_join_tree_zero_limit prepared_join_tree_plan_reuse prepared_join_tree_revoke_execute prepared_join_tree_revoke_explain
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-join-trees)
    set_tests_properties(pg_native_query_join_trees_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_inner_join_lineage --subcases
      inner_partition_lineage fixed_probe_hash_writers fixed_probe_pruned_writer
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-inner-join-lineage)
    set_tests_properties(pg_native_query_inner_join_lineage PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_operations --subcases
      intersect_distinct_null_rows chained_except_distinct ordered_except_all intersect_nonempty intersect_empty_left
      intersect_empty_right intersect_both_empty intersect_all_nonempty intersect_all_empty_left intersect_all_empty_right
      intersect_all_both_empty except_nonempty except_empty_left except_empty_right except_both_empty
      except_all_nonempty except_all_empty_left except_all_empty_right except_all_both_empty
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-set-operations)
    set_tests_properties(pg_native_query_set_operations PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_operations_composition --subcases
      intersect_all_then_union_all materialized_except_all grouped_except_all intersect_then_left_join except_all_coerced_integer
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-set-operations)
    set_tests_properties(pg_native_query_set_operations_composition PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_operations_prepared --subcases
      prepared_set_generic prepared_set_custom
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-set-operations)
    set_tests_properties(pg_native_query_set_operations_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_scopes --subcases
      closed_cte_description closed_cte_permissions
      correlated_count_subquery nullable_in_markers repeated_cte_membership empty_cte_membership closed_set_and_outer_binding relation_alias_binding nonrecursive_with recursive_cte_boundaries
      composition_and_ordering distributed_sets_and_union materialized_shared_scope fallible_shared_cte_demand pruned_shared_cte_expression
      grouped_cte_overlap grouped_cte_duplicate grouped_cte_unfiltered
      grouped_cte_integral_avg grouped_cte_float_avg grouped_cte_empty
      grouped_cte_materialized grouped_cte_hidden_key grouped_cte_different_function
      grouped_cte_different_source grouped_cte_distinct grouped_cte_filtered_call
      grouped_cte_fallible grouped_cte_global
      prepared_scope_and_permissions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-scopes)
    set_tests_properties(pg_native_query_scopes PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_ordered_exists --subcases
      duplicate_and_null_build_values empty_build
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-ordered-exists)
    set_tests_properties(pg_native_query_ordered_exists PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_windows_frame_description --subcases
      describe_rows_no_others describe_rows_current_row describe_rows_group describe_rows_ties describe_range_no_others
      describe_range_current_row describe_range_group describe_range_ties describe_groups_no_others describe_groups_current_row
      describe_groups_group describe_groups_ties interval_addition interval_subtraction interval_negation
      null_interval_expression
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-windows)
    set_tests_properties(pg_native_query_windows_frame_description PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_windows --subcases
      partitioned_row_number global_rank global_dense_rank partitioned_rank_rows partitioned_count
      partitioned_bounded_aggregates partitioned_cumulative_sum partitioned_full_sum partitioned_current_count partitioned_following_min
      partitioned_unbounded_max global_row_number mixed_partitions window_over_join window_over_aggregate
      shared_cte_into_window materialized_cte_with_window named_window window_empty_input hot_key_window
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-windows)
    set_tests_properties(pg_native_query_windows PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_windows_frames --subcases
      default_range_count range_following_min groups_bounded_count groups_reversed_empty fractional_rank_global
      fractional_rank_partitioned fractional_rank_unordered fractional_rank_ignores_exclusion filtered_range_ties frame_rows_no_others
      frame_rows_current_row frame_rows_group frame_rows_ties frame_range_no_others frame_range_current_row
      frame_range_group frame_range_ties frame_groups_no_others frame_groups_current_row frame_groups_group
      frame_groups_ties row_number_filter_and_slice rank_order_and_slice
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-windows)
    set_tests_properties(pg_native_query_windows_frames PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_windows_protocol --subcases
      prepared_groups_frame prepared_rows_frame unsupported_window_inputs prepared_window_read_permissions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-windows)
    set_tests_properties(pg_native_query_windows_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_range_numeric --subcases
      numeric_cast_projection numeric_cast_grouping integer_offset_asc integer_offset_desc real_offset_asc
      real_offset_desc fractional_numeric_offset_asc fractional_numeric_offset_desc zero_numeric_offset_asc zero_numeric_offset_desc
      null_numeric_offset_asc null_numeric_offset_desc negative_range_demanded negative_range_empty_source negative_range_limit_zero
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-range)
    set_tests_properties(pg_native_query_range_numeric PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_range_calendar --subcases
      date_month_asc date_month_desc time_hours_asc time_hours_desc timestamp_month_day_asc
      timestamp_month_day_desc timestamptz_day_asc timestamptz_day_desc infinite_interval_bound negative_infinite_interval_bound
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-range)
    set_tests_properties(pg_native_query_range_calendar PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_range --subcases
      partitioned_sum interval_arithmetic mixed_rank reversed_empty materialized_range
      set_range join_range aggregate_then_range null_offset_empty_source
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-range)
    set_tests_properties(pg_native_query_range PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_range_prepared --subcases
      generic_numeric_range custom_numeric_range generic_interval_range custom_interval_range
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-range)
    set_tests_properties(pg_native_query_range_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_range_protocol --subcases
      typed_describe_and_execute prepared_range_permissions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-range)
    set_tests_properties(pg_native_query_range_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_parameters --subcases
      generic_plan_reuse custom_plan_reuse lazy_parameter_expression
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-parameters)
    set_tests_properties(pg_native_query_parameters PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_parameters_bind --subcases
      text_ordinary_match text_null_text text_unicode_and_null_parameters text_null_boolean text_no_matching_rows
      binary_ordinary_match binary_null_text binary_unicode_and_null_parameters binary_null_boolean binary_no_matching_rows
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-parameters)
    set_tests_properties(pg_native_query_parameters_bind PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_types --subcases
      unsupported_text_casts temporal_cast_admission column_cast_admission conditional_type_errors widened_case_types
      widened_conditional_values requires_boolean_predicate bigint_scalar_constant unicode_scalar_constant null_bigint_scalar_constant
      null_text_scalar_constant table_relation_2 table_relation_0 table_cte_2 table_cte_0
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_types PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_types_bound --subcases
      empty_result_preserves_description invalid_float_precision_0 invalid_float_precision_54 bound_smallint bound_integer
      bound_bigint bound_int2 bound_int4 bound_int bound_int8
      bound_float bound_float_1 bound_float_24 bound_float_25 bound_float_53
      bound_float4 bound_float8 bound_decimal bound_dec bound_boolean
      bound_bool bound_text bound_numeric bound_real bound_double_precision
      bound_bytea bound_uuid bound_date bound_time bound_timestamp
      bound_timestamptz bound_time_without_time_zone bound_timestamp_without_time_zone bound_timestamp_with_time_zone
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_types_bound PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_types_joins --subcases
      join_condition_requires_boolean cross_and_natural_restrictions bound_using_joins natural_join_shapes
      join_output_name_resolution values_join_constant_false join_empty_inputs joined_projection
      using_key_type_compatibility joined_relation_alias_visibility
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_types_joins PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_types_relational --subcases
      grouping_aliases grouping_ordinals_and_duplicate_keys sort_ordinals
      ambiguous_sort_aliases distinct_and_distinct_on fetch_first_and_next foldable_pagination
      null_fetch_bounds large_limit_and_offset pagination_rejects_row_column
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_types_relational PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_types_coercion --subcases
      set_coercion_union_all_smallint_integer set_coercion_union_all_integer_bigint set_coercion_union_all_real_double_single_rhs set_coercion_union_all_integer_bigint_null set_coercion_union_smallint_bigint
      set_coercion_union_bigint_smallint set_coercion_union_real_double set_coercion_union_double_real set_coercion_union_distinct_smallint_bigint set_coercion_union_distinct_bigint_smallint
      set_coercion_union_distinct_real_double set_coercion_union_distinct_double_real set_coercion_union_all_smallint_bigint set_coercion_union_all_bigint_smallint set_coercion_union_all_real_double
      set_coercion_union_all_double_real set_coercion_intersect_smallint_bigint set_coercion_intersect_bigint_smallint set_coercion_intersect_real_double set_coercion_intersect_double_real
      set_coercion_intersect_distinct_smallint_bigint set_coercion_intersect_distinct_bigint_smallint set_coercion_intersect_distinct_real_double set_coercion_intersect_distinct_double_real set_coercion_intersect_all_smallint_bigint
      set_coercion_intersect_all_bigint_smallint set_coercion_intersect_all_real_double set_coercion_intersect_all_double_real set_coercion_except_smallint_bigint set_coercion_except_bigint_smallint
      set_coercion_except_real_double set_coercion_except_double_real set_coercion_except_distinct_smallint_bigint set_coercion_except_distinct_bigint_smallint set_coercion_except_distinct_real_double
      set_coercion_except_distinct_double_real set_coercion_except_all_smallint_bigint set_coercion_except_all_bigint_smallint set_coercion_except_all_real_double set_coercion_except_all_double_real
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_set_types_coercion PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_types_empty --subcases
      set_empty_union_empty_left set_empty_union_empty_right set_empty_union_both_empty set_empty_union_distinct_empty_left set_empty_union_distinct_empty_right
      set_empty_union_distinct_both_empty set_empty_union_all_empty_left set_empty_union_all_empty_right set_empty_union_all_both_empty set_empty_intersect_empty_left
      set_empty_intersect_empty_right set_empty_intersect_both_empty set_empty_intersect_distinct_empty_left set_empty_intersect_distinct_empty_right set_empty_intersect_distinct_both_empty
      set_empty_intersect_all_empty_left set_empty_intersect_all_empty_right set_empty_intersect_all_both_empty set_empty_except_empty_left set_empty_except_empty_right
      set_empty_except_both_empty set_empty_except_distinct_empty_left set_empty_except_distinct_empty_right set_empty_except_distinct_both_empty set_empty_except_all_empty_left
      set_empty_except_all_empty_right set_empty_except_all_both_empty
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_set_types_empty PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_types_literals --subcases
      set_literal_union_invalid_left_literal set_literal_union_invalid_right_literal set_literal_union_untyped_nulls set_literal_union_typed_null_right set_literal_union_typed_null_left
      set_literal_union_unknown_left set_literal_union_unknown_right set_literal_union_distinct_invalid_left_literal set_literal_union_distinct_invalid_right_literal set_literal_union_distinct_untyped_nulls
      set_literal_union_distinct_typed_null_right set_literal_union_distinct_typed_null_left set_literal_union_distinct_unknown_left set_literal_union_distinct_unknown_right set_literal_union_all_invalid_left_literal
      set_literal_union_all_invalid_right_literal set_literal_union_all_untyped_nulls set_literal_union_all_typed_null_right set_literal_union_all_typed_null_left set_literal_union_all_unknown_left
      set_literal_union_all_unknown_right set_literal_intersect_invalid_left_literal set_literal_intersect_invalid_right_literal set_literal_intersect_untyped_nulls set_literal_intersect_typed_null_right
      set_literal_intersect_typed_null_left set_literal_intersect_unknown_left set_literal_intersect_unknown_right set_literal_intersect_distinct_invalid_left_literal set_literal_intersect_distinct_invalid_right_literal
      set_literal_intersect_distinct_untyped_nulls set_literal_intersect_distinct_typed_null_right set_literal_intersect_distinct_typed_null_left set_literal_intersect_distinct_unknown_left set_literal_intersect_distinct_unknown_right
      set_literal_intersect_all_invalid_left_literal set_literal_intersect_all_invalid_right_literal set_literal_intersect_all_untyped_nulls set_literal_intersect_all_typed_null_right set_literal_intersect_all_typed_null_left
      set_literal_intersect_all_unknown_left set_literal_intersect_all_unknown_right set_literal_except_invalid_left_literal set_literal_except_invalid_right_literal set_literal_except_untyped_nulls
      set_literal_except_typed_null_right set_literal_except_typed_null_left set_literal_except_unknown_left set_literal_except_unknown_right set_literal_except_distinct_invalid_left_literal
      set_literal_except_distinct_invalid_right_literal set_literal_except_distinct_untyped_nulls set_literal_except_distinct_typed_null_right set_literal_except_distinct_typed_null_left set_literal_except_distinct_unknown_left
      set_literal_except_distinct_unknown_right set_literal_except_all_invalid_left_literal set_literal_except_all_invalid_right_literal set_literal_except_all_untyped_nulls set_literal_except_all_typed_null_right
      set_literal_except_all_typed_null_left set_literal_except_all_unknown_left set_literal_except_all_unknown_right
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_set_types_literals PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_types_decimal --subcases
      set_decimal_union_same_scale set_decimal_union_scale_widen_right_equal set_decimal_union_scale_widen_left_equal set_decimal_union_scale_widen_right_distinct set_decimal_union_scale_widen_left_distinct
      set_decimal_union_bigint_then_decimal set_decimal_union_decimal_then_bigint set_decimal_union_distinct_same_scale set_decimal_union_distinct_scale_widen_right_equal set_decimal_union_distinct_scale_widen_left_equal
      set_decimal_union_distinct_scale_widen_right_distinct set_decimal_union_distinct_scale_widen_left_distinct set_decimal_union_distinct_bigint_then_decimal set_decimal_union_distinct_decimal_then_bigint set_decimal_union_all_same_scale
      set_decimal_union_all_scale_widen_right_equal set_decimal_union_all_scale_widen_left_equal set_decimal_union_all_scale_widen_right_distinct set_decimal_union_all_scale_widen_left_distinct set_decimal_union_all_bigint_then_decimal
      set_decimal_union_all_decimal_then_bigint set_decimal_intersect_same_scale set_decimal_intersect_scale_widen_right_equal set_decimal_intersect_scale_widen_left_equal set_decimal_intersect_scale_widen_right_distinct
      set_decimal_intersect_scale_widen_left_distinct set_decimal_intersect_bigint_then_decimal set_decimal_intersect_decimal_then_bigint set_decimal_intersect_distinct_same_scale set_decimal_intersect_distinct_scale_widen_right_equal
      set_decimal_intersect_distinct_scale_widen_left_equal set_decimal_intersect_distinct_scale_widen_right_distinct set_decimal_intersect_distinct_scale_widen_left_distinct set_decimal_intersect_distinct_bigint_then_decimal set_decimal_intersect_distinct_decimal_then_bigint
      set_decimal_intersect_all_same_scale set_decimal_intersect_all_scale_widen_right_equal set_decimal_intersect_all_scale_widen_left_equal set_decimal_intersect_all_scale_widen_right_distinct set_decimal_intersect_all_scale_widen_left_distinct
      set_decimal_intersect_all_bigint_then_decimal set_decimal_intersect_all_decimal_then_bigint set_decimal_except_same_scale set_decimal_except_scale_widen_right_equal set_decimal_except_scale_widen_left_equal
      set_decimal_except_scale_widen_right_distinct set_decimal_except_scale_widen_left_distinct set_decimal_except_bigint_then_decimal set_decimal_except_decimal_then_bigint set_decimal_except_distinct_same_scale
      set_decimal_except_distinct_scale_widen_right_equal set_decimal_except_distinct_scale_widen_left_equal set_decimal_except_distinct_scale_widen_right_distinct set_decimal_except_distinct_scale_widen_left_distinct set_decimal_except_distinct_bigint_then_decimal
      set_decimal_except_distinct_decimal_then_bigint set_decimal_except_all_same_scale set_decimal_except_all_scale_widen_right_equal set_decimal_except_all_scale_widen_left_equal set_decimal_except_all_scale_widen_right_distinct
      set_decimal_except_all_scale_widen_left_distinct set_decimal_except_all_bigint_then_decimal set_decimal_except_all_decimal_then_bigint
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_set_types_decimal PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_types_floating --subcases
      set_floating_union_real_nan set_floating_union_real_signed_zero set_floating_union_double_nan set_floating_union_double_signed_zero set_floating_union_distinct_real_nan
      set_floating_union_distinct_real_signed_zero set_floating_union_distinct_double_nan set_floating_union_distinct_double_signed_zero set_floating_union_all_real_nan set_floating_union_all_real_signed_zero
      set_floating_union_all_double_nan set_floating_union_all_double_signed_zero set_floating_intersect_real_nan set_floating_intersect_real_signed_zero set_floating_intersect_double_nan
      set_floating_intersect_double_signed_zero set_floating_intersect_distinct_real_nan set_floating_intersect_distinct_real_signed_zero set_floating_intersect_distinct_double_nan set_floating_intersect_distinct_double_signed_zero
      set_floating_intersect_all_real_nan set_floating_intersect_all_real_signed_zero set_floating_intersect_all_double_nan set_floating_intersect_all_double_signed_zero set_floating_except_real_nan
      set_floating_except_real_signed_zero set_floating_except_double_nan set_floating_except_double_signed_zero set_floating_except_distinct_real_nan set_floating_except_distinct_real_signed_zero
      set_floating_except_distinct_double_nan set_floating_except_distinct_double_signed_zero set_floating_except_all_real_nan set_floating_except_all_real_signed_zero set_floating_except_all_double_nan
      set_floating_except_all_double_signed_zero
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_set_types_floating PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_types_temporal --subcases
      set_temporal_union_date_then_timestamp set_temporal_union_timestamp_then_date set_temporal_union_timestamptz_same_instant set_temporal_union_distinct_date_then_timestamp set_temporal_union_distinct_timestamp_then_date
      set_temporal_union_distinct_timestamptz_same_instant set_temporal_union_all_date_then_timestamp set_temporal_union_all_timestamp_then_date set_temporal_union_all_timestamptz_same_instant set_temporal_intersect_date_then_timestamp
      set_temporal_intersect_timestamp_then_date set_temporal_intersect_timestamptz_same_instant set_temporal_intersect_distinct_date_then_timestamp set_temporal_intersect_distinct_timestamp_then_date set_temporal_intersect_distinct_timestamptz_same_instant
      set_temporal_intersect_all_date_then_timestamp set_temporal_intersect_all_timestamp_then_date set_temporal_intersect_all_timestamptz_same_instant set_temporal_except_date_then_timestamp set_temporal_except_timestamp_then_date
      set_temporal_except_timestamptz_same_instant set_temporal_except_distinct_date_then_timestamp set_temporal_except_distinct_timestamp_then_date set_temporal_except_distinct_timestamptz_same_instant set_temporal_except_all_date_then_timestamp
      set_temporal_except_all_timestamp_then_date set_temporal_except_all_timestamptz_same_instant
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_set_types_temporal PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_types_projection --subcases
      set_two_column_union set_two_column_union_distinct set_two_column_union_all set_two_column_intersect set_two_column_intersect_distinct
      set_two_column_intersect_all set_two_column_except set_two_column_except_distinct set_two_column_except_all
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_set_types_projection PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_set_types_errors --subcases
      set_error_union_left_narrower set_error_union_right_narrower set_error_union_incompatible_single_column set_error_union_incompatible_right_second_column set_error_union_incompatible_left_second_column
      set_error_union_right_alias set_error_union_ordinal_out_of_range set_error_union_expression set_error_union_source_qualifier set_error_union_ambiguous_alias
      set_error_union_distinct_left_narrower set_error_union_distinct_right_narrower set_error_union_distinct_incompatible_single_column set_error_union_distinct_incompatible_right_second_column set_error_union_distinct_incompatible_left_second_column
      set_error_union_distinct_right_alias set_error_union_distinct_ordinal_out_of_range set_error_union_distinct_expression set_error_union_distinct_source_qualifier set_error_union_distinct_ambiguous_alias
      set_error_union_all_left_narrower set_error_union_all_right_narrower set_error_union_all_incompatible_single_column set_error_union_all_incompatible_right_second_column set_error_union_all_incompatible_left_second_column
      set_error_union_all_right_alias set_error_union_all_ordinal_out_of_range set_error_union_all_expression set_error_union_all_source_qualifier set_error_union_all_ambiguous_alias
      set_error_intersect_left_narrower set_error_intersect_right_narrower set_error_intersect_incompatible_single_column set_error_intersect_incompatible_right_second_column set_error_intersect_incompatible_left_second_column
      set_error_intersect_right_alias set_error_intersect_ordinal_out_of_range set_error_intersect_expression set_error_intersect_source_qualifier set_error_intersect_ambiguous_alias
      set_error_intersect_distinct_left_narrower set_error_intersect_distinct_right_narrower set_error_intersect_distinct_incompatible_single_column set_error_intersect_distinct_incompatible_right_second_column set_error_intersect_distinct_incompatible_left_second_column
      set_error_intersect_distinct_right_alias set_error_intersect_distinct_ordinal_out_of_range set_error_intersect_distinct_expression set_error_intersect_distinct_source_qualifier set_error_intersect_distinct_ambiguous_alias
      set_error_intersect_all_left_narrower set_error_intersect_all_right_narrower set_error_intersect_all_incompatible_single_column set_error_intersect_all_incompatible_right_second_column set_error_intersect_all_incompatible_left_second_column
      set_error_intersect_all_right_alias set_error_intersect_all_ordinal_out_of_range set_error_intersect_all_expression set_error_intersect_all_source_qualifier set_error_intersect_all_ambiguous_alias
      set_error_except_left_narrower set_error_except_right_narrower set_error_except_incompatible_single_column set_error_except_incompatible_right_second_column set_error_except_incompatible_left_second_column
      set_error_except_right_alias set_error_except_ordinal_out_of_range set_error_except_expression set_error_except_source_qualifier set_error_except_ambiguous_alias
      set_error_except_distinct_left_narrower set_error_except_distinct_right_narrower set_error_except_distinct_incompatible_single_column set_error_except_distinct_incompatible_right_second_column set_error_except_distinct_incompatible_left_second_column
      set_error_except_distinct_right_alias set_error_except_distinct_ordinal_out_of_range set_error_except_distinct_expression set_error_except_distinct_source_qualifier set_error_except_distinct_ambiguous_alias
      set_error_except_all_left_narrower set_error_except_all_right_narrower set_error_except_all_incompatible_single_column set_error_except_all_incompatible_right_second_column set_error_except_all_incompatible_left_second_column
      set_error_except_all_right_alias set_error_except_all_ordinal_out_of_range set_error_except_all_expression set_error_except_all_source_qualifier set_error_except_all_ambiguous_alias
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_set_types_errors PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_types_projection --subcases
      star_source_visibility values_type_and_width_errors all_null_cte_types empty_union_and_cte_projection
      expanded_projection_metadata timestamp_and_numeric_output_types decimal_scalar_subqueries temporal_case_outputs
      typed_text_date_conversion
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_types_projection PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_types_conversion --subcases
      bigint_to_text_exactness integer_boundary_casts floating_and_numeric_to_integers typed_non_numeric_values decimal_scale_aliases
      numeric_maximum_scale narrow_numeric_rounding prepared_numeric_limit varchar_cast_admission
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_types_conversion PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_types_numeric_conversion --subcases
      smallint_to_smallint smallint_to_integer smallint_to_bigint smallint_to_numeric smallint_to_real
      smallint_to_double integer_to_smallint integer_to_integer integer_to_bigint integer_to_numeric
      integer_to_real integer_to_double bigint_to_smallint bigint_to_integer bigint_to_bigint
      bigint_to_numeric bigint_to_real bigint_to_double numeric_to_smallint numeric_to_integer
      numeric_to_bigint numeric_to_numeric numeric_to_real numeric_to_double real_to_smallint
      real_to_integer real_to_bigint real_to_numeric real_to_real real_to_double
      double_to_smallint double_to_integer double_to_bigint double_to_numeric double_to_real
      double_to_double bigint_above_float_exact_limit_to_numeric bigint_min_to_numeric numeric_above_float_exact_limit_to_bigint numeric_to_bigint_max
      bigint_above_float_exact_limit_to_text
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_types_numeric_conversion PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_types_conversion_errors --subcases
      invalid_integer_text invalid_date_text invalid_date_1900_02_29 invalid_date_2024_04_31 invalid_date_2024_13_01
      smallint_lower_overflow smallint_upper_overflow integer_lower_overflow integer_upper_overflow bigint_lower_overflow
      bigint_upper_overflow decimal_rounding_overflow
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_types_conversion_errors PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_types_protocol --subcases
      prepared_date_conversion derived_sum_description text_binary_and_mixed_typed_parameters
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-types)
    set_tests_properties(pg_native_query_types_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_aggregates --subcases
      global_count_state_plans joined_count_state_plans joined_grouped_topk joined_grouped_topk_aqe_off joined_grouped_topk_states_off joined_grouped_topk_aqe_and_states_off final_cast_overflow_demand closed_grouping_source_safety closed_grouping_hash_join_safety
      closed_grouping_broadcast_and_nested_loop_safety expanded_grouping_state_execution mixed_global_sum_and_distinct cached_statistical_function_permissions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-aggregates)
    set_tests_properties(pg_native_query_aggregates PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_aggregates_composition --subcases
      merge_overlapping_counts merge_join_counts merge_empty_counts keep_throwable_count_filter
      keep_distinct_count_sources keep_nullable_count_argument keep_different_join_keys
      duplicate_count_outputs conditional_argument_roots count_in_having_and_order window_sum_of_counts cross_join_independent_counts nullable_source_selection
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-aggregates)
    set_tests_properties(pg_native_query_aggregates_composition PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_aggregates_statistics --subcases
      distinct_global distinct_grouped global_statistics distinct_statistics grouped_statistics
      empty_statistics grouped_filters grouped_distinct_filters min_max_distinct filtered_statistics
      grouped_boolean grouped_filtered_boolean statistical_aliases joined_distinct materialized_grouped_distinct
      set_distinct_counts ordered_distinct_grouping
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-aggregates)
    set_tests_properties(pg_native_query_aggregates_statistics PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_aggregates_prepared --subcases
      prepared_filters_generic prepared_filters_custom
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-aggregates)
    set_tests_properties(pg_native_query_aggregates_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_grouping_sets --subcases
      rollup_values rollup_empty duplicate_grouping_sets fallible_filtered_sum decimal_rollup
      nested_grouping_sets rollup_distinct_filter_statistics window_over_grouping_sets duplicate_grand_totals duplicate_empty_grand_totals
      empty_sets_having empty_grouping_tuple cube_grouping_mask ordinary_grouping
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-grouping-sets)
    set_tests_properties(pg_native_query_grouping_sets PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_grouping_sets_composition --subcases
      single_grouping_set materialized_plain_grouping inline_rollup materialized_rollup rollup_except_empty
      row_number_after_rollup shared_scalar_aggregate_boundaries finite_window_upstream_demand topn_and_grouping_upstream_rules
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-grouping-sets)
    set_tests_properties(pg_native_query_grouping_sets_composition PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_grouping_sets_boundaries --subcases
      oversized_grouping_safe_plan native_keyed_fallback
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-grouping-sets)
    set_tests_properties(pg_native_query_grouping_sets_boundaries PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_grouping_sets_protocol --subcases
      prepared_grouping_generic prepared_grouping_custom grouping_protocol_description cached_grouping_permission_revocation
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-grouping-sets)
    set_tests_properties(pg_native_query_grouping_sets_protocol PROPERTIES TIMEOUT 180)
    # The runner reads literal case IDs from source before CMake expands variables.
    lemo_add_e2e_workflows(pg_native_query_counts_arity_aggregate --subcases
      aggregate_arity_4_to_7 aggregate_arity_8_to_11 aggregate_arity_12_to_15 aggregate_arity_16_to_19
      aggregate_arity_20_to_23 aggregate_arity_24_to_27 aggregate_arity_28_to_31 aggregate_arity_32_to_35
      aggregate_arity_36_to_39 aggregate_arity_40_to_43 aggregate_arity_44_to_47 aggregate_arity_48_to_51
      aggregate_arity_52_to_55 aggregate_arity_56_to_59 aggregate_arity_60_to_63 aggregate_arity_64_to_67
      aggregate_arity_68_to_71 aggregate_arity_72_to_75 aggregate_arity_76_to_79 aggregate_arity_80_to_83
      aggregate_arity_84_to_87 aggregate_arity_88_to_91 aggregate_arity_92_to_95 aggregate_arity_96_to_99
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-counts)
    set_tests_properties(pg_native_query_counts_arity_aggregate PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_counts_arity_window --subcases
      window_arity_2_to_9 window_arity_10_to_17 window_arity_18_to_25 window_arity_26_to_33
      window_arity_34_to_41 window_arity_42_to_49 window_arity_50_to_57 window_arity_58_to_65
      window_arity_66_to_73 window_arity_74_to_81 window_arity_82_to_89 window_arity_90_to_97
      window_arity_98_to_100
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-counts)
    set_tests_properties(pg_native_query_counts_arity_window PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_counts_arity_distinct --subcases
      distinct_arity_4_to_7 distinct_arity_8_to_11 distinct_arity_12_to_15 distinct_arity_16_to_19
      distinct_arity_20_to_23 distinct_arity_24_to_27 distinct_arity_28_to_31 distinct_arity_32_to_35
      distinct_arity_36_to_39 distinct_arity_40_to_43 distinct_arity_44_to_47 distinct_arity_48_to_51
      distinct_arity_52_to_55 distinct_arity_56_to_59 distinct_arity_60_to_63 distinct_arity_64_to_67
      distinct_arity_68_to_71 distinct_arity_72_to_75 distinct_arity_76_to_79 distinct_arity_80_to_83
      distinct_arity_84_to_87 distinct_arity_88_to_91 distinct_arity_92_to_95 distinct_arity_96_to_99
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-counts)
    set_tests_properties(pg_native_query_counts_arity_distinct PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_counts --subcases
      quadruple_count quadruple_distinct quadruple_window pair_forward_default pair_forward_all
      pair_forward_distinct pair_reverse_default pair_reverse_all pair_reverse_distinct triple_default
      triple_all triple_distinct triple_empty_default triple_empty_all triple_empty_distinct
      hundred_grouped hundred_grouped_distinct hundred_partitioned_window window_rejects_101_arguments
      hundred_argument_count_and_distinct rejects_more_than_100_arguments
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-counts)
    set_tests_properties(pg_native_query_counts PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_counts_results --subcases
      pair_global pair_grouped pair_rollup pair_empty triple_global
      triple_grouped triple_rollup triple_empty regression_global regression_grouped
      regression_rollup regression_empty false_and_null_filter materialized_grouped_count ordered_grouped_count
      except_all_count joined_count
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-counts)
    set_tests_properties(pg_native_query_counts_results PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_counts_windows --subcases
      window_rows_neighbors window_groups_exclude_group floating_regr_count_distinct
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-counts)
    set_tests_properties(pg_native_query_counts_windows PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_counts_protocol --subcases
      prepared_count_generic prepared_count_custom extended_protocol_bigint_description cached_multi_count_permissions cached_regr_count_permissions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-counts)
    set_tests_properties(pg_native_query_counts_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_aggregate_execution --subcases
      aggregate_overflow_cleanup native_sum_type_and_narrowing direct_bigint_to_text_binding real_and_double_aggregate_types prepared_aggregate
      prepared_grouped_nulls joined_aggregate_overflow_and_recovery
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-aggregate-execution)
    set_tests_properties(pg_native_query_aggregate_execution PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_aggregate_execution_decimal --subcases
      decimal_average decimal_average_empty decimal_average_null decimal_average_grouped decimal_average_count_reuse
      decimal_average_sum_reuse decimal_average_distinct decimal_average_filter
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-aggregate-execution)
    set_tests_properties(pg_native_query_aggregate_execution_decimal PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_aggregate_execution_join --subcases
      joined_global_merge joined_grouped_merge joined_two_group_keys joined_count_by_amount joined_nullable_group
      joined_boolean_group joined_having_empty joined_global_empty joined_grouped_empty joined_global_having
      joined_null_amount joined_global_count joined_grouped_min_having joined_grouping_reuses_partition joined_distinct_count
      joined_filtered_count joined_rollup joined_nullable_source joined_empty_source
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-aggregate-execution)
    set_tests_properties(pg_native_query_aggregate_execution_join PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_native_query_aggregate_execution_distinct --subcases
      distinct_with_sum_all distinct_with_sum_null_key distinct_with_sum_empty
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-query-aggregate-execution)
    set_tests_properties(pg_native_query_aggregate_execution_distinct PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_session_guc --subcases
      guc_savepoint_rollback guc_session_and_local_commit guc_set_default
      guc_savepoint_release guc_obsolete_names
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>)
    lemo_add_e2e_workflows(pg_resident_tpcds_local --scenario
      selected_tpcds_observation
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case tpcds-local)
    set_tests_properties(pg_resident_tpcds_local PROPERTIES TIMEOUT 7200)
    lemo_add_e2e_workflows(pg_resident --subcases
      two_worker_query_acceptance
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --worker-replacement-fixture $<TARGET_FILE:worker_replacement_fixture>)
    set_tests_properties(pg_resident pg_resident_session_guc PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_grouping_series --subcases
      series_rollup series_cube series_empty_rollup series_duplicate_grouping_sets series_having_rollup
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case grouping-series)
    set_tests_properties(pg_grouping_series PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_simple_case_nested --subcases
      value_in_else input_expression null_when_skips_branch earlier_when_skips_later_expression prefix_skips_error
      rollup_input_expression
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case simple-case-nested)
    set_tests_properties(pg_simple_case_nested PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_simple_case_nested_errors --subcases
      input_expression_cardinality when_expression_cardinality else_branch_cardinality
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case simple-case-nested)
    set_tests_properties(pg_simple_case_nested_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_conditional_nested_cardinality --subcases
      case_prefix_skips_error case_value_branch coalesce_skips_fallback coalesce_demands_fallback and_skips_rhs
      or_skips_rhs rollup_coalesce case_null_test nullable_and
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case conditional-nested-cardinality)
    set_tests_properties(pg_conditional_nested_cardinality PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_conditional_nested_cardinality_errors --subcases
      case_value_cardinality coalesce_fallback_cardinality case_predicate_cardinality nullable_and_cardinality
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case conditional-nested-cardinality)
    set_tests_properties(pg_conditional_nested_cardinality_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_partition_window_prefix --subcases
      lag_offset ntile_bucket sum_prefix filtered_lag_offset filtered_count
      first_value mixed_full_count_and_lag ntile_compound_partition
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case partition-window-prefix)
    set_tests_properties(pg_partition_window_prefix PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_partition_window_prefix_errors --subcases
      lag_division_error invalid_ntile_and_recovery incompatible_partition_order_gate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case partition-window-prefix)
    set_tests_properties(pg_partition_window_prefix_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_filtered_window_aggregate --subcases
      ntile_null_or_late_zero ntile_uses_first_bucket sum_finite_prefix count_finite_prefix sum_with_filter
      exclude_current_row
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case filtered-window-aggregate)
    set_tests_properties(pg_filtered_window_aggregate PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_filtered_window_aggregate_errors --subcases
      ntile_demands_skipped_row sum_current_row_error full_frame_demands_tail_error
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case filtered-window-aggregate)
    set_tests_properties(pg_filtered_window_aggregate_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_filtered_window_prefix --subcases
      lag lead first_value last_value nth_value
      compound_filter lag_null_offset large_series_slice
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case filtered-window-prefix)
    set_tests_properties(pg_filtered_window_prefix PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_filtered_window_prefix_errors --subcases
      skipped_input_still_demands_offset longer_prefix_demands_tail_offset output_dependent_filter_gate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case filtered-window-prefix)
    set_tests_properties(pg_filtered_window_prefix_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_grouped_nested_cardinality --subcases
      grouped_count rollup nested_empty_results prefix_skips_error nullable_values
      grouped_having
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case grouped-nested-cardinality)
    set_tests_properties(pg_grouped_nested_cardinality PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_grouped_nested_cardinality_errors --subcases
      prefix_demands_cardinality
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case grouped-nested-cardinality)
    set_tests_properties(pg_grouped_nested_cardinality_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_implicit_partition_prefix --subcases
      lag_offset ntile_bucket sum_prefix filtered_lag_offset filtered_count
      first_value mixed_full_count_and_lag ntile_compound_partition
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case implicit-partition-prefix)
    set_tests_properties(pg_implicit_partition_prefix PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_implicit_partition_prefix_errors --subcases
      lag_division_error invalid_ntile_and_recovery incompatible_partition_order_gate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case implicit-partition-prefix)
    set_tests_properties(pg_implicit_partition_prefix_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_window_consumer_audit --subcases
      filtered_stop filtered_skipped_error partitioned_stop
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-consumer-audit)
    set_tests_properties(pg_window_consumer_audit PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_typed_scalar_uuid --subcases
      uuid_projection uuid_grouped uuid_distinct uuid_inline_cte_limit uuid_duplicate_cardinality
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case typed-scalar)
    set_tests_properties(pg_typed_scalar_uuid PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_typed_scalar_bytea --subcases
      bytea_projection bytea_grouped bytea_distinct bytea_inline_cte_limit bytea_duplicate_cardinality
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case typed-scalar)
    set_tests_properties(pg_typed_scalar_bytea PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_nested_scalar --subcases
      nested_max count_empty_input restricted_max coalesce_prefix inline_cte
      nullable_duplicates
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case nested-scalar)
    set_tests_properties(pg_nested_scalar PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_nested_scalar_errors --subcases
      outer_scalar_multiple_rows
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case nested-scalar)
    set_tests_properties(pg_nested_scalar_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_correlated_quantified --subcases
      equal_any not_equal_any less_any less_equal_any greater_all
      greater_equal_all equal_all not_equal_all in not_in literal_quantified_targets
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case correlated-quantified)
    set_tests_properties(pg_correlated_quantified PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_correlated_quantified_filter --subcases
      filter_in filter_not_less_all filter_unknown_any table_correlated_any_all
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case correlated-quantified)
    set_tests_properties(pg_correlated_quantified_filter PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_closeout_audit --subcases
      offset_lag offset_lead correlated_any correlated_all nested_exists
      nested_scalar scalar_uuid scalar_blob
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case closeout-audit)
    set_tests_properties(pg_closeout_audit PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_correlated_top_one --subcases
      ascending_scalar descending_scalar offset_zero offset_null
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case correlated-top-one)
    set_tests_properties(pg_correlated_top_one PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_correlated_top_one_quantified --subcases
      in not_in less_any greater_equal_all
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case correlated-top-one)
    set_tests_properties(pg_correlated_top_one_quantified PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_correlated_top_one_composition --subcases
      distinct_top_one grouped_top_one materialized_rhs rollup_top_one throwing_projection_gate
      throwing_order_gate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case correlated-top-one)
    set_tests_properties(pg_correlated_top_one_composition PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_postgroup_quantified --subcases
      plain_in plain_not_in plain_less_any plain_greater_equal_all distinct_on_in
      distinct_on_not_in distinct_on_less_any distinct_on_greater_equal_all aggregate_distinct_on_in aggregate_distinct_on_not_in
      aggregate_distinct_on_less_any aggregate_distinct_on_greater_equal_all
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case postgroup-quantified)
    set_tests_properties(pg_postgroup_quantified PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_postgroup_quantified_composition --subcases
      rollup_key rollup_coalesced_key having_distinct_on count_in_projection count_in_having
      materialized_rhs empty_rollup min_operand max_operand filtered_count_operand
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case postgroup-quantified)
    set_tests_properties(pg_postgroup_quantified_composition PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_grouped_distinct --subcases
      scalar_ascending scalar_descending group_key_projection grouped_count_having rollup_scalar
      materialized_rhs grouped_cardinality_error
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case grouped-distinct)
    set_tests_properties(pg_grouped_distinct PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_grouped_distinct_quantified --subcases
      in not_in less_any greater_equal_all
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case grouped-distinct)
    set_tests_properties(pg_grouped_distinct_quantified PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_mixed_distinct --subcases
      smallint_integer_scalar smallint_integer_membership integer_smallint_scalar integer_smallint_membership integer_bigint_scalar
      integer_bigint_membership bigint_integer_scalar bigint_integer_membership numeric_bigint_scalar numeric_bigint_membership
      bigint_numeric_scalar bigint_numeric_membership
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case mixed-distinct)
    set_tests_properties(pg_mixed_distinct PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_mixed_distinct_boundaries --subcases
      bigint_min_decimal_scalar bigint_min_decimal_any smallint_min smallint_max integer_min
      integer_max narrowing_key_gate smallint_overflow
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case mixed-distinct)
    set_tests_properties(pg_mixed_distinct_boundaries PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_distinct_quantified --subcases
      asc_equal_any asc_not_equal_all asc_less_any asc_greater_equal_all asc_in
      asc_not_in desc_equal_any desc_not_equal_all desc_less_any desc_greater_equal_all
      desc_in desc_not_in
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distinct-quantified)
    set_tests_properties(pg_distinct_quantified PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_distinct_quantified_composition --subcases
      materialized_rhs throwing_projection_gate floating_key_gate distinct_on_with_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distinct-quantified)
    set_tests_properties(pg_distinct_quantified_composition PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_distinct_scalar --subcases
      correlate_id boolean_desc boolean_asc rollup_scalar inline_rhs
      null_first_winner materialized_rhs compound_key unneeded_case_branch
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distinct-scalar)
    set_tests_properties(pg_distinct_scalar PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_distinct_scalar_errors --subcases
      multiple_labels duplicate_payload_different_groups null_payload_different_groups
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distinct-scalar)
    set_tests_properties(pg_distinct_scalar_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_mixed_numeric_quantified --subcases
      equal_any less_any greater_equal_all not_equal_all global_max_any
      integer_in_decimal grouped_outer_operand scalar_decimal_key_coercion
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case mixed-numeric-quantified)
    set_tests_properties(pg_mixed_numeric_quantified PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_mixed_numeric_quantified_boundaries --subcases
      smallint_min_decimal bigint_min_decimal nullable_group_key constant_group_nonempty constant_group_empty
      narrowing_key_gate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case mixed-numeric-quantified)
    set_tests_properties(pg_mixed_numeric_quantified_boundaries PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_grouped_quantified --subcases
      equal_any not_equal_any less_any greater_equal_all equal_all
      not_equal_all with_null_candidates having_count_greater_than_one
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case grouped-quantified)
    set_tests_properties(pg_grouped_quantified PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_grouped_quantified_composition --subcases
      compound_group_count rollup_outer_count filter_by_membership multi_key_count rollup_coalesced_key
      text_max decimal38_max outer_filter_and_aggregate_operand non_equality_gate rounding_cast_gate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case grouped-quantified)
    set_tests_properties(pg_grouped_quantified_composition PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_aggregate_operand_quantified --subcases
      nonempty_input_duplicates_and_null nonempty_input_nonmatch_and_null nonempty_input_nonmatch_only nonempty_input_null_only nonempty_input_empty_rhs
      empty_input_duplicates_and_null empty_input_nonmatch_and_null empty_input_nonmatch_only empty_input_null_only empty_input_empty_rhs
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-operand-quantified)
    set_tests_properties(pg_aggregate_operand_quantified PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_aggregate_quantified --subcases
      equal_any not_equal_any less_any greater_equal_all equal_all
      not_equal_all empty_count empty_min empty_max
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-quantified)
    set_tests_properties(pg_aggregate_quantified PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_aggregate_quantified_composition --subcases
      grouped_outer_operand scalar_all_filter count_and_max_over_values having_nonempty_table_source having_nonempty_values_source
      having_empty_table_source having_empty_values_source having_count_gt_one_table_source having_count_gt_one_values_source rollup_having_operand
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-quantified)
    set_tests_properties(pg_aggregate_quantified_composition PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_parameter_slice --subcases
      force_custom_plan_scalar force_custom_plan_quantified force_custom_plan_aggregate force_custom_plan_having force_custom_plan_exists
      force_generic_plan_scalar force_generic_plan_quantified force_generic_plan_aggregate force_generic_plan_having force_generic_plan_exists
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case parameter-slice)
    set_tests_properties(pg_parameter_slice PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_parameter_slice_bounds --subcases
      force_custom_plan_absent force_custom_plan_large force_custom_plan_ordered force_custom_plan_empty force_custom_plan_case
      force_generic_plan_absent force_generic_plan_large force_generic_plan_ordered force_generic_plan_empty force_generic_plan_case
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case parameter-slice)
    set_tests_properties(pg_parameter_slice_bounds PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_parameter_slice_composition --subcases
      force_custom_plan_distinct force_custom_plan_distincton force_custom_plan_groups force_custom_plan_ties force_custom_plan_rollup
      force_custom_plan_control force_generic_plan_distinct force_generic_plan_distincton force_generic_plan_groups force_generic_plan_ties
      force_generic_plan_rollup force_generic_plan_control
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case parameter-slice)
    set_tests_properties(pg_parameter_slice_composition PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_parameter_prefix --subcases
      force_custom_plan_prefix force_generic_plan_prefix
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case parameter-prefix)
    set_tests_properties(pg_parameter_prefix PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_parameter_acl --subcases
      cached_column_revoke
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case parameter-acl)
    set_tests_properties(pg_parameter_acl PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_parameter_acl_decimal --subcases
      exact_numeric38_slice
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case parameter-acl)
    set_tests_properties(pg_parameter_acl_decimal PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_global_aggregate_slice --subcases
      limit_one_scalar_count_min limit_one_having_in limit_one_having_not_in limit_one_rollup_exists limit_zero_scalar_count_min
      limit_zero_having_in limit_zero_having_not_in limit_zero_rollup_exists limit_with_offset_scalar_count_min limit_with_offset_having_in
      limit_with_offset_having_not_in limit_with_offset_rollup_exists limit_all_null_offset_scalar_count_min limit_all_null_offset_having_in limit_all_null_offset_having_not_in
      limit_all_null_offset_rollup_exists offset_only_scalar_count_min offset_only_having_in offset_only_having_not_in offset_only_rollup_exists
      fetch_with_ties_scalar_count_min fetch_with_ties_having_in fetch_with_ties_having_not_in fetch_with_ties_rollup_exists
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case global-aggregate-slice)
    set_tests_properties(pg_global_aggregate_slice PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_global_aggregate_slice_admission --subcases
      sum_gate throwing_min_gate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case global-aggregate-slice)
    set_tests_properties(pg_global_aggregate_slice_admission PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_correlated_slice --subcases
      scalar_limit_and_offset
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case correlated-slice)
    set_tests_properties(pg_correlated_slice PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_correlated_slice_membership --subcases
      membership_limit_and_offset membership_offset_only membership_limit_all membership_with_ties membership_offset_with_ties
      membership_zero_with_ties ties_with_different_sort_key ties_include_multiple_peers exact_decimal_membership
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case correlated-slice)
    set_tests_properties(pg_correlated_slice_membership PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_correlated_slice_composition --subcases
      scalar_distinct_offset scalar_distinct_on_offset scalar_grouped_offset materialized_rhs rollup_membership
      max_limit_membership saturated_offset outer_sort_limits_scalar_demand zero_limit_scalar row_number_rhs
      rank_rhs exact_decimal_scalar
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case correlated-slice)
    set_tests_properties(pg_correlated_slice_composition PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_correlated_slice_errors --subcases
      limit_cardinality ties_cardinality zero_limit_column_acl zero_limit_function_acl
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case correlated-slice)
    set_tests_properties(pg_correlated_slice_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_nested_slice_distinct --subcases
      hashagg_on_force_custom_plan_duplicates hashagg_on_force_custom_plan_ordered hashagg_on_force_custom_plan_null_and_value hashagg_on_force_custom_plan_empty hashagg_on_force_custom_plan_unselected
      hashagg_on_force_custom_plan_third_row hashagg_on_force_custom_plan_first_limit hashagg_on_force_generic_plan_duplicates hashagg_on_force_generic_plan_ordered hashagg_on_force_generic_plan_null_and_value
      hashagg_on_force_generic_plan_empty hashagg_on_force_generic_plan_unselected hashagg_on_force_generic_plan_third_row hashagg_on_force_generic_plan_first_limit hashagg_off_force_custom_plan_duplicates
      hashagg_off_force_custom_plan_ordered hashagg_off_force_custom_plan_null_and_value hashagg_off_force_custom_plan_empty hashagg_off_force_custom_plan_unselected hashagg_off_force_custom_plan_third_row
      hashagg_off_force_custom_plan_first_limit hashagg_off_force_generic_plan_duplicates hashagg_off_force_generic_plan_ordered hashagg_off_force_generic_plan_null_and_value hashagg_off_force_generic_plan_empty
      hashagg_off_force_generic_plan_unselected hashagg_off_force_generic_plan_third_row hashagg_off_force_generic_plan_first_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case nested-slice-distinct)
    set_tests_properties(pg_nested_slice_distinct PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_nested_slice_distinct_decimal --subcases
      force_custom_plan_numeric38_cte_copy force_generic_plan_numeric38_cte_copy
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case nested-slice-distinct)
    set_tests_properties(pg_nested_slice_distinct_decimal PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_nested_distinct_hash --subcases
      hashagg_on_force_custom_plan_duplicates hashagg_on_force_custom_plan_ordered hashagg_on_force_custom_plan_null_and_value hashagg_on_force_custom_plan_empty hashagg_on_force_custom_plan_unselected
      hashagg_on_force_custom_plan_third_row hashagg_on_force_custom_plan_first_limit hashagg_on_force_generic_plan_duplicates hashagg_on_force_generic_plan_ordered hashagg_on_force_generic_plan_null_and_value
      hashagg_on_force_generic_plan_empty hashagg_on_force_generic_plan_unselected hashagg_on_force_generic_plan_third_row hashagg_on_force_generic_plan_first_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case nested-distinct-hash)
    set_tests_properties(pg_nested_distinct_hash PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_nested_distinct_hash_decimal --subcases
      force_custom_plan_numeric38_cte_copy force_generic_plan_numeric38_cte_copy
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case nested-distinct-hash)
    set_tests_properties(pg_nested_distinct_hash_decimal PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_derived_slice_demand --subcases
      force_custom_plan_depth_1_case force_custom_plan_depth_1_coalesce force_custom_plan_depth_1_boolean force_custom_plan_depth_3_case force_custom_plan_depth_3_coalesce
      force_custom_plan_depth_3_boolean force_custom_plan_depth_5_case force_custom_plan_depth_5_coalesce force_custom_plan_depth_5_boolean force_generic_plan_depth_1_case
      force_generic_plan_depth_1_coalesce force_generic_plan_depth_1_boolean force_generic_plan_depth_3_case force_generic_plan_depth_3_coalesce force_generic_plan_depth_3_boolean
      force_generic_plan_depth_5_case force_generic_plan_depth_5_coalesce force_generic_plan_depth_5_boolean
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case derived-slice-demand)
    set_tests_properties(pg_derived_slice_demand PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_derived_slice_demand_errors --subcases
      force_custom_plan_demanded_projection force_generic_plan_demanded_projection recursive_cte_rejected write_cte_rejected
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case derived-slice-demand)
    set_tests_properties(pg_derived_slice_demand_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_cte_slice_demand --subcases
      force_custom_plan_case force_custom_plan_coalesce force_custom_plan_boolean force_custom_plan_explicit force_custom_plan_columnalias
      force_custom_plan_one_row force_custom_plan_mapped force_generic_plan_case force_generic_plan_coalesce force_generic_plan_boolean
      force_generic_plan_explicit force_generic_plan_columnalias force_generic_plan_one_row force_generic_plan_mapped
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case cte-slice-demand)
    set_tests_properties(pg_cte_slice_demand PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_cte_slice_demand_errors --subcases
      force_custom_plan_demand force_custom_plan_materialized force_generic_plan_demand force_generic_plan_materialized
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case cte-slice-demand)
    set_tests_properties(pg_cte_slice_demand_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_slice_combination_audit --subcases
      inline shared set join inline_unread
      nested shared_prefix shared_unread
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case slice-combination-audit)
    set_tests_properties(pg_slice_combination_audit PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_constant_slice_membership --subcases
      membership_add_subtract membership_division_modulo membership_multiply_and_negate membership_max_bigint membership_null_offset
      membership_null_limit membership_min_bigint_modulo membership_narrow_addition
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case constant-slice)
    set_tests_properties(pg_constant_slice_membership PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_constant_slice_scalar --subcases
      scalar_count_add_subtract scalar_count_division_modulo scalar_count_multiply_and_negate scalar_count_max_bigint scalar_count_null_offset
      scalar_count_null_limit scalar_count_min_bigint_modulo scalar_count_narrow_addition
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case constant-slice)
    set_tests_properties(pg_constant_slice_scalar PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_constant_slice_errors --subcases
      division_by_zero int_overflow bigint_overflow bigint_division_overflow smallint_overflow
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case constant-slice)
    set_tests_properties(pg_constant_slice_errors PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_decimal --subcases
      source_precision_and_scale ordered_slice_preserves_decimal null_price_filter decimal_aggregates
      empty_decimal_aggregates decimal_arithmetic observed_projection_typmod numeric_projection_binding decimal_sum_overflow
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-decimal-bindings)
    set_tests_properties(pg_resident_decimal PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_decimal_mapping --subcases
      wrong_precision_restore wrong_scale_restore unconstrained_numeric_restore
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-decimal-bindings)
    set_tests_properties(pg_resident_decimal_mapping PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_pinned_queries --subcases
      q96_duplicates_and_null_join_keys q19_original_source_types
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-pinned-queries)
    set_tests_properties(pg_resident_pinned_queries PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_statistics_contract --subcases
      footer_complete_null_filter footer_complete_empty_range footer_missing_null_filter footer_missing_empty_range scan_policy_metadata
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case statistics-contract)
    set_tests_properties(pg_statistics_contract PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_statistics_contract_admission --subcases
      removed_option_on removed_option_off
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case statistics-contract)
    set_tests_properties(pg_statistics_contract_admission PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_optimizer --subcases
      money_left_input money_right_input variable_width_payload nested_ordered_results
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case optimizer)
    set_tests_properties(pg_optimizer PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_optimizer_aqe --subcases
      unknown_rule_rejection rule_off master_off coalesce_rule tracing_off
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case optimizer)
    set_tests_properties(pg_optimizer_aqe PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_optimizer_next --subcases
      four_way_join_explain_and_pg_rows four_way_shuffle four_way_auto_and_retired_resume four_way_cbo
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case optimizer-next)
    set_tests_properties(pg_optimizer_next PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_optimizer_next_alternatives --subcases
      non-equi-join-cost non-equi-join-equality-candidate exported-group-state
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case optimizer-next)
    set_tests_properties(pg_optimizer_next_alternatives PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_optimizer_next_rows --subcases
      range empty date outer full
      null-safe
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case optimizer-next)
    set_tests_properties(pg_optimizer_next_rows PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_join_using_inner --subcases
      inner_single_key inner_compound_key inner_natural inner_qualified_keys inner_joined_alias
      inner_empty_left inner_empty_right
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case join-using)
    set_tests_properties(pg_join_using_inner PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_join_using_left --subcases
      left_single_key left_compound_key left_natural left_qualified_keys left_joined_alias
      left_empty_left left_empty_right
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case join-using)
    set_tests_properties(pg_join_using_left PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_join_using_right --subcases
      right_single_key right_compound_key right_natural right_qualified_keys right_joined_alias
      right_empty_left right_empty_right
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case join-using)
    set_tests_properties(pg_join_using_right PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_join_using_full --subcases
      full_single_key full_compound_key full_natural full_qualified_keys full_joined_alias
      full_empty_left full_empty_right full_join_duplicate_and_unmatched_row_bag
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case join-using)
    set_tests_properties(pg_join_using_full PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_join_using_composition --subcases
      all_columns_using natural_self_join natural_no_shared_columns natural_full_join_no_shared_columns_with_empty_rhs three_way_full_join
      aliased_full_join_as_input three_way_derived_key sliced_join grouped_join materialized_join_reference
      window_over_join decimal_key_coercion division_key grouped_inputs aggregated_key
      mixed_integer_and_derived_key both_inputs_empty using_alias_on_merged_key
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case join-using)
    set_tests_properties(pg_join_using_composition PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_join_using_protocol --subcases
      describe_compound_key describe_division_key describe_aggregate_key prepared_threshold_and_null merged_key_acl_and_cached_revoke
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case join-using)
    set_tests_properties(pg_join_using_protocol PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_join_using_admission --subcases
      missing_using_column duplicate_using_column ambiguous_input_column
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case join-using)
    set_tests_properties(pg_join_using_admission PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_distinct_on --subcases
      right_key_desc nulls_first_descending_keys hidden_distinct_key compound_keys key_only
      empty_result left_source boolean_key_slice lower_text_key integer_division_key
      constant_key duplicate_output_labels single_key_filter decimal_key projected_uppercase
      ordinary_distinct_control explicit_whole_row_winners unordered_member_per_key tied_winner_is_input_row
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distinct-on)
    set_tests_properties(pg_distinct_on PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_distinct_on_composition --subcases
      window_then_distinct distinct_after_aggregate derived_filter_and_slice nested_distinct materialized_distinct_self_join
      union_opposite_winners full_join_merged_key
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distinct-on)
    set_tests_properties(pg_distinct_on_composition PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_distinct_on_protocol --subcases
      describe_hidden_key describe_window_projection describe_duplicate_labels prepared_threshold_reuse order_prefix_rejection
      hidden_order_permission_and_cached_revoke
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case distinct-on)
    set_tests_properties(pg_distinct_on_protocol PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_rank_frames --subcases
      unique_order_rows_neighbors unique_order_rows_following unique_order_rows_reversed unique_order_range_neighbors unique_order_groups_neighbors
      unique_order_rows_exclude_current unique_order_groups_exclude_group unique_order_range_exclude_ties unique_order_rows_exclude_no_others
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case rank-frames)
    set_tests_properties(pg_rank_frames PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_rank_frames_peers --subcases
      peer_order_rows_neighbors peer_order_groups_neighbors peer_order_rows_exclude_current peer_order_groups_exclude_group peer_order_range_exclude_ties
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case rank-frames)
    set_tests_properties(pg_rank_frames_peers PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_rank_frames_composition --subcases
      prepared_ranking_ignores_frame_parameters rank_and_range_sum rank_and_groups_sum rank_and_excluded_rows_sum ntile_ignores_frame
      constant_frame_error
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case rank-frames)
    set_tests_properties(pg_rank_frames_composition PROPERTIES TIMEOUT 300)
    add_test(NAME pg_resident_cross_join_reuse_on COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_cross_join_reuse_on -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-cross-join-reuse-on)
    set_tests_properties(pg_resident_cross_join_reuse_on PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_cross_join_reuse_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_cross_join_reuse_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-cross-join-reuse-off)
    set_tests_properties(pg_resident_cross_join_reuse_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_cross_join_reuse_coalesce_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_cross_join_reuse_coalesce_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-cross-join-reuse-coalesce-off)
    set_tests_properties(pg_resident_cross_join_reuse_coalesce_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_cross_join_direct_reuse_on COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_cross_join_direct_reuse_on -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-cross-join-direct-reuse-on)
    set_tests_properties(pg_resident_cross_join_direct_reuse_on PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_cross_join_direct_reuse_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_cross_join_direct_reuse_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-cross-join-direct-reuse-off)
    set_tests_properties(pg_resident_cross_join_direct_reuse_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_cross_join_direct_coalesce_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_cross_join_direct_coalesce_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-cross-join-direct-coalesce-off)
    set_tests_properties(pg_resident_cross_join_direct_coalesce_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_reuse_terminal_on COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_reuse_terminal_on -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-reuse-terminal-on)
    set_tests_properties(pg_resident_join_aggregate_reuse_terminal_on PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_reuse_on COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_reuse_on -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-reuse-on)
    set_tests_properties(pg_resident_join_aggregate_reuse_on PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_reuse_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_reuse_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-reuse-off)
    set_tests_properties(pg_resident_join_aggregate_reuse_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_reuse_aqe_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_reuse_aqe_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-reuse-aqe-off)
    set_tests_properties(pg_resident_join_aggregate_reuse_aqe_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_reuse_coalesce_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_reuse_coalesce_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-reuse-coalesce-off)
    set_tests_properties(pg_resident_join_aggregate_reuse_coalesce_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_reuse_loss_first COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_reuse_loss_first -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-reuse-loss-first --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    set_tests_properties(pg_resident_join_aggregate_reuse_loss_first PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_loss_first COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_loss_first -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-loss-first --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    set_tests_properties(pg_resident_join_aggregate_loss_first PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_loss_second COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_loss_second -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-loss-second --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    set_tests_properties(pg_resident_join_aggregate_loss_second PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_multi_hash_on COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_multi_hash_on -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-multi-hash-on)
    set_tests_properties(pg_resident_multi_hash_on PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_multi_hash_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_multi_hash_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-multi-hash-off)
    set_tests_properties(pg_resident_multi_hash_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_multi_hash_coalesce_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_multi_hash_coalesce_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-multi-hash-coalesce-off)
    set_tests_properties(pg_resident_multi_hash_coalesce_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_on COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_on -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-on)
    set_tests_properties(pg_resident_join_aggregate_on PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-off)
    set_tests_properties(pg_resident_join_aggregate_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_join_aggregate_coalesce_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_join_aggregate_coalesce_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case spark-join-aggregate-coalesce-off)
    set_tests_properties(pg_resident_join_aggregate_coalesce_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_direct_join_aqe COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_direct_join_aqe -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-direct-join-aqe --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    set_tests_properties(pg_resident_direct_join_aqe PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_shared_branches_aqe_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_branches_aqe_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-aqe-off)
    add_test(NAME pg_resident_shared_branches_reuse_off COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_branches_reuse_off -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-reuse-off)
    set_tests_properties(pg_resident_shared_branches_aqe_off pg_resident_shared_branches_reuse_off PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_resident_shared_aqe_recovery COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_recovery -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-recovery --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    add_test(NAME pg_resident_shared_aqe_rejection COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_rejection -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-rejection --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    add_test(NAME pg_resident_shared_aqe_install_abort COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_install_abort -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-install-abort --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    add_test(NAME pg_resident_shared_aqe_install_cancel COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_install_cancel -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-install-cancel --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    add_test(NAME pg_resident_shared_aqe_source_adoption_failure COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_source_adoption_failure -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-source-adoption-failure --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    add_test(NAME pg_resident_shared_aqe_post_install_cancel COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_post_install_cancel -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-post-install-cancel --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    add_test(NAME pg_resident_shared_aqe_result_retention COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_result_retention -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-result-retention --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    add_test(NAME pg_resident_shared_aqe_result_read_loss COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_result_read_loss -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-result-read-loss --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    add_test(NAME pg_resident_shared_aqe_sibling_forward COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_sibling_forward -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-sibling-forward --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    add_test(NAME pg_resident_shared_aqe_sibling_reverse COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_shared_aqe_sibling_reverse -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}"
      $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg>
      --case spark-shared-branches-sibling-reverse --aqe-fixture $<TARGET_FILE:native_aqe_rdd_execution_test>)
    set_tests_properties(pg_resident_shared_aqe_recovery pg_resident_shared_aqe_rejection pg_resident_shared_aqe_install_abort pg_resident_shared_aqe_install_cancel pg_resident_shared_aqe_source_adoption_failure pg_resident_shared_aqe_post_install_cancel pg_resident_shared_aqe_result_retention pg_resident_shared_aqe_result_read_loss pg_resident_shared_aqe_sibling_forward pg_resident_shared_aqe_sibling_reverse PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_resident_windows --subcases
      basic_ranking value_functions window_aggregates frame_semantics bound_frames
      result_types distributed_ranking distributed_aggregate_windows
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-windows)
    set_tests_properties(pg_resident_windows PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_relations --subcases
      relational_semantics unordered_relations non_equi_joins null_join_keys empty_joins
      set_null_semantics grouping_sets typed_set_operations outer_join_shapes nested_relations
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-relations)
    set_tests_properties(pg_resident_relations PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_values --subcases
      basic_select boolean_logic typed_comparisons exact_numeric_comparisons
      float_special_values typed_null_expressions conditionals array_membership_rejections
      typed_membership typed_extrema
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-values)
    set_tests_properties(pg_resident_values PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_value_numeric --subcases
      typed_arithmetic arithmetic_errors numeric_functions numeric_overloads
      unary_numeric_types ieee_math_domains binary_numeric_types rounding
      round_requires_constant_scale float_rounding_ties
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-values)
    set_tests_properties(pg_resident_value_numeric PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_value_text --subcases
      text_functions chr_unicode_bounds substring_unsupported_forms character_length_admission
      substring_negative_length position_binding concat_arities concat_scalar_types
      text_and_rounding_columns substring_bounds_and_nulls
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-values)
    set_tests_properties(pg_resident_value_text PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_value_aggregates --subcases
      basic_aggregates unsupported_regression_operations aggregate_modifiers ordered_aggregate_rejection
      typed_aggregates wide_sum_absolute_value window_over_wide_sum
      integer_sum_output_boundary nested_sum_arithmetic window_sum_case_arithmetic derived_sum_slots set_sum_slots
      derived_sum_case mixed_sum_set_rejection scalar_subquery_sum_slot wide_sum_intermediate
      correlated_outer_sum_slot correlated_join_sum_slot
      non_numeric_aggregates distinct_distributed_aggregates filtered_and_distinct_aggregates
      distinct_tuple_rejection
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-values)
    set_tests_properties(pg_resident_value_aggregates PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_value_statistics --subcases
      statistical_modifiers variance_numeric_input_types small_sample_sizes paired_aggregate_types
      statistical_nan_and_infinity
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-values)
    set_tests_properties(pg_resident_value_statistics PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_value_temporal --subcases
      temporal_extract extract_null_rows_and_result_types
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-values)
    set_tests_properties(pg_resident_value_temporal PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_value_prepared --subcases
      prepared_statement_lifecycle prepared_distinct_aggregate prepared_rounding_scale prepared_union_with_limit
      prepared_membership negative_limit_and_offset prepared_operator_limit prepared_page_bounds
      fetch_with_ties prepared_derived_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-values)
    set_tests_properties(pg_resident_value_prepared PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_value_relational_combinations --subcases
      distinct_and_union_queries distinct_on aggregate_and_join_boundaries intersection_and_difference
      full_row_number_domain union_incompatible_cast union_all_multiset pinned_q71
      shared_and_unsupported_subqueries alternate_pg_plan_shapes
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-values)
    set_tests_properties(pg_resident_value_relational_combinations PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_aqe --subcases
      aggregate_portal_coalescing join_portal_coalescing
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-aqe)
    set_tests_properties(pg_resident_aqe PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_resident_client_encoding --subcases
      invalid_client_encoding session_client_encoding transaction_client_encoding_commit transaction_client_encoding_rollback
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_session_settings --subcases
      session_partition_setting local_partition_outside_transaction transaction_partition_reset_reset_commit transaction_partition_reset_reset_rollback
      transaction_partition_reset_set_default_commit transaction_partition_reset_set_default_rollback current_setting_known_default current_setting_unknown_missing_ok
      current_setting_unknown_default current_setting_unknown_missing_disallowed current_setting_known_missing_ok_true current_setting_known_missing_ok_false
      current_setting_known_null_missing_ok current_setting_unknown_null_missing_ok current_setting_null_name_default current_setting_null_name_missing_disallowed
      current_setting_null_name_missing_ok current_setting_unknown_show current_setting_unknown_set current_setting_unknown_reset
      set_config_assign_session set_config_null_name_true set_config_null_name_false set_config_null_name_null
      set_config_unknown_name_true set_config_unknown_name_false set_config_out_of_range_true set_config_out_of_range_false
      set_config_transaction_true_rollback set_config_transaction_true_commit set_config_transaction_false_rollback set_config_transaction_false_commit
      set_config_transaction_null_rollback set_config_transaction_null_commit set_config_null_local_commit set_config_null_local_rollback
      set_config_null_session bounded_settings_query_partitions_minimum bounded_settings_query_partitions_maximum bounded_settings_query_partitions_below_minimum
      bounded_settings_query_partitions_above_maximum bounded_settings_query_partitions_non_integer_text bounded_settings_query_partitions_fractional_text bounded_settings_query_result_batch_rows_minimum
      bounded_settings_query_result_batch_rows_maximum bounded_settings_query_result_batch_rows_below_minimum bounded_settings_query_result_batch_rows_above_maximum bounded_settings_query_result_batch_rows_non_integer_text
      bounded_settings_query_result_batch_rows_fractional_text bounded_settings_query_result_batch_bytes_minimum bounded_settings_query_result_batch_bytes_maximum bounded_settings_query_result_batch_bytes_below_minimum
      bounded_settings_query_result_batch_bytes_above_maximum bounded_settings_query_result_batch_bytes_non_integer_text bounded_settings_query_result_batch_bytes_fractional_text read_only_settings_session_last_query_id_set
      read_only_settings_session_last_query_id_set_default read_only_settings_session_last_query_id_reset read_only_settings_session_last_write_operation_set read_only_settings_session_last_write_operation_set_default
      read_only_settings_session_last_write_operation_reset read_only_settings_session_last_ddl_operation_set read_only_settings_session_last_ddl_operation_set_default read_only_settings_session_last_ddl_operation_reset
      write_operation_id_valid write_operation_id_empty write_operation_id_too_short write_operation_id_too_long
      write_operation_id_uppercase write_operation_id_non_hex
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_session_objects --subcases
      prepared_session_isolation discard_sequences discard_temporary_objects
      simple_plan_repeated_select simple_plan_view_fallback simple_plan_query_id
      simple_plan_binding_changes simple_plan_revoke simple_plan_concurrent_ddl
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_portal_schema --subcases
      portal_schema_distinct_count_stddev portal_schema_stddev_distinct_count portal_schema_decimal_round portal_schema_division_round
      portal_schema_lowercase portal_schema_distinct_division_round portal_schema_union_integer portal_schema_derived_avg
      portal_schema_cte_division_sum portal_schema_derived_decimal_multiply portal_schema_text_and_boolean portal_schema_constant_decimal
      portal_schema_explicit_decimal_cast portal_schema_grouped_avg_division portal_schema_grouped_decimal_sum portal_schema_nullable_division
      portal_schema_widened_decimal portal_schema_aggregate_case portal_schema_numeric_case
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_portal_lifecycle --subcases
      describe_without_execute native_node_roundtrip
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_protocol_clients --subcases
      psql_text_client libpq_result_formats_text_count libpq_result_formats_binary_bigint libpq_result_formats_binary_double
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_protocol_queries --subcases
      sum_reference read_only_transaction plain_projection count_projection
      grouped_having self_join_cardinality compile_sql_null compile_sql_empty
      compile_sql_local_only compile_sql_multiple_statements compile_sql_utility compile_sql_syntax_error
      compile_sql_missing_column compile_sql_native_plan explain_aggregate copy_admission_table_stdout
      copy_admission_query_stdout copy_admission_table_stdin copy_admission_csv_stdout copy_admission_csv_stdin
      copy_admission_binary_stdout copy_admission_binary_stdin copy_admission_local_query_stdout copy_admission_table_file_export
      copy_admission_table_file_import copy_admission_query_file_export
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_read_only_utility --subcases
      write_utility_rejection_missing_column_recovery write_utility_rejection_insert write_utility_rejection_create_table_as write_utility_rejection_select_into
      write_utility_rejection_explain_create_table_as write_utility_rejection_explain_analyze_create_table_as write_utility_rejection_create_temp_table write_utility_rejection_matview_create
      write_utility_rejection_matview_create_with_no_data write_utility_rejection_matview_create_if_not_exists_local write_utility_rejection_matview_refresh write_utility_rejection_matview_refresh_with_no_data
      write_utility_rejection_matview_refresh_concurrently procedural_utility_rejection_do_remote_read procedural_utility_rejection_do_local_block procedural_utility_rejection_call
      local_function security_definer_rejection nested_native_view_rejection
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_views_and_schema --subcases
      view_create_and_duplicate view_comment_create view_comment_missing_view view_comment_missing_column
      view_comment_view_plain view_comment_view_unicode_and_quote view_comment_view_spaces view_comment_view_empty
      view_comment_view_null view_comment_column_plain view_comment_column_unicode_and_quote view_comment_column_spaces
      view_comment_column_empty view_comment_column_null view_replace_preserves_identity view_append_columns_with_dependency
      view_rename_column view_rename_relation view_move_missing_schema view_move_name_collision
      view_move_preserves_identity view_drop_dependency_restrict view_drop_dependency_cascade view_alter_missing
      view_drop_missing view_drop_wrong_relation_kind view_drop_multiple_missing_is_atomic view_drop_multiple_wrong_kind_is_atomic
      view_drop_multiple_if_exists view_drop_multiple_dependencies quoted_view view_column_list_too_many_names
      view_column_list_duplicate_explicit view_column_list_duplicate_folded view_column_list_duplicate_quoted view_column_list_duplicate_source_name
      view_column_list_duplicate_projection_alias view_column_list_partial_column_list view_column_list_case_distinct_names numeric_typmod_view_precision_change
      numeric_typmod_view_scale_change numeric_typmod_view_unbounded_replacement numeric_typmod_view_compatible_replacement schema_create_owner
      schema_duplicate_create schema_rename_collision_exact schema_rename_collision_casefold schema_rename_collision_quoted
      schema_rename_preserves_view schema_drop_cascade_with_dependency schema_drop_missing schema_create_and_drop_multiple
      schema_drop_multiple_missing_is_atomic
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_transaction_modes --subcases
      transaction_read_only_admission_implicit_read_write transaction_read_only_admission_explicit_read_only transaction_read_only_admission_repeatable_read transaction_read_only_admission_outside_read_only
      transaction_read_only_admission_outside_deferrable transaction_read_only_admission_set_read_committed_read_only transaction_characteristics_late_read_write transaction_characteristics_late_repeatable_read
      transaction_characteristics_late_deferrable transaction_characteristics_late_not_deferrable transaction_characteristics_savepoint_read_write transaction_characteristics_savepoint_repeatable_read
      transaction_characteristics_savepoint_deferrable transaction_characteristics_savepoint_not_deferrable transaction_characteristics_deferrable transaction_characteristics_not_deferrable
      transaction_start_and_finish_start_end_work transaction_start_and_finish_start_abort_work transaction_start_and_finish_begin_end transaction_start_and_finish_begin_abort
      transaction_start_and_finish_begin_transaction_end transaction_start_and_finish_begin_transaction_abort transaction_start_and_finish_begin_work_commit transaction_start_and_finish_begin_work_rollback
      transaction_start_and_finish_begin_transaction_commit transaction_start_and_finish_begin_transaction_rollback transaction_start_and_finish_read_write session_read_only_default
      transaction_isolation_levels_begin_read_uncommitted transaction_isolation_levels_begin_serializable transaction_isolation_levels_set_read_committed transaction_isolation_levels_set_read_uncommitted
      transaction_isolation_levels_set_repeatable_read transaction_isolation_levels_set_serializable session_deferrable_default_deferrable session_deferrable_default_not_deferrable
      session_isolation_default
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_transaction_chaining --subcases
      transaction_chain_commit transaction_chain_rollback transaction_chain_end transaction_chain_abort
      transaction_chain_commit_work transaction_chain_commit_transaction transaction_chain_end_work transaction_chain_end_transaction
      transaction_chain_rollback_work transaction_chain_rollback_transaction transaction_chain_abort_work transaction_chain_abort_transaction
      transaction_no_chain_active_commit transaction_no_chain_active_rollback transaction_no_chain_active_end transaction_no_chain_active_abort
      transaction_no_chain_active_commit_work transaction_no_chain_active_commit_transaction transaction_no_chain_active_end_work transaction_no_chain_active_end_transaction
      transaction_no_chain_active_rollback_work transaction_no_chain_active_rollback_transaction transaction_no_chain_active_abort_work transaction_no_chain_active_abort_transaction
      transaction_no_chain_idle_commit transaction_no_chain_idle_end transaction_no_chain_idle_rollback transaction_no_chain_idle_abort
      transaction_no_chain_idle_reject_commit_chain transaction_no_chain_idle_reject_rollback_chain transaction_no_chain_idle_reject_end_chain transaction_no_chain_idle_reject_abort_chain
      transaction_no_chain_idle_reject_savepoint transaction_no_chain_idle_reject_release_savepoint transaction_no_chain_idle_reject_rollback_to_savepoint aborted_transaction_commit_commit
      aborted_transaction_commit_commit_work aborted_transaction_commit_commit_transaction aborted_transaction_commit_end aborted_transaction_commit_end_work
      aborted_transaction_commit_end_transaction aborted_transaction_chain_commit aborted_transaction_chain_end two_phase_transaction_rejection_prepare_idle
      two_phase_transaction_rejection_prepare_active two_phase_transaction_rejection_commit_idle two_phase_transaction_rejection_commit_active two_phase_transaction_rejection_rollback_idle
      two_phase_transaction_rejection_rollback_active
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_savepoints --subcases
      savepoint_lifecycle_release_missing savepoint_lifecycle_rollback_missing savepoint_partition_rollback savepoint_release_parent
      savepoint_release_child savepoint_reused_name savepoint_release_reused_name savepoint_settings_session_then_local_commit
      savepoint_settings_session_then_local_rollback savepoint_settings_local_then_session_commit savepoint_settings_local_then_session_rollback savepoint_settings_rollback_then_release
      savepoint_settings_release_preserves_change prepared_statement_survives_commit prepared_statement_survives_rollback savepoint_prepared_statement_lifecycle
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_protocol_parameters --subcases
      parameter_inference_custom_plan parameter_inference_generic_plan parameter_inference_auto range_binary_broadcast_format
      invalid_bigint_text bigint_text_overflow incorrect_bind_arity invalid_bigint_binary_width
      aggregate_having_parameter is_null_parameter join_parameter mixed_bind_formats_in_join
      floating_parameter unsupported_array_parameter projected_parameter sql_prepare_reuse_and_explain
      integer_text_binary_null boolean_text_binary_null text_text_binary_null date_text_binary_null
      boolean_false text_literal_and_empty date_input_style date_infinity_rejected
      oversized_text numeric_predicate_text_binary_and_special_values numeric_projection_and_describe interleaved_portals_share_plan
      rollback_closes_suspended_portal close_releases_suspended_portal rollback_failed_bind_savepoint interleaved_text_portals
      cached_query_read_only
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_portal_results --subcases
      scalar_row_conversion integer_sum_numeric bounded_portal_suspension
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_protocol --subcases
      schema_create_missing_owner schema_create_explicit_owner schema_alter_missing_owner
      schema_alter_owner_current_user schema_alter_owner_current_role schema_alter_owner_session_user
      scram_password_authentication table_select_grant
      table_select_direct_denied table_select_subquery_denied table_select_cte_denied
      set_role_elevation_denied set_session_authorization_elevation_denied
      schema_usage_revocation
      table_revoke_local_role table_revoke_connected_reader table_regrant_and_revoke_connected_reader
      session_role_restore_none session_role_restore_reset session_role_commit session_role_rollback
      session_authorization_reset session_authorization_commit session_authorization_rollback session_local_role_commit
      column_select_allowed column_count_star_allowed column_count_constant_allowed
      column_count_granted_allowed column_count_denied column_order_by_denied
      column_group_by_denied column_having_denied column_projection_denied
      column_filter_denied column_star_denied column_qualified_star_denied
      direct_column_select_revocation prepared_column_select_revocation
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_explain --subcases
      explain_without_dispatch explain_analyze_cardinality_aggregate explain_analyze_cardinality_nonempty explain_analyze_cardinality_empty
      explain_prepared_preview explain_prepared_analyze
      explain_output_formats_timing_without_analyze explain_output_formats_wal_without_analyze explain_output_formats_serialize_without_analyze
      explain_output_formats_generic_with_analyze explain_output_formats_invalid_format explain_output_formats_invalid_serialize explain_output_formats_unknown_option
      explain_output_formats_timing_off explain_output_formats_summary_off explain_output_formats_timing_and_summary_off explain_output_formats_json_nonempty
      explain_output_formats_json_empty explain_output_formats_json_preview explain_output_formats_yaml_preview explain_output_formats_xml_preview
      explain_output_formats_explicit_preview explain_output_formats_analyze_yaml explain_output_formats_analyze_xml
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_cursor_protocol --subcases
      negative_forward_count_fetch negative_forward_count_move
      cursor_declare_outside_transaction cursor_fetch_zero_metadata cursor_duplicate_preserves_position
      cursor_close_all_open cursor_close_all_empty session_cursor_isolation
      cursor_fetch_default_from cursor_fetch_forward_in cursor_fetch_one_in
      cursor_fetch_exhausted cursor_close_and_redeclare
      cursor_fetch_exact cursor_fetch_oversized cursor_fetch_int_max
      cursor_move_default cursor_move_next cursor_move_forward cursor_move_explicit_one
      cursor_move_position cursor_move_exact_remaining cursor_move_oversized cursor_move_int_max
      cursor_move_all cursor_empty_move cursor_empty_fetch_all cursor_empty_fetch_next
      cursor_direction_admission_scroll cursor_direction_admission_hold cursor_direction_admission_fetch_backward cursor_direction_admission_fetch_prior
      cursor_direction_admission_fetch_first cursor_direction_admission_fetch_last cursor_direction_admission_fetch_absolute cursor_direction_admission_fetch_relative
      cursor_direction_admission_move_backward cursor_direction_admission_move_prior cursor_direction_admission_move_first cursor_direction_admission_move_last
      cursor_direction_admission_move_absolute cursor_direction_admission_move_relative
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_cursor_cleanup --subcases
      cursor_savepoint_rollback cursor_savepoint_release partial_cursor_cleanup_close partial_cursor_cleanup_commit
      partial_cursor_cleanup_rollback
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_execution_path --subcases
      native_execution_path
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    lemo_add_e2e_workflows(pg_resident_protocol_cancellation --subcases
      parameterized_cancel parameterized_timeout_savepoint
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle)
    add_executable(worker_replacement_fixture tests/worker_replacement_fixture.cpp)
    target_link_libraries(worker_replacement_fixture PRIVATE lemo_worker)
    lemo_add_e2e_workflows(pg_resident_protocol_recovery --subcases
      worker_replacement disconnect_cleanup backend_termination_cleanup master_loss
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case resident-lifecycle --worker-replacement-fixture $<TARGET_FILE:worker_replacement_fixture>)
    set_tests_properties(pg_resident_client_encoding pg_resident_session_settings pg_resident_session_objects pg_resident_protocol pg_resident_portal_schema pg_resident_portal_lifecycle pg_resident_protocol_clients pg_resident_protocol_queries pg_resident_read_only_utility pg_resident_views_and_schema pg_resident_transaction_modes pg_resident_transaction_chaining pg_resident_savepoints pg_resident_protocol_parameters pg_resident_portal_results pg_resident_explain pg_resident_cursor_protocol pg_resident_cursor_cleanup pg_resident_execution_path pg_resident_protocol_cancellation pg_resident_protocol_recovery PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_domain_adoption --subcases
      non_equi_count non_equi_min non_equi_having grouped_one grouped_count_pruned
      case_group_having empty_group outer_group aggregate_input outer_having
      empty_outer_expression empty_having_domain
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case domain-adoption)
    set_tests_properties(pg_domain_adoption PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_domain_adoption_quantified --subcases
      any_null all_null set_quantified
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case domain-adoption)
    set_tests_properties(pg_domain_adoption_quantified PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_domain_adoption_set --subcases
      union_all union intersect_all except_all set_branch_slice
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case domain-adoption)
    set_tests_properties(pg_domain_adoption_set PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_domain_adoption_slice --subcases
      finite_domain_prefix top_one offset case_undemanded distinct_on_slice
      group_count_sort
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case domain-adoption)
    set_tests_properties(pg_domain_adoption_slice PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_domain_adoption_join --subcases
      join_input left_join_input left_join_outer_on left_join_derived right_join_derived
      full_join_derived
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case domain-adoption)
    set_tests_properties(pg_domain_adoption_join PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_domain_adoption_composition --subcases
      window window_count shared_outer_cte shared_inner_cte exact_decimal
      uuid_candidate blob_candidate output_filter_prefix output_filter_second
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case domain-adoption)
    set_tests_properties(pg_domain_adoption_composition PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_domain_adoption_errors --subcases
      grouped_many finite_domain_offset finite_domain_skipped_error duplicate_values ties_cardinality
      output_filter_requested output_filter_discarded shared_window
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case domain-adoption)
    set_tests_properties(pg_domain_adoption_errors PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_domain_adoption_prepared --subcases
      force_custom_plan_scalar force_custom_plan_aggregate force_generic_plan_scalar force_generic_plan_aggregate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case domain-adoption)
    set_tests_properties(pg_domain_adoption_prepared PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_resident_uuid --subcases
      sort_ascending_nulls_first sort_ascending_nulls_last sort_descending_nulls_first sort_descending_nulls_last null_source_row
      literal_equality literal_order_boundary group_by_value count_and_distinct_count distinct_values
      equality_join null_safe_join left_join conditional_values union_values
      intersect_values window_row_number empty_source_result rollup_values
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case uuid)
    set_tests_properties(pg_resident_uuid PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_uuid_protocol --subcases
      result_description_oid binary_parameters_and_portal_description
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case uuid)
    set_tests_properties(pg_resident_uuid_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_uuid_admission --subcases
      invalid_literal unsupported_sum foreign_mapping_rejection_and_restore
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case uuid)
    set_tests_properties(pg_resident_uuid_admission PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_blob --subcases
      sort_ascending_nulls_first sort_ascending_nulls_last sort_descending_nulls_first sort_descending_nulls_last null_source_row
      literal_equality group_by_value count_and_distinct_count distinct_values equality_join
      null_safe_join left_join conditional_values union_values intersect_values
      window_row_number empty_source_result rollup_values
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case blob)
    set_tests_properties(pg_resident_blob PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_blob_output --subcases
      hex_output escape_output
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case blob)
    set_tests_properties(pg_resident_blob_output PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_blob_expressions --subcases
      slice_length_result_oid concat_null_empty_and_nonempty length_functions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case blob)
    set_tests_properties(pg_resident_blob_expressions PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_blob_admission --subcases
      unsupported_encoded_length null_count unsupported_sum foreign_mapping_rejection_and_restore
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case blob)
    set_tests_properties(pg_resident_blob_admission PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_blob_protocol --subcases
      binary_roundtrip_size_bound_and_recovery
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case blob)
    set_tests_properties(pg_resident_blob_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_timestamp --subcases
      sort_ascending_nulls_first sort_descending_nulls_last group_by_value equality_join aggregate_values
      distinct_values union_values window_row_number conditional_values literal_equality
      extract_fractional_seconds
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case timestamp)
    set_tests_properties(pg_resident_timestamp PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_timestamp_output --subcases
      datestyle_transaction_rollback bc_timestamp_literal
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case timestamp)
    set_tests_properties(pg_resident_timestamp_output PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_timestamp_protocol --subcases
      text_binary_parameter_roundtrip
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case timestamp)
    set_tests_properties(pg_resident_timestamp_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_timestamp_admission --subcases
      invalid_timestamp_literal unsupported_timetz foreign_precision_rejection_and_restore
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case timestamp)
    set_tests_properties(pg_resident_timestamp_admission PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_temporal_time --subcases
      time_sort_ascending_nulls_first time_sort_descending_nulls_last time_group_by_value time_equality_join time_aggregate_values
      time_distinct_values time_union_values time_window_row_number time_conditional_values time_filtered_order
      time_extract_fractional_seconds
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case temporal)
    set_tests_properties(pg_resident_temporal_time PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_temporal_protocol --subcases
      time_parameter_roundtrip timestamptz_parameter_roundtrip
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case temporal)
    set_tests_properties(pg_resident_temporal_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_temporal_admission --subcases
      time_invalid_literal time_foreign_precision_rejection_and_restore timestamptz_invalid_literal timestamptz_foreign_precision_rejection_and_restore unsupported_timetz
      unsupported_epoch_and_session_recovery unsupported_interval
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case temporal)
    set_tests_properties(pg_resident_temporal_admission PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_temporal_timestamptz --subcases
      timestamptz_sort_ascending_nulls_first timestamptz_sort_descending_nulls_last timestamptz_group_by_value timestamptz_equality_join timestamptz_aggregate_values
      timestamptz_distinct_values timestamptz_union_values timestamptz_window_row_number timestamptz_conditional_values timestamptz_filtered_order
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case temporal)
    set_tests_properties(pg_resident_temporal_timestamptz PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_temporal_output --subcases
      timezone_output_and_literal timezone_and_datestyle_output transaction_local_timezone_commit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case temporal)
    set_tests_properties(pg_resident_temporal_output PROPERTIES TIMEOUT 180)
    add_test(NAME pg_resident_uint64_boundary COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_resident_uint64_boundary --scenario uint64_boundary
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case uint64-boundary)
    set_tests_properties(pg_resident_uint64_boundary PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_integer_types_tinyint --subcases
      tinyint_sort_ascending_nulls_first tinyint_sort_descending_nulls_last tinyint_group_by_value tinyint_equality_join tinyint_aggregate_values
      tinyint_distinct_values tinyint_union_values tinyint_window_row_number tinyint_conditional_values tinyint_literal_equality
      tinyint_empty_source_result tinyint_sign_with_result_oid tinyint_comparisons tinyint_window_value_functions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case integer-types)
    set_tests_properties(pg_resident_integer_types_tinyint PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_integer_types_protocol --subcases
      tinyint_parameter_roundtrip utinyint_parameter_roundtrip usmallint_parameter_roundtrip uinteger_parameter_roundtrip ubigint_parameter_roundtrip
      ubigint_max_numeric_description
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case integer-types)
    set_tests_properties(pg_resident_integer_types_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_integer_types_admission --subcases
      tinyint_foreign_mapping_rejection_and_restore utinyint_foreign_mapping_rejection_and_restore usmallint_foreign_mapping_rejection_and_restore uinteger_foreign_mapping_rejection_and_restore ubigint_foreign_mapping_rejection_and_restore
      ubigint_numeric_precision_rejection_and_restore
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case integer-types)
    set_tests_properties(pg_resident_integer_types_admission PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_integer_types_utinyint --subcases
      utinyint_sort_ascending_nulls_first utinyint_sort_descending_nulls_last utinyint_group_by_value utinyint_equality_join utinyint_aggregate_values
      utinyint_distinct_values utinyint_union_values utinyint_window_row_number utinyint_conditional_values utinyint_literal_equality
      utinyint_empty_source_result utinyint_sign_with_result_oid utinyint_comparisons utinyint_window_value_functions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case integer-types)
    set_tests_properties(pg_resident_integer_types_utinyint PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_integer_types_usmallint --subcases
      usmallint_sort_ascending_nulls_first usmallint_sort_descending_nulls_last usmallint_group_by_value usmallint_equality_join usmallint_aggregate_values
      usmallint_distinct_values usmallint_union_values usmallint_window_row_number usmallint_conditional_values usmallint_literal_equality
      usmallint_empty_source_result usmallint_sign_with_result_oid usmallint_comparisons usmallint_window_value_functions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case integer-types)
    set_tests_properties(pg_resident_integer_types_usmallint PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_integer_types_uinteger --subcases
      uinteger_sort_ascending_nulls_first uinteger_sort_descending_nulls_last uinteger_group_by_value uinteger_equality_join uinteger_aggregate_values
      uinteger_distinct_values uinteger_union_values uinteger_window_row_number uinteger_conditional_values uinteger_literal_equality
      uinteger_empty_source_result uinteger_sign_with_result_oid uinteger_comparisons uinteger_window_value_functions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case integer-types)
    set_tests_properties(pg_resident_integer_types_uinteger PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_resident_integer_types_ubigint --subcases
      ubigint_sort_ascending_nulls_first ubigint_sort_descending_nulls_last ubigint_group_by_value ubigint_equality_join ubigint_aggregate_values
      ubigint_distinct_values ubigint_union_values ubigint_window_row_number ubigint_conditional_values ubigint_literal_equality
      ubigint_empty_source_result ubigint_sign_with_result_oid ubigint_comparisons ubigint_window_value_functions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case integer-types)
    set_tests_properties(pg_resident_integer_types_ubigint PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_expression_exists --subcases
      coalesced_labels_and_range inner_case_comparison outer_case_equality cast_equality_and_range outer_only_predicate
      disjoined_coalesce_and_cast null_and_duplicate_outer_values cte_exists_aggregate_filter coalesced_values_rhs materialized_values_rhs
      correlated_count_values empty_values_rhs
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_distinct --subcases
      exists_distinct_label not_exists_distinct_on exists_distinct_equality unused_distinct_projection_error exists_distinct_values
      scalar_distinct_integer scalar_distinct_null scalar_distinct_text scalar_distinct_on_integer scalar_distinct_on_null
      scalar_distinct_on_text scalar_distinct_timestamp scalar_distinct_on_with_tie_order
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_distinct PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_slice --subcases
      positive_limit not_exists_positive_limit distinct_null_limit unsupported_computed_limit offset_zero
      null_offset offset_over_duplicates unsupported_computed_offset zero_and_computed_zero_limit distinct_zero_limit
      grouped_not_exists_zero_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_slice PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_aggregate --subcases
      coalesced_count case_min cast_max values_count_having empty_count_having
      grouped_coalesced_count grouped_case_min_having grouped_values_exists_having grouped_cast_max outer_label_group_count
      outer_boolean_group_max outer_boolean_group_nested_having outer_having_correlated_count
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_aggregate PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_composition --subcases
      cte_join_group_order_slice cte_union_with_scalar window_over_scalar_cte intersect_exists_except distinct_coalesced_scalar_slice
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_composition PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_scalar --subcases
      scalar_value_match scalar_value_or_empty scalar_coalesced_values case_skips_multiple_rows unordered_limit_skips_multiple_rows
      sorted_limit_skips_multiple_rows zero_limit_skips_multiple_rows coalesce_skips_multiple_rows filter_skips_multiple_rows scalar_boolean
      scalar_boolean_or_empty scalar_offset_skips_multiple_rows
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_scalar PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_grouping --subcases
      grouped_scalar_amount grouped_scalar_boolean grouped_case_skips_multiple_rows grouped_having_scalar rollup_scalar
      grouping_sets_scalar rollup_case_skips_multiple_rows rollup_coalesced_scalar rollup_coalesced_count grouping_sets_case_min
      rollup_cast_scalar grouping_sets_cast_count rollup_negated_boolean
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_grouping PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_cardinality --subcases
      offset_requires_multiple_rows distinct_on_requires_multiple_rows distinct_requires_multiple_rows grouped_multiple_rows rollup_multiple_rows
      conflicting_boolean_rows duplicate_integer_rows duplicate_null_rows grouped_count_returns_multiple_rows
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_cardinality PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_series_projection --subcases
      bare_series sorted_series_limit series_zero_limit series_false_filter series_text_and_null_companions
      series_integer_companion_slice series_boolean_companion_zero_limit series_single_input series_descending_carried_values series_empty_input
      series_null_controls series_carried_value_slice series_inline_cte series_materialized_cte series_cte_self_join
      series_materialized_distinct_on series_empty_cte
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_series_projection PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_series_grouping --subcases
      series_global_count series_grouped_aggregates series_empty_global_count series_empty_grouped_count series_grouped_distinct_count
      series_distinct_on_boolean series_distinct_on_id_order series_distinct_boolean series_distinct_constant_tag
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_series_grouping PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_admission --subcases
      rollup_outer_coalesce narrowing_cast_in_key division_by_zero_in_key mixed_scope_arithmetic zero_limit_still_checks_column_permissions
      division_by_zero_in_values
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_admission PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_expression_exists_prepared_series --subcases
      prepared_coalesce_and_case prepared_boolean_controls prepared_simple_case_controls prepared_clamp_controls prepared_target_series
      prepared_target_companion
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case expression-exists)
    set_tests_properties(pg_expression_exists_prepared_series PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_boolean_exists --subcases
      two_correlated_alternatives conjunction_with_alternatives contradictory_branch empty_branch null_and_duplicate_inputs
      materialized_case grouped_filter local_or_alternatives boolean_product_limits division_by_zero_branch
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case boolean-exists)
    set_tests_properties(pg_boolean_exists PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_compound_exists --subcases
      boolean_equality_and_range bounded_id paired_inequalities not_exists_with_label null_and_duplicate_inputs
      materialized_case grouped_filter exists_filter_with_slice disjunction_control row_in_control
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case compound-exists)
    set_tests_properties(pg_compound_exists PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_comparison_exists --subcases
      less_than less_or_equal greater_than greater_or_equal not_equal
      empty_rhs_with_nullable_outer unused_throwing_projection materialized_case grouped_filter paired_inequalities
      division_by_zero_key
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case comparison-exists)
    set_tests_properties(pg_comparison_exists PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_conditional_decimal_avg --subcases
      d5_2_searched_case_nullable_else d5_2_searched_case_nullable_then d5_2_simple_case d5_2_coalesce_nullable_rhs d5_2_coalesce_nullable_lhs
      d5_2_explicit_scale_zero_null d5_2_explicit_scale_zero_cast d5_2_all_null_rows d5_2_empty_input d7_2_searched_case_nullable_else
      d7_2_searched_case_nullable_then d7_2_simple_case d7_2_coalesce_nullable_rhs d7_2_coalesce_nullable_lhs d7_2_explicit_scale_zero_null
      d7_2_explicit_scale_zero_cast d7_2_all_null_rows d7_2_empty_input d9_9_searched_case_nullable_else d9_9_searched_case_nullable_then
      d9_9_simple_case d9_9_coalesce_nullable_rhs d9_9_coalesce_nullable_lhs d9_9_explicit_scale_zero_null d9_9_explicit_scale_zero_cast
      d9_9_all_null_rows d9_9_empty_input d18_18_searched_case_nullable_else d18_18_searched_case_nullable_then d18_18_simple_case
      d18_18_coalesce_nullable_rhs d18_18_coalesce_nullable_lhs d18_18_explicit_scale_zero_null d18_18_explicit_scale_zero_cast d18_18_all_null_rows
      d18_18_empty_input
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case conditional-decimal-avg)
    set_tests_properties(pg_conditional_decimal_avg PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_conditional_decimal_avg_avg --subcases
      scalar_columns scalar_null_input scalar_empty_input scalar_distinct_bounds
      d5_2_avg_case_with_global_count d5_2_avg_case_with_row_predicate d5_2_avg_coalesce_empty_then_aggregate d5_2_avg_scalar_all_null_rows d5_2_avg_values_coalesce
      d7_2_avg_case_with_global_count d7_2_avg_case_with_row_predicate d7_2_avg_coalesce_empty_then_aggregate d7_2_avg_scalar_all_null_rows d7_2_avg_values_coalesce
      d9_9_avg_case_with_global_count d9_9_avg_case_with_row_predicate d9_9_avg_coalesce_empty_then_aggregate d9_9_avg_scalar_all_null_rows d9_9_avg_values_coalesce
      d18_0_avg_case_with_global_count d18_0_avg_case_with_row_predicate d18_0_avg_coalesce_empty_then_aggregate d18_0_avg_scalar_all_null_rows d18_0_avg_values_coalesce
      d18_18_avg_case_with_global_count d18_18_avg_case_with_row_predicate d18_18_avg_coalesce_empty_then_aggregate d18_18_avg_scalar_all_null_rows d18_18_avg_values_coalesce
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case conditional-decimal-avg)
    set_tests_properties(pg_conditional_decimal_avg_avg PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_conditional_decimal_avg_distinct_avg --subcases
      d5_2_distinct_avg_case_with_global_count d5_2_distinct_avg_case_with_row_predicate d5_2_distinct_avg_coalesce_empty_then_aggregate d5_2_distinct_avg_scalar_all_null_rows d5_2_distinct_avg_values_coalesce
      d7_2_distinct_avg_case_with_global_count d7_2_distinct_avg_case_with_row_predicate d7_2_distinct_avg_coalesce_empty_then_aggregate d7_2_distinct_avg_scalar_all_null_rows d7_2_distinct_avg_values_coalesce
      d9_9_distinct_avg_case_with_global_count d9_9_distinct_avg_case_with_row_predicate d9_9_distinct_avg_coalesce_empty_then_aggregate d9_9_distinct_avg_scalar_all_null_rows d9_9_distinct_avg_values_coalesce
      d18_0_distinct_avg_case_with_global_count d18_0_distinct_avg_case_with_row_predicate d18_0_distinct_avg_coalesce_empty_then_aggregate d18_0_distinct_avg_scalar_all_null_rows d18_0_distinct_avg_values_coalesce
      d18_18_distinct_avg_case_with_global_count d18_18_distinct_avg_case_with_row_predicate d18_18_distinct_avg_coalesce_empty_then_aggregate d18_18_distinct_avg_scalar_all_null_rows d18_18_distinct_avg_values_coalesce
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case conditional-decimal-avg)
    set_tests_properties(pg_conditional_decimal_avg_distinct_avg PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_conditional_decimal_avg_filtered_avg --subcases
      d5_2_filtered_avg_case_with_global_count d5_2_filtered_avg_case_with_row_predicate d5_2_filtered_avg_coalesce_empty_then_aggregate d5_2_filtered_avg_scalar_all_null_rows d5_2_filtered_avg_values_coalesce
      d7_2_filtered_avg_case_with_global_count d7_2_filtered_avg_case_with_row_predicate d7_2_filtered_avg_coalesce_empty_then_aggregate d7_2_filtered_avg_scalar_all_null_rows d7_2_filtered_avg_values_coalesce
      d9_9_filtered_avg_case_with_global_count d9_9_filtered_avg_case_with_row_predicate d9_9_filtered_avg_coalesce_empty_then_aggregate d9_9_filtered_avg_scalar_all_null_rows d9_9_filtered_avg_values_coalesce
      d18_0_filtered_avg_case_with_global_count d18_0_filtered_avg_case_with_row_predicate d18_0_filtered_avg_coalesce_empty_then_aggregate d18_0_filtered_avg_scalar_all_null_rows d18_0_filtered_avg_values_coalesce
      d18_18_filtered_avg_case_with_global_count d18_18_filtered_avg_case_with_row_predicate d18_18_filtered_avg_coalesce_empty_then_aggregate d18_18_filtered_avg_scalar_all_null_rows d18_18_filtered_avg_values_coalesce
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case conditional-decimal-avg)
    set_tests_properties(pg_conditional_decimal_avg_filtered_avg PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_conditional_decimal_avg_admission --subcases
      unadmitted_narrow_avg unadmitted_wide_avg unadmitted_max_precision_avg skipped_decimal_sum skipped_cast_avg
      skipped_throwing_cast_avg skipped_grouped_scalar demanded_grouped_scalar
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case conditional-decimal-avg)
    set_tests_properties(pg_conditional_decimal_avg_admission PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_aggregate_demand --subcases
      filter_rows_no_others filter_rows_current_row filter_rows_group filter_rows_ties filter_groups_no_others
      filter_groups_current_row filter_groups_group filter_groups_ties filter_range_no_others filter_range_current_row
      filter_range_group filter_range_ties filter_empty_rows filter_empty_groups filter_empty_range
      null_and_false_filter filter_over_grouped_input filter_over_duplicate_union empty_input_filter limit_zero_filter
      filter_prefix_skips_late_error multi_argument_count_null_short_circuit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-demand)
    set_tests_properties(pg_aggregate_demand PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_aggregate_demand_errors --subcases
      null_count_filter_error count_filter_error sum_filter_error sum_argument_error regr_count_argument_error
      sum_throws count_throws text_min_throws correlation_throws regr_count_null_left_throws
      regr_count_null_right_throws case_skips_window_consumer case_demands_window_consumer finite_throwing_partition_rejected
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-demand)
    set_tests_properties(pg_aggregate_demand_errors PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_aggregate_demand_prepared --subcases
      prepared_window_filter_thresholds prepared_aggregate_argument
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-demand)
    set_tests_properties(pg_aggregate_demand_prepared PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_aggregate_demand_composition --subcases
      union_with_constant preceding_prefix_skips_last_row following_group_skips_text_error mixed_windows_skip_null_group empty_input_skips_sum
      min_null_branch partitioned_following_frame aggregated_input_before_window joined_input_before_window shared_materialized_window_results_and_plan
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-demand)
    set_tests_properties(pg_aggregate_demand_composition PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_aggregate_demand_frames --subcases
      reversed_empty_rows_no_others reversed_empty_rows_current_row reversed_empty_rows_group reversed_empty_rows_ties reversed_empty_groups_no_others
      reversed_empty_groups_current_row reversed_empty_groups_group reversed_empty_groups_ties reversed_empty_range_no_others reversed_empty_range_current_row
      reversed_empty_range_group reversed_empty_range_ties exclude_current_only_rows_current_row exclude_current_only_rows_group exclude_current_only_groups_current_row
      exclude_current_only_groups_group exclude_current_only_range_current_row exclude_current_only_range_group following_asc_rows_no_others following_asc_rows_current_row
      following_asc_rows_group following_asc_rows_ties following_asc_groups_no_others following_asc_groups_current_row following_asc_groups_group
      following_asc_groups_ties following_asc_range_no_others following_asc_range_current_row following_asc_range_group following_asc_range_ties
      following_desc_rows_no_others following_desc_rows_current_row following_desc_rows_group following_desc_rows_ties following_desc_groups_no_others
      following_desc_groups_current_row following_desc_groups_group following_desc_groups_ties following_desc_range_no_others following_desc_range_current_row
      following_desc_range_group following_desc_range_ties
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-demand)
    set_tests_properties(pg_aggregate_demand_frames PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_aggregate_demand_types --subcases
      conditional_min_max_date conditional_min_max_time conditional_min_max_timestamp conditional_min_max_timestamptz double_range_offset
      calendar_range_empty_exclusion_date calendar_range_empty_exclusion_time calendar_range_empty_exclusion_timestamp statistical_rows_exclude_current statistical_groups_exclude_ties
      decimal_sum_following_frame
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-demand)
    set_tests_properties(pg_aggregate_demand_types PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_aggregate_demand_slice --subcases
      limit_one limit_one_offset_one sorted_limit_two sorted_limit_zero derived_filter_skips_unneeded_window_rows
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case aggregate-demand)
    set_tests_properties(pg_aggregate_demand_slice PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_window_prefix --subcases
      lag_unneeded_offset_error lead_unneeded_offset_error lag_null_offset_skips_value_and_default lead_unneeded_value lag_signed_offset
      lag_zero_offset lead_needed_prefix_values lead_unneeded_default first_value_current_row last_value_prior_row
      nth_value_current_row nth_invalid_index_outside_prefix nth_dynamic_index nth_null_index nth_empty_excluded_group
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-prefix)
    set_tests_properties(pg_window_prefix PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_window_prefix_errors --subcases
      descending_sort_requires_error_row invalid_nth_index_with_empty_frame offset_division_by_zero
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-prefix)
    set_tests_properties(pg_window_prefix_errors PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_window_initialization --subcases
      ntile_positive_frame ntile_null_frame ntile_negative_frame prepared_ntile_canonical_frame
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-initialization)
    set_tests_properties(pg_window_initialization PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_window_initialization_prepared --subcases
      count_rows_offset count_groups_offset ignored_rows_offset ignored_groups_offset ignored_range_offset
      ignored_calendar_offset calendar_empty_input calendar_zero_limit rows_zero_limit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-initialization)
    set_tests_properties(pg_window_initialization_prepared PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_calendar_expression --subcases
      interval_division interval_times_scalar scalar_times_interval interval_double_negation_and_addition interval_subtraction
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case calendar-expression)
    set_tests_properties(pg_calendar_expression PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_calendar_expression_demand --subcases
      interval_zero_divisor empty_input_zero_divisor limit_zero_suppresses_divisor bound_portal_exposes_live_plan
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case calendar-expression)
    set_tests_properties(pg_calendar_expression_demand PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_network_frontend_syntax --subcases
      block_comment_quoted_identifiers line_comment_grouping projection_alias_filter grouped_projection_alias
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case network-frontend-boundaries)
    set_tests_properties(pg_network_frontend_syntax PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_network_frontend_date --subcases
      literal_date_subtraction external_date_difference external_date_minus_integer
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case network-frontend-boundaries)
    set_tests_properties(pg_network_frontend_date PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_network_frontend_text --subcases
      collation_rejection_projection collation_rejection_ordering default_collation_order pattern_rejection_ilike
      pattern_rejection_not_ilike pattern_rejection_ilike_escape pattern_rejection_similar pattern_rejection_not_similar
      pattern_rejection_regex pattern_rejection_regex_insensitive pattern_rejection_not_regex pattern_rejection_not_regex_insensitive
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case network-frontend-boundaries)
    set_tests_properties(pg_network_frontend_text PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_network_frontend_namespace --subcases
      session_namespace prepared_search_path
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case network-frontend-boundaries)
    set_tests_properties(pg_network_frontend_namespace PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_network_frontend_source_ddl --subcases
      source_ddl_arguments_null_schema source_ddl_arguments_null_relation source_ddl_arguments_null_source source_ddl_arguments_empty_schema
      source_ddl_arguments_empty_relation source_ddl_arguments_empty_source source_ddl_permissions source_ddl_quoted_name
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case network-frontend-boundaries)
    set_tests_properties(pg_network_frontend_source_ddl PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_network_frontend_binder --subcases
      binder_recovery_missing_column binder_recovery_missing_relation binder_recovery_missing_function binder_recovery_non_boolean_where
      binder_recovery_grouping_ungrouped_argument binder_recovery_grouping_expression binder_recovery_nested_aggregate binder_recovery_aggregate_group_key
      binder_recovery_ungrouped_having binder_recovery_scalar_subquery_width binder_recovery_in_subquery_width binder_recovery_any_subquery_width
      binder_recovery_all_subquery_width binder_recovery_not_in_subquery_width binder_recovery_some_subquery_width binder_recovery_row_less_than
      binder_recovery_row_greater_equal binder_recovery_mixed_aggregate_projection binder_recovery_ambiguous_join_column binder_recovery_ungrouped_projection
      binder_recovery_ungrouped_join_having binder_recovery_distinct_order_by_column binder_recovery_distinct_order_by_expression binder_recovery_distinct_on_order_mismatch
      binder_recovery_fetch_with_ties_no_order binder_recovery_offset_fetch_with_ties_no_order binder_recovery_order_ordinal_out_of_range binder_recovery_group_ordinal_out_of_range
      binder_recovery_where_projection_alias binder_recovery_duplicate_derived_column binder_recovery_duplicate_relation_alias binder_recovery_hidden_derived_column
      binder_recovery_hidden_using_alias_column binder_recovery_hidden_relation_name binder_recovery_having_projection_alias binder_recovery_ambiguous_order_alias
      binder_recovery_set_operand_width binder_recovery_duplicate_cte binder_recovery_casefold_duplicate_cte binder_recovery_forward_cte_reference
      binder_recovery_cte_alias_too_wide binder_recovery_hidden_cte_column binder_recovery_incomplete_select
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case network-frontend-boundaries)
    set_tests_properties(pg_network_frontend_binder PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_network_frontend_read_only --subcases
      table_creation_rejection_select_into table_creation_rejection_select_into_temp table_creation_rejection_create_as table_creation_rejection_create_as_no_data
      table_creation_rejection_create_temp_as row_locking_rejection_update row_locking_rejection_no_key_update row_locking_rejection_share
      row_locking_rejection_key_share row_locking_rejection_update_nowait row_locking_rejection_update_skip_locked
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case network-frontend-boundaries)
    set_tests_properties(pg_network_frontend_read_only PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_native_sql_udf --subcases
      strict_input strict_null nullable_input nullable_null
      explicit_nullable_null explicit_strict_null explicit_null_policy_nonnull local_strict_call
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-sql-udf)
    set_tests_properties(pg_native_sql_udf PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_sql_udf_arguments --subcases
      default_argument explicit_argument named_arrow_arguments named_assignment_arguments
      mixed_argument_notation default_nested_call
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-sql-udf)
    set_tests_properties(pg_native_sql_udf_arguments PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_sql_udf_lifecycle --subcases
      dropped_function_and_if_exists overload_resolution_and_drop cached_nested_definition_replacement
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-sql-udf)
    set_tests_properties(pg_native_sql_udf_lifecycle PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_sql_udf_permissions --subcases
      cached_nested_permission_revocation
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-sql-udf)
    set_tests_properties(pg_native_sql_udf_permissions PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_sql_udf_admission --subcases
      volatile_function_rejected_without_side_effect
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-sql-udf)
    set_tests_properties(pg_native_sql_udf_admission PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_sql_udf_protocol --subcases
      extended_describe_generic_and_custom
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-sql-udf)
    set_tests_properties(pg_native_sql_udf_protocol PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_with_ties --subcases
      boundary_peers offset_inside_peer_group descending_null_peers maximum_offset_and_fetch
      zero_fetch_skips_invalid_cast fetch_skips_invalid_cast_after_peers
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-with-ties)
    set_tests_properties(pg_native_with_ties PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_with_ties_correlated --subcases
      correlated_in correlated_exists_zero_fetch correlated_scalar_aggregate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-with-ties)
    set_tests_properties(pg_native_with_ties_correlated PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_with_ties_protocol --subcases
      prepared_fetch_reuse_and_error_recovery describe_parameterized_fetch hidden_order_column_permissions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-with-ties)
    set_tests_properties(pg_native_with_ties_protocol PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_lifecycle --subcases
      average_native_result_and_oid average_empty_input read_write_transaction_rejection repeatable_read_rejection cursor_fetch_and_savepoint_recovery
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-lifecycle)
    set_tests_properties(pg_native_lifecycle PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_native_lifecycle_parameters --subcases
      parameter_inference_custom_plan parameter_inference_generic_plan parameter_inference_auto range_binary_broadcast_format invalid_bigint_text
      bigint_text_overflow incorrect_bind_arity invalid_bigint_binary_width aggregate_having_parameter is_null_parameter
      join_parameter mixed_bind_formats_in_join floating_parameter unsupported_array_parameter projected_parameter
      sql_prepare_reuse_and_explain
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-lifecycle)
    set_tests_properties(pg_native_lifecycle_parameters PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_native_lifecycle_parameter_types --subcases
      integer_text_binary_null boolean_text_binary_null text_text_binary_null date_text_binary_null boolean_false
      text_literal_and_empty date_input_style date_infinity_rejected oversized_text numeric_predicate_text_binary_and_special_values
      numeric_projection_and_describe
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-lifecycle)
    set_tests_properties(pg_native_lifecycle_parameter_types PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_native_lifecycle_parameter_portals --subcases
      interleaved_portals_share_plan rollback_closes_suspended_portal close_releases_suspended_portal rollback_failed_bind_savepoint interleaved_text_portals
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-lifecycle)
    set_tests_properties(pg_native_lifecycle_parameter_portals PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_native_lifecycle_clients --subcases
      psql_native_query libpq_native_query
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-lifecycle)
    set_tests_properties(pg_native_lifecycle_clients PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_native_lifecycle_cancel --subcases
      cancel_running_query statement_timeout_and_subtransaction_recovery
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-lifecycle)
    set_tests_properties(pg_native_lifecycle_cancel PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_native_lifecycle_recovery --subcases
      replace_killed_worker_during_query disconnect_releases_portal backend_death_releases_portal_and_reconnects master_loss_releases_portal_and_frontend_survives
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-lifecycle --worker-replacement-fixture $<TARGET_FILE:worker_replacement_fixture>)
    set_tests_properties(pg_native_lifecycle_recovery PROPERTIES TIMEOUT 300)
    lemo_add_e2e_workflows(pg_native_analyzer --subcases
      integer_division_output_oid integer_addition_output_oid average_output_oid empty_average_output_oid sum_numeric_output_oid
      compiled_sql_uses_native_master_plan
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-analyzer)
    set_tests_properties(pg_native_analyzer PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_analyzer_parameters --subcases
      force_generic_plan_unbounded_direct force_generic_plan_unbounded_coalesce force_generic_plan_fixed_numeric force_custom_plan_unbounded_direct force_custom_plan_unbounded_coalesce
      force_custom_plan_fixed_numeric
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-analyzer)
    set_tests_properties(pg_native_analyzer_parameters PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_set_scope --subcases
      ordinary_set_cte_export correlated_union_all correlated_intersect correlated_union_distinct
      materialized_set_self_join
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-set-scope)
    set_tests_properties(pg_native_set_scope PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_native_default --subcases
      system_catalog_and_local_sql cached_generic_native_plan cached_generic_partition_changes custom_native_replanning
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case native-default)
    set_tests_properties(pg_native_default PROPERTIES TIMEOUT 240)
    lemo_add_e2e_workflows(pg_extension_assessment_sampling --subcases
      bernoulli_descriptor_zero_percent bernoulli_descriptor_qualified_full_seed bernoulli_descriptor_nested_fractional_seed bernoulli_descriptor_materialized_cte
      bernoulli_descriptor_empty_consumer prepared_sample
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case extension-assessment)
    set_tests_properties(pg_extension_assessment_sampling PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_extension_assessment_series --subcases
      integer_execution_target_list integer_execution_nested_extract integer_execution_cross_join integer_execution_with_ordinality row_dependent_descriptor_integer
      row_dependent_descriptor_bigint row_dependent_descriptor_coalesce row_dependent_descriptor_case_expression row_dependent_descriptor_grouped_target
      row_dependent_descriptor_sorted_slice row_dependent_descriptor_grouping_key row_dependent_descriptor_window_partition scalar_descriptor_coalesce
      scalar_descriptor_greatest scalar_descriptor_least scalar_descriptor_in_case scalar_descriptor_cast_text_to_integer
      scalar_descriptor_length_cast_bigint scalar_descriptor_absolute_constants scalar_descriptor_absolute_column scalar_descriptor_modulo
      scalar_descriptor_negation scalar_descriptor_length_column scalar_descriptor_nested_string_functions scalar_descriptor_like_case
      scalar_descriptor_cast_double_to_bigint scalar_descriptor_power_cast scalar_descriptor_nested_series scalar_descriptor_parallel_targets
      scalar_descriptor_null_argument scalar_descriptor_grouped_target scalar_descriptor_lateral_ordinality scalar_descriptor_rows_from_ordinality
      scalar_admission_subquery scalar_admission_aggregate scalar_admission_window scalar_admission_volatile
      scalar_admission_nested_volatile arithmetic_descriptor_integer_constants arithmetic_descriptor_bigint_constants arithmetic_descriptor_addition
      arithmetic_descriptor_subtraction arithmetic_descriptor_sorted_multiplication arithmetic_descriptor_grouped_addition arithmetic_descriptor_nested_parallel
      arithmetic_descriptor_null_addition arithmetic_descriptor_empty_overflow arithmetic_descriptor_lateral_ordinality arithmetic_descriptor_rows_from_ordinality
      lateral_normalization_absolute_bound lateral_normalization_arithmetic_bound lateral_normalization_explicit_correlation lateral_normalization_implicit_correlation
      lateral_normalization_left_join_predicate lateral_normalization_bigint_bound lateral_normalization_left_join_nullable_bound lateral_normalization_chained_correlation
      lateral_normalization_nested_capture lateral_normalization_constant_bound lateral_admission
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case extension-assessment)
    set_tests_properties(pg_extension_assessment_series PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_extension_assessment_rows_from --subcases
      rows_from_descriptor_arithmetic_bounds rows_from_descriptor_constant_pair rows_from_descriptor_mixed_three_series rows_from_descriptor_explicit_correlation
      rows_from_descriptor_implicit_correlation rows_from_descriptor_left_join_predicate rows_from_descriptor_nullable_bound rows_from_descriptor_zero_step
      rows_from_descriptor_repeated_series rows_from_descriptor_nested_capture rows_from_admission_division_in_bound rows_from_admission_mixed_generator
      rows_from_admission_too_many_generators rows_from_cached_describe_uncorrelated_generic rows_from_cached_describe_uncorrelated_custom rows_from_cached_describe_lateral_generic
      rows_from_cached_describe_lateral_custom rows_from_ordinal_descriptor_constant_pair rows_from_ordinal_descriptor_filtered_three_series rows_from_ordinal_descriptor_null_and_reverse_bounds
      rows_from_ordinal_descriptor_zero_step rows_from_ordinal_descriptor_implicit_correlation rows_from_ordinal_descriptor_left_join_predicate rows_from_ordinal_descriptor_nullable_bound
      rows_from_ordinal_descriptor_repeated_series rows_from_ordinal_admission_nested_capture rows_from_ordinal_admission_mixed_generator rows_from_ordinal_admission_too_many_generators
      rows_from_ordinal_cached_describe_uncorrelated_generic rows_from_ordinal_cached_describe_uncorrelated_custom rows_from_ordinal_cached_describe_lateral_generic rows_from_ordinal_cached_describe_lateral_custom
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case extension-assessment)
    set_tests_properties(pg_extension_assessment_rows_from PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_extension_assessment_targets --subcases
      parallel_descriptor_three_series parallel_descriptor_sorted_slice parallel_descriptor_order_by_series parallel_descriptor_grouping_keys
      parallel_descriptor_window_partition parallel_descriptor_repeated_order_keys parallel_descriptor_zero_step parallel_descriptor_lateral_projection
      parallel_descriptor_repeated_targets layered_descriptor_nested_bound layered_descriptor_both_bounds layered_descriptor_parallel_series
      layered_descriptor_bigint_nested layered_descriptor_mixed_integer_cast layered_descriptor_limit_subquery layered_descriptor_sorted_slice
      layered_descriptor_order_by_series layered_descriptor_grouped_parallel layered_descriptor_grouped_layers layered_descriptor_having
      layered_descriptor_window_partition layered_descriptor_distinct_on layered_descriptor_null_bound layered_descriptor_empty_consumer
      layered_admission_division_in_bound layered_admission_from_nested_series layered_admission_nested_unnest parallel_cached_describe_generic
      parallel_cached_describe_custom layered_cached_describe_generic layered_cached_describe_custom ordinal_lateral_normalization_explicit
      ordinal_lateral_normalization_implicit ordinal_lateral_normalization_left_bigint ordinal_lateral_normalization_reverse_filtered ordinal_lateral_normalization_nullable
      ordinal_lateral_normalization_zero_step ordinal_lateral_normalization_empty_reverse ordinal_lateral_normalization_ancestor ordinal_lateral_normalization_deep_ancestor
      ordinal_lateral_normalization_two_ancestor_sources ordinal_lateral_normalization_ancestor_rows_from lateral_cached_describe_plain_generic lateral_cached_describe_plain_custom
      lateral_cached_describe_ordinality_generic lateral_cached_describe_ordinality_custom
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case extension-assessment)
    set_tests_properties(pg_extension_assessment_targets PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_extension_assessment_permissions --subcases
      generator_cached_acl_lateral_integer generator_cached_acl_lateral_ordinality_integer generator_cached_acl_layered_integer generator_cached_acl_rows_from_integer
      generator_cached_acl_rows_from_ordinality_integer generator_cached_acl_layered_bigint generator_cached_acl_rows_from_bigint generator_cached_acl_rows_from_ordinality_bigint
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case extension-assessment)
    set_tests_properties(pg_extension_assessment_permissions PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_extension_assessment_native_oracle --subcases
      native_generator_and_recursive_oracle_descending_table native_generator_and_recursive_oracle_zero_step_scalar native_generator_and_recursive_oracle_null_table native_generator_and_recursive_oracle_recursive_distinct
      native_generator_and_recursive_oracle_zero_step_table_error
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case extension-assessment)
    set_tests_properties(pg_extension_assessment_native_oracle PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_extension_assessment_admission --subcases
      recursive_union_all recursive_union_distinct recursive_unused lateral_series
      rows_from_zip rows_from_combined_ordinal unnest sample_custom_handler
      sample_bernoulli_zero sample_qualified_bernoulli_full sample_system_zero sample_system_full_seed
      sample_derived sample_materialized_cte sample_empty_consumer
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case extension-assessment)
    set_tests_properties(pg_extension_assessment_admission PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_lazy_offset --subcases
      lag_negative_one_division_at_start_constant_default lag_negative_one_division_at_start_expression_default lag_negative_one_division_at_end_constant_default lag_negative_one_division_at_end_expression_default lag_zero_division_at_start_constant_default
      lag_zero_division_at_start_expression_default lag_zero_division_at_end_constant_default lag_zero_division_at_end_expression_default lag_one_division_at_start_constant_default lag_one_division_at_start_expression_default
      lag_one_division_at_end_constant_default lag_one_division_at_end_expression_default lag_two_division_at_start_constant_default lag_two_division_at_start_expression_default lag_two_division_at_end_constant_default
      lag_two_division_at_end_expression_default lag_null_division_at_start_constant_default lag_null_division_at_start_expression_default lag_null_division_at_end_constant_default lag_null_division_at_end_expression_default
      lead_negative_one_division_at_start_constant_default lead_negative_one_division_at_start_expression_default lead_negative_one_division_at_end_constant_default lead_negative_one_division_at_end_expression_default lead_zero_division_at_start_constant_default
      lead_zero_division_at_start_expression_default lead_zero_division_at_end_constant_default lead_zero_division_at_end_expression_default lead_one_division_at_start_constant_default lead_one_division_at_start_expression_default
      lead_one_division_at_end_constant_default lead_one_division_at_end_expression_default lead_two_division_at_start_constant_default lead_two_division_at_start_expression_default lead_two_division_at_end_constant_default
      lead_two_division_at_end_expression_default lead_null_division_at_start_constant_default lead_null_division_at_start_expression_default lead_null_division_at_end_constant_default lead_null_division_at_end_expression_default
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lazy-offset)
    set_tests_properties(pg_lazy_offset PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_lazy_offset_dynamic --subcases
      lag_row_dependent_offset lead_row_dependent_null_or_zero null_offset_skips_invalid_value_and_default lead_negative_substring_skipped lag_default_only_when_needed
      null_offset_skips_invalid_substrings throwing_offset empty_input singleton_skips_throwing_input
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lazy-offset)
    set_tests_properties(pg_lazy_offset_dynamic PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_lazy_offset_composition --subcases
      mixed_window_requires_throwing_default mixed_window_preserves_neighbor_values peer_order_preserves_neighbor_identity partitioned_default_first_in_each_partition materialized_window_self_join
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lazy-offset)
    set_tests_properties(pg_lazy_offset_composition PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_window_values --subcases
      items_id items_amount items_label items_active items_day
      money_price small_numbers_value real_numbers_value lag_uuid_value lag_blob_value
      lag_timestamp_value lag_time_value lag_timestamptz_value lag_tinyint_value lag_utinyint_value
      lag_usmallint_value lag_uinteger_value lag_ubigint_value lag_double_value
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-values)
    set_tests_properties(pg_window_values PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_window_values_frames --subcases
      rows_with_preceding_and_following_no_others rows_with_preceding_and_following_current_row rows_with_preceding_and_following_group rows_with_preceding_and_following_ties rows_current_no_others
      rows_current_current_row rows_current_group rows_current_ties rows_empty_no_others rows_empty_current_row
      rows_empty_group rows_empty_ties range_prefix_no_others range_prefix_current_row range_prefix_group
      range_prefix_ties groups_neighbors_no_others groups_neighbors_current_row groups_neighbors_group groups_neighbors_ties
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-values)
    set_tests_properties(pg_window_values_frames PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_window_values_composition --subcases
      nested_last_value nested_rank mixed_partitioned_group_frame empty_input_invalid_nth nth_null_and_beyond_frame
      saturated_following materialized_last_value_self_join window_over_grouped_average typed_null_values
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-values)
    set_tests_properties(pg_window_values_composition PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_window_values_protocol --subcases
      prepared_nth_valid_null_and_invalid_index
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-values)
    set_tests_properties(pg_window_values_protocol PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_window_values_demand --subcases
      first_and_last_only_requested_values first_and_last_skip_empty_frame nth_only_requested_value nth_null_skips_throwing_value last_value_excludes_current_error_row
      nth_dynamic_index first_value_skips_later_substring_error throwing_nth_index throwing_index_even_with_empty_frame first_value_requires_throwing_input
      last_value_requires_throwing_substring group_neighbors_no_exclusion group_neighbors_exclude_current group_neighbors_exclude_group group_neighbors_exclude_ties
      empty_excluded_group_skips_value_errors empty_input_skips_nth_index_error
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-values)
    set_tests_properties(pg_window_values_demand PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_window_values_planning --subcases
      compile_lazy_frame_value compile_mixed_partitioned_frame
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-values)
    set_tests_properties(pg_window_values_planning PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_window_frames --subcases
      asc_unbounded_prefix_no_others asc_unbounded_prefix_current_row asc_unbounded_prefix_group asc_unbounded_prefix_ties asc_one_preceding_no_others
      asc_one_preceding_current_row asc_one_preceding_group asc_one_preceding_ties asc_one_following_no_others asc_one_following_current_row
      asc_one_following_group asc_one_following_ties asc_neighbors_no_others asc_neighbors_current_row asc_neighbors_group
      asc_neighbors_ties asc_current_group_no_others asc_current_group_current_row asc_current_group_group asc_current_group_ties
      asc_previous_groups_no_others asc_previous_groups_current_row asc_previous_groups_group asc_previous_groups_ties asc_reversed_empty_no_others
      asc_reversed_empty_current_row asc_reversed_empty_group asc_reversed_empty_ties asc_saturated_following_no_others asc_saturated_following_current_row
      asc_saturated_following_group asc_saturated_following_ties desc_unbounded_prefix_no_others desc_unbounded_prefix_current_row desc_unbounded_prefix_group
      desc_unbounded_prefix_ties desc_one_preceding_no_others desc_one_preceding_current_row desc_one_preceding_group desc_one_preceding_ties
      desc_one_following_no_others desc_one_following_current_row desc_one_following_group desc_one_following_ties desc_neighbors_no_others
      desc_neighbors_current_row desc_neighbors_group desc_neighbors_ties desc_current_group_no_others desc_current_group_current_row
      desc_current_group_group desc_current_group_ties desc_previous_groups_no_others desc_previous_groups_current_row desc_previous_groups_group
      desc_previous_groups_ties desc_reversed_empty_no_others desc_reversed_empty_current_row desc_reversed_empty_group desc_reversed_empty_ties
      desc_saturated_following_no_others desc_saturated_following_current_row desc_saturated_following_group desc_saturated_following_ties
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-frames)
    set_tests_properties(pg_window_frames PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_window_frames_rows_range --subcases
      rows_full_no_others rows_full_current_row rows_full_group rows_full_ties rows_current_no_others
      rows_current_current_row rows_current_group rows_current_ties range_prefix_no_others range_prefix_current_row
      range_prefix_group range_prefix_ties empty_input singleton_excludes_own_group mixed_partitioned_group_window
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-frames)
    set_tests_properties(pg_window_frames_rows_range PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_window_frames_prepared --subcases
      prepared_group_offsets_and_invalid_values
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case window-frames)
    set_tests_properties(pg_window_frames_prepared PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_quantified_subquery_routing --subcases
      in_filter not_in_filter in_and_not_in_projection disjunctive_filter false_conjunction
      nested_in shared_materialized_rhs any_empty_rhs any_first_row any_first_four_rows
      all_empty_rhs all_first_row all_first_four_rows
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case quantified-subquery)
    set_tests_properties(pg_quantified_subquery_routing PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_quantified_subquery_correlated --subcases
      any_correlated_rhs all_correlated_rhs materialized_cte_all_filter_and_slice
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case quantified-subquery)
    set_tests_properties(pg_quantified_subquery_correlated PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_quantified_subquery_any --subcases
      any_equal_mixed_values any_equal_empty_rhs any_equal_first_row any_equal_first_three_rows any_equal_second_row
      any_not_equal_mixed_values any_not_equal_empty_rhs any_not_equal_first_row any_not_equal_first_three_rows any_not_equal_second_row
      any_less_than_mixed_values any_less_than_empty_rhs any_less_than_first_row any_less_than_first_three_rows any_less_than_second_row
      any_less_or_equal_mixed_values any_less_or_equal_empty_rhs any_less_or_equal_first_row any_less_or_equal_first_three_rows any_less_or_equal_second_row
      any_greater_than_mixed_values any_greater_than_empty_rhs any_greater_than_first_row any_greater_than_first_three_rows any_greater_than_second_row
      any_greater_or_equal_mixed_values any_greater_or_equal_empty_rhs any_greater_or_equal_first_row any_greater_or_equal_first_three_rows any_greater_or_equal_second_row
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case quantified-subquery)
    set_tests_properties(pg_quantified_subquery_any PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_quantified_subquery_all --subcases
      all_equal_mixed_values all_equal_empty_rhs all_equal_first_row all_equal_first_three_rows all_equal_second_row
      all_not_equal_mixed_values all_not_equal_empty_rhs all_not_equal_first_row all_not_equal_first_three_rows all_not_equal_second_row
      all_less_than_mixed_values all_less_than_empty_rhs all_less_than_first_row all_less_than_first_three_rows all_less_than_second_row
      all_less_or_equal_mixed_values all_less_or_equal_empty_rhs all_less_or_equal_first_row all_less_or_equal_first_three_rows all_less_or_equal_second_row
      all_greater_than_mixed_values all_greater_than_empty_rhs all_greater_than_first_row all_greater_than_first_three_rows all_greater_than_second_row
      all_greater_or_equal_mixed_values all_greater_or_equal_empty_rhs all_greater_or_equal_first_row all_greater_or_equal_first_three_rows all_greater_or_equal_second_row
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case quantified-subquery)
    set_tests_properties(pg_quantified_subquery_all PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_quantified_subquery_null_operand --subcases
      null_operand_any_empty_rhs null_operand_any_first_three_rows null_operand_any_first_row null_operand_all_empty_rhs null_operand_all_first_three_rows
      null_operand_all_first_row
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case quantified-subquery)
    set_tests_properties(pg_quantified_subquery_null_operand PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_quantified_subquery_label --subcases
      label_any_equal label_any_not_equal label_any_less_than label_any_less_or_equal label_any_greater_than
      label_any_greater_or_equal label_all_equal label_all_not_equal label_all_less_than label_all_less_or_equal
      label_all_greater_than label_all_greater_or_equal
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case quantified-subquery)
    set_tests_properties(pg_quantified_subquery_label PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_quantified_subquery_day --subcases
      day_any_equal day_any_not_equal day_any_less_than day_any_less_or_equal day_any_greater_than
      day_any_greater_or_equal day_all_equal day_all_not_equal day_all_less_than day_all_less_or_equal
      day_all_greater_than day_all_greater_or_equal
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case quantified-subquery)
    set_tests_properties(pg_quantified_subquery_day PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_quantified_subquery_price --subcases
      price_any_equal price_any_not_equal price_any_less_than price_any_less_or_equal price_any_greater_than
      price_any_greater_or_equal price_all_equal price_all_not_equal price_all_less_than price_all_less_or_equal
      price_all_greater_than price_all_greater_or_equal
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case quantified-subquery)
    set_tests_properties(pg_quantified_subquery_price PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_quantified_subquery_real --subcases
      real_any_equal real_any_not_equal real_any_less_than real_any_less_or_equal real_any_greater_than
      real_any_greater_or_equal real_all_equal real_all_not_equal real_all_less_than real_all_less_or_equal
      real_all_greater_than real_all_greater_or_equal
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case quantified-subquery)
    set_tests_properties(pg_quantified_subquery_real PROPERTIES TIMEOUT 180)
    lemo_add_e2e_workflows(pg_fractional_ranking --subcases
      global_amount_asc_default_frame global_amount_asc_rows_prefix global_amount_asc_groups_exclude_ties global_amount_desc_default_frame global_amount_desc_rows_prefix
      global_amount_desc_groups_exclude_ties global_label_nulls_last_default_frame global_label_nulls_last_rows_prefix global_label_nulls_last_groups_exclude_ties global_day_id_default_frame
      global_day_id_rows_prefix global_day_id_groups_exclude_ties
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case fractional-ranking)
    set_tests_properties(pg_fractional_ranking PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_fractional_ranking_partitioned --subcases
      partitioned_amount_asc_default_frame partitioned_amount_asc_rows_prefix partitioned_amount_asc_groups_exclude_ties partitioned_amount_desc_default_frame partitioned_amount_desc_rows_prefix
      partitioned_amount_desc_groups_exclude_ties partitioned_label_nulls_last_default_frame partitioned_label_nulls_last_rows_prefix partitioned_label_nulls_last_groups_exclude_ties partitioned_day_id_default_frame
      partitioned_day_id_rows_prefix partitioned_day_id_groups_exclude_ties
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case fractional-ranking)
    set_tests_properties(pg_fractional_ranking_partitioned PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_fractional_ranking_composition --subcases
      singleton empty_input three_rows mixed_partitioned_ranking_aggregate_offset filtered_nested_ranking_with_slice
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case fractional-ranking)
    set_tests_properties(pg_fractional_ranking_composition PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_lag_lead_typed --subcases
      items_id_lag_implicit_offset items_id_lag_zero_offset items_id_lag_explicit_default items_amount_lag_implicit_offset items_amount_lag_zero_offset
      items_amount_lag_explicit_default items_label_lag_implicit_offset items_label_lag_zero_offset items_label_lag_explicit_default items_active_lag_implicit_offset
      items_active_lag_zero_offset items_active_lag_explicit_default items_day_lag_implicit_offset items_day_lag_zero_offset items_day_lag_explicit_default
      money_price_lag_implicit_offset money_price_lag_zero_offset money_price_lag_explicit_default money_wide_lag_implicit_offset money_wide_lag_zero_offset
      money_wide_lag_explicit_default small_numbers_value_lag_implicit_offset small_numbers_value_lag_zero_offset small_numbers_value_lag_explicit_default real_numbers_value_lag_implicit_offset
      real_numbers_value_lag_zero_offset real_numbers_value_lag_explicit_default floating_value_lag_implicit_offset floating_value_lag_zero_offset floating_value_lag_explicit_default
      items_id_lead_implicit_offset items_id_lead_zero_offset items_id_lead_explicit_default items_amount_lead_implicit_offset items_amount_lead_zero_offset
      items_amount_lead_explicit_default items_label_lead_implicit_offset items_label_lead_zero_offset items_label_lead_explicit_default items_active_lead_implicit_offset
      items_active_lead_zero_offset items_active_lead_explicit_default items_day_lead_implicit_offset items_day_lead_zero_offset items_day_lead_explicit_default
      money_price_lead_implicit_offset money_price_lead_zero_offset money_price_lead_explicit_default money_wide_lead_implicit_offset money_wide_lead_zero_offset
      money_wide_lead_explicit_default small_numbers_value_lead_implicit_offset small_numbers_value_lead_zero_offset small_numbers_value_lead_explicit_default real_numbers_value_lead_implicit_offset
      real_numbers_value_lead_zero_offset real_numbers_value_lead_explicit_default floating_value_lead_implicit_offset floating_value_lead_zero_offset floating_value_lead_explicit_default
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lag-lead)
    set_tests_properties(pg_lag_lead_typed PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_lag_lead_native_types --subcases
      native_uuid native_blob native_timestamp native_time native_timestamptz
      native_tinyint native_utinyint native_usmallint native_uinteger native_ubigint
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lag-lead)
    set_tests_properties(pg_lag_lead_native_types PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_lag_lead_offsets --subcases
      lag_negative lag_null lag_max_int lag_min_int lag_row_dependent
      lead_negative lead_null lead_max_int lead_min_int lead_row_dependent
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lag-lead)
    set_tests_properties(pg_lag_lead_offsets PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_lag_lead_frames --subcases
      lag_lead_ignore_rows lag_lead_ignore_range lag_lead_ignore_groups_exclusion negative_rows_bound null_groups_bound
      null_range_bound mixed_range_independent_oracle
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lag-lead)
    set_tests_properties(pg_lag_lead_frames PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_lag_lead --subcases
      partitioned_mixed_window empty_input null_numeric_default nested_lead_of_lag nested_lag_of_lag
      nested_lead_of_lead nested_filter_and_slice materialized_aggregate_before_lag materialized_division_before_lead peer_order_shared_by_row_number_and_offsets
      unordered_neighbor_identity
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lag-lead)
    set_tests_properties(pg_lag_lead PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_lag_lead_prepared --subcases
      prepared_offsets_and_defaults narrowed_frame_error_and_recovery cached_function_permission_revocation
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lag-lead)
    set_tests_properties(pg_lag_lead_prepared PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_lag_lead_protocol --subcases
      describe_integer_lag describe_text_lead describe_decimal_lag
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lag-lead)
    set_tests_properties(pg_lag_lead_protocol PROPERTIES TIMEOUT 120)
    lemo_add_e2e_workflows(pg_lag_lead_errors --subcases
      throwing_lag_value throwing_lead_default throwing_lag_offset
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_resident.py" --metadata-binary "${LEMO_METADATA_BINARY}" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> --case lag-lead)
    set_tests_properties(pg_lag_lead_errors PROPERTIES TIMEOUT 120)
    add_test(NAME cluster_service COMMAND lemo_it_scenario_test cluster_service -1 -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_cluster_service.py" $<TARGET_FILE:lemo> scheduler $<TARGET_FILE:cluster_service_fixture> "${LEMO_METADATA_BINARY}")
    lemo_label_googletest(cluster_service)
    add_test(NAME cluster_service_cli COMMAND lemo_it_scenario_test cluster_service_cli -1 -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_cluster_service.py" $<TARGET_FILE:lemo> cli $<TARGET_FILE:aggregate_contract_fixture> "${LEMO_METADATA_BINARY}")
    lemo_label_googletest(cluster_service_cli)
    add_test(NAME cluster_service_master_identity COMMAND lemo_it_scenario_test cluster_service_master_identity -1 -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_cluster_service.py" $<TARGET_FILE:lemo> identity $<TARGET_FILE:aggregate_contract_fixture> "${LEMO_METADATA_BINARY}")
    lemo_label_googletest(cluster_service_master_identity)
    add_test(NAME cluster_service_remote_result COMMAND lemo_it_scenario_test cluster_service_remote_result -1 -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_cluster_service.py" $<TARGET_FILE:lemo> remote-result $<TARGET_FILE:cluster_service_fixture> $<TARGET_FILE:cluster_membership_server_fixture> "${LEMO_METADATA_BINARY}")
    lemo_label_googletest(cluster_service_remote_result)
    add_test(NAME cluster_service_s3_download COMMAND lemo_it_scenario_test cluster_service_s3_download -1 -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_cluster_service.py" $<TARGET_FILE:lemo> s3-download $<TARGET_FILE:cluster_service_fixture> "${LEMO_DUCKDB_EXTENSIONS}" "${LEMO_METADATA_BINARY}")
    lemo_label_googletest(cluster_service_s3_download)
    set_tests_properties(cluster_service cluster_service_cli cluster_service_master_identity cluster_service_remote_result cluster_service_s3_download PROPERTIES TIMEOUT 180)
    add_test(NAME spark_sql_slice COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_slice
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_slice" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_group_by COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_group_by
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_group_by" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_set_operations COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_set_operations
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_set_operations" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_time_zone COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_time_zone
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_time_zone" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_calendar_names COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_calendar_names
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_calendar_names" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_expressions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_expressions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_expressions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_expression_aggregates COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_expression_aggregates
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_expression_aggregates" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_numeric_expressions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_numeric_expressions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_numeric_expressions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_binary_expressions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_binary_expressions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_binary_expressions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_null_expressions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_null_expressions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_null_expressions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_text_expressions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_text_expressions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_text_expressions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_numeric_casts COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_numeric_casts
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_numeric_casts" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_scalar_casts COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_scalar_casts
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_scalar_casts" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_parse_expressions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_parse_expressions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_parse_expressions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_subquery_expressions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_subquery_expressions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_subquery_expressions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_binary_overlay COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_binary_overlay
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_binary_overlay" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_membership COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_membership
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_membership" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_values COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_values
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_values" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_try_arithmetic COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_try_arithmetic
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_try_arithmetic" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_arithmetic COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_arithmetic
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_arithmetic" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_try_cast COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_try_cast
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_try_cast" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_value_types COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_value_types
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_value_types" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_window_ranking COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_window_ranking
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_window_ranking" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_window_values COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_window_values
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_window_values" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_range COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_range
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_range" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_aggregate_functions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_aggregate_functions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_aggregate_functions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_sampling COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_sampling
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_sampling" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_statistical_aggregates COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_statistical_aggregates
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_statistical_aggregates" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_grouping COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_grouping
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_grouping" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_aggregate_filters COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_aggregate_filters
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_aggregate_filters" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_projection COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_projection
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_projection" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_joins COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_joins
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_joins" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_case COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_case
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_case" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_cli_script COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_cli_script
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_cli_script" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_catalog_metadata COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_catalog_metadata
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_catalog_metadata" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_session_views COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_session_views
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_session_views" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_session COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_session
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_session" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_numeric_functions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_numeric_functions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_numeric_functions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_ordering COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_ordering
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_ordering" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_literals COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_literals
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_literals" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_authorization COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_authorization
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_authorization" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_binary_functions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_binary_functions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_binary_functions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_read_syntax COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_read_syntax
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_read_syntax" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_string_functions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_string_functions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_string_functions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_projection_checks COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_projection_checks
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_projection_checks" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_temporal COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_temporal
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_temporal" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_division COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_division
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_division" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_atomic_comparison COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_atomic_comparison
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_atomic_comparison" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_type_inspection COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_type_inspection
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_type_inspection" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_date_functions COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_date_functions
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_date_functions" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_window_range COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_window_range
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_window_range" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_insert COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_insert
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_insert" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_expression_errors COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_expression_errors
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_expression_errors" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_insert_assignment COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_insert_assignment
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_insert_assignment" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_insert_validation COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_insert_validation
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_insert_validation" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    add_test(NAME spark_sql_insert_authorization COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" spark_sql_insert_authorization
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_spark_sql.py::test_insert_authorization" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    set_tests_properties(spark_sql_slice spark_sql_group_by spark_sql_set_operations spark_sql_time_zone spark_sql_calendar_names spark_sql_expressions spark_sql_expression_aggregates spark_sql_numeric_expressions spark_sql_binary_expressions spark_sql_null_expressions spark_sql_text_expressions spark_sql_numeric_casts spark_sql_scalar_casts spark_sql_parse_expressions spark_sql_subquery_expressions spark_sql_binary_overlay spark_sql_expression_errors spark_sql_membership spark_sql_values spark_sql_try_arithmetic spark_sql_arithmetic spark_sql_try_cast spark_sql_value_types spark_sql_window_ranking spark_sql_window_values spark_sql_range spark_sql_aggregate_functions spark_sql_sampling spark_sql_statistical_aggregates spark_sql_grouping spark_sql_aggregate_filters spark_sql_projection spark_sql_joins spark_sql_case spark_sql_cli_script spark_sql_catalog_metadata spark_sql_session_views spark_sql_session spark_sql_numeric_functions spark_sql_ordering spark_sql_literals spark_sql_authorization spark_sql_binary_functions spark_sql_read_syntax spark_sql_string_functions spark_sql_projection_checks spark_sql_temporal spark_sql_division spark_sql_atomic_comparison spark_sql_type_inspection spark_sql_date_functions spark_sql_window_range spark_sql_insert spark_sql_insert_assignment spark_sql_insert_validation spark_sql_insert_authorization PROPERTIES TIMEOUT 120)
    if(NOT EXISTS "${LEMO_PG_FRONTEND_DEPS}/install/bin/pg_config")
      message(FATAL_ERROR "Prepare pinned PG first: python3 scripts/bootstrap_pg.py --deps PATH")
    endif()
  endif()
endmacro()

macro(lemo_register_integration_tests_part_090)
# Included in the root source scope; original ordering/conditions are preserved.

  if(LEMO_ICEBERG_FIXTURE)
  endif()
endmacro()

macro(lemo_register_integration_tests_part_105)
# Included in the root source scope; original ordering/conditions are preserved.

  include(cmake/TestLabels.cmake)

endmacro()
