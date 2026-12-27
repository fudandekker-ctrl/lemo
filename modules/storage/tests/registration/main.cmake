# Module-owned registration; macros preserve the original caller scope.

macro(lemo_register_storage_tests_part_081)
# Included in the root source scope; original ordering/conditions are preserved.

  if(Python3_Interpreter_FOUND)
    if(LEMO_S3_TEST_PYTHON)
      add_test(NAME worker_resources COMMAND lemo_it_scenario_test worker_resources -1 -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_worker_resources.py" $<TARGET_FILE:lemo>)
      lemo_label_googletest(worker_resources)
      set_tests_properties(worker_resources PROPERTIES TIMEOUT 60)
    endif()
    if(LEMO_HDFSPP_ROOT AND LEMO_S3_TEST_PYTHON)
    endif()
    if(LEMO_HDFS_WRITER_ROOT)
    endif()
  endif()
endmacro()

macro(lemo_register_storage_tests_part_085)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(immutable_file_test modules/storage/files/tests/immutable_file_test.cpp)
  target_link_libraries(immutable_file_test PRIVATE lemo_executor lemo_storage)
  target_compile_options(immutable_file_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME immutable_file COMMAND immutable_file_test)
  lemo_use_googletest(immutable_file_test immutable_file)
  set_tests_properties(immutable_file PROPERTIES TIMEOUT 30)
endmacro()

macro(lemo_register_storage_tests_part_087)
# Included in the root source scope; original ordering/conditions are preserved.

  if(LEMO_S3_TEST_PYTHON AND EXISTS "${LEMO_METADATA_BINARY}")
    add_test(NAME pg_iceberg_tpcds_nightly_partition COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_iceberg_tpcds_nightly_partition --scenario partitioned_tpcds_nightly -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --tpcds-nightly-partition --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_iceberg_tpcds_nightly_partition PROPERTIES TIMEOUT 7200 RUN_SERIAL TRUE)
    add_test(NAME pg_iceberg_tpcds_partition COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_iceberg_tpcds_partition --scenario partitioned_tpcds_compaction -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --tpcds-partition)
    set_tests_properties(pg_iceberg_tpcds_partition PROPERTIES TIMEOUT 900 RUN_SERIAL TRUE)
    add_test(NAME pg_iceberg_schema_recovery COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_iceberg_schema_recovery --scenario schema_recovery -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --schema-recovery-only)
    add_test(NAME pg_external_iceberg COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_external_iceberg --scenario external_sql_append
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_external_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" local "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_external_iceberg PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    add_test(NAME pg_external_iceberg_hdfs COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_external_iceberg_hdfs --scenario external_sql_append_hdfs
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_external_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" hdfs "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_external_iceberg_hdfs PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    add_test(NAME pg_external_iceberg_hdfs_real COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_external_iceberg_hdfs_real --scenario external_sql_append_hdfs_real
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_external_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" hdfs-real "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_external_iceberg_hdfs_real PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    add_test(NAME pg_external_iceberg_s3 COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_external_iceberg_s3 --scenario external_sql_append_s3
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_external_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" s3 "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_external_iceberg_s3 PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    add_test(NAME pg_external_iceberg_rest COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_external_iceberg_rest --scenario external_sql_append_rest
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_external_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" rest "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_external_iceberg_rest PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    add_test(NAME pg_iceberg_create_recovery COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_iceberg_create_recovery --scenario create_recovery -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --create-recovery-only)
    set_tests_properties(pg_iceberg_create_recovery PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    set_tests_properties(pg_iceberg_schema_recovery PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_sql_ddl --cases
      add_column_reject_duplicate_lowercase add_column_reject_duplicate_uppercase add_column_reject_duplicate_quoted add_column_reject_not_null
      add_column_reject_default add_column_reject_generated add_column_reject_identity add_column_reject_unique
      add_column_reject_check add_column_reject_primary_key add_column_reject_reference add_column_reject_bounded_varchar
      add_column_reject_timestamp_precision add_column_reject_unbounded_numeric add_column_reject_excess_numeric_precision add_column_reject_scale_above_precision
      add_column_reject_negative_scale add_column_reject_if_not_exists_lowercase add_column_reject_if_not_exists_uppercase add_column_reject_if_not_exists_quoted
      add_column_reject_if_not_exists_missing add_column_reject_two_additions add_column_reject_add_then_drop add_column_reject_drop_then_add
      add_column_reject_add_then_default add_column_reject_default_then_add add_column_missing_table add_column_reject_reader
      add_column_suspended_portal_lock add_column_owner_search_path add_column_prepared_plan_invalidation add_column_if_exists_missing_table
      add_column_reject_transaction drop_suspended_portal_lock drop_reject_view_dependency drop_reject_event_trigger
      drop_reject_not_owner drop_reject_transaction drop_reject_cascade drop_reject_if_exists
      drop_reject_managed_then_local drop_reject_local_then_managed create_without_schema_privilege create_status_without_privilege
      create_recover_without_privilege create_initialize_without_privilege create_concurrent_same_name create_search_path_isolation
      create_basic_column_lifecycle create_extended_column_roundtrip create_numeric_minimum_precision create_numeric_maximum_scale
      create_decimal_alias create_dec_alias create_numeric_default_scale create_external_publication_conflict
      create_if_not_exists_rejected create_quoted_if_not_exists_rejected create_reject_unmapped_schema create_reject_missing_schema
      create_reject_default create_reject_mixed_case_column create_reject_space_in_column create_reject_non_ascii_column
      create_reject_reserved_column create_reject_generated_column create_reject_identity_column create_reject_collation
      create_reject_named_not_null create_reject_column_primary_key create_reject_column_unique create_reject_column_check
      create_reject_table_check create_reject_column_reference create_reject_table_primary_key create_reject_table_unique
      create_reject_table_foreign_key create_reject_duplicate_column create_reject_duplicate_case_folded_column create_reject_duplicate_quoted_column
      create_reject_unlogged create_reject_using_heap create_reject_inherits create_reject_numeric_unbounded
      create_reject_numeric_excess_precision create_reject_numeric_scale_above_precision create_reject_numeric_negative_scale create_reject_partition_missing_column
      create_reject_partition_transform_without_column create_reject_partition_month create_reject_partition_identity_transform create_reject_partition_duplicate_transform
      create_reject_partition_case_mismatch create_reject_partition_duplicate_column_option create_reject_partition_conflicting_spec create_reject_not_null_then_null
      create_reject_null_then_not_null create_reject_transaction optional_column_schema_change add_column_abort_before_publication
      add_column_recover_after_publication add_column_recover_after_frontend_restart add_column_replay_receipt_after_restart drop_abort_before_publication
      drop_recover_after_gc drop_held_read_and_recreate drop_recover_after_mapping_replacement create_managed_table_lifecycle
      create_crash_before_publication create_published_restart_recovery create_retired_receipt_recovery
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --sql-ddl-only)
    set_tests_properties(pg_iceberg_sql_ddl PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_sql_ddl_partition_identity --cases
      identity_date identity_interleaved_append identity_integer identity_text
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --sql-ddl-only)
    set_tests_properties(pg_iceberg_sql_ddl_partition_identity PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_sql_ddl_partition_typed --cases
      identity_boolean_decimal identity_temporal_binary_float identity_time_uuid_smallint
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --sql-ddl-only)
    set_tests_properties(pg_iceberg_sql_ddl_partition_typed PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    # AdmissionPool closes on every group change or independent workflow.
    # Keep each reviewed ADD, DROP and CREATE group contiguous.
    lemo_add_e2e_workflows(pg_hdfs_iceberg_sql_ddl --cases
      optional_column_schema_change
      add_column_reject_duplicate_lowercase add_column_reject_duplicate_uppercase add_column_reject_duplicate_quoted
      add_column_reject_not_null add_column_reject_default add_column_reject_generated
      add_column_reject_identity add_column_reject_unique add_column_reject_check
      add_column_reject_primary_key add_column_reject_reference add_column_reject_bounded_varchar
      add_column_reject_timestamp_precision add_column_reject_unbounded_numeric add_column_reject_excess_numeric_precision
      add_column_reject_scale_above_precision add_column_reject_negative_scale add_column_reject_if_not_exists_lowercase
      add_column_reject_if_not_exists_uppercase add_column_reject_if_not_exists_quoted add_column_reject_if_not_exists_missing
      add_column_reject_two_additions add_column_reject_add_then_drop add_column_reject_drop_then_add
      add_column_reject_add_then_default add_column_reject_default_then_add add_column_missing_table
      add_column_if_exists_missing_table add_column_reject_transaction
      add_column_reject_reader add_column_suspended_portal_lock
      add_column_owner_search_path add_column_prepared_plan_invalidation
      add_column_abort_before_publication add_column_recover_after_publication
      add_column_recover_after_frontend_restart add_column_replay_receipt_after_restart
      drop_abort_before_publication drop_recover_after_gc
      drop_held_read_and_recreate drop_recover_after_mapping_replacement
      drop_reject_view_dependency drop_reject_event_trigger drop_reject_not_owner drop_reject_transaction
      drop_reject_cascade drop_reject_if_exists drop_reject_managed_then_local drop_reject_local_then_managed
      drop_suspended_portal_lock
      create_managed_table_lifecycle
      create_external_publication_conflict create_crash_before_publication create_published_restart_recovery
      create_retired_receipt_recovery
      create_without_schema_privilege create_status_without_privilege
      create_recover_without_privilege create_initialize_without_privilege create_concurrent_same_name
      create_search_path_isolation create_if_not_exists_rejected create_quoted_if_not_exists_rejected
      create_basic_column_lifecycle create_extended_column_roundtrip
      create_numeric_minimum_precision create_numeric_maximum_scale create_decimal_alias create_dec_alias create_numeric_default_scale
      create_reject_unmapped_schema create_reject_missing_schema create_reject_default
      create_reject_mixed_case_column create_reject_space_in_column create_reject_non_ascii_column
      create_reject_reserved_column create_reject_generated_column create_reject_identity_column
      create_reject_collation create_reject_named_not_null create_reject_column_primary_key
      create_reject_column_unique create_reject_column_check create_reject_table_check
      create_reject_column_reference create_reject_table_primary_key create_reject_table_unique
      create_reject_table_foreign_key create_reject_duplicate_column create_reject_duplicate_case_folded_column
      create_reject_duplicate_quoted_column create_reject_unlogged create_reject_using_heap
      create_reject_inherits create_reject_numeric_unbounded create_reject_numeric_excess_precision
      create_reject_numeric_scale_above_precision create_reject_numeric_negative_scale create_reject_partition_missing_column
      create_reject_partition_transform_without_column create_reject_partition_month create_reject_partition_identity_transform
      create_reject_partition_duplicate_transform create_reject_partition_case_mismatch create_reject_partition_duplicate_column_option
      create_reject_partition_conflicting_spec create_reject_not_null_then_null create_reject_null_then_not_null
      create_reject_transaction
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --hdfs --sql-ddl-only)
    set_tests_properties(pg_hdfs_iceberg_sql_ddl PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_sql_ddl_partition_identity --cases
      identity_date identity_interleaved_append identity_integer identity_text
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --hdfs --sql-ddl-only)
    set_tests_properties(pg_hdfs_iceberg_sql_ddl_partition_identity PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_sql_ddl_partition_typed --cases
      identity_boolean_decimal identity_temporal_binary_float identity_time_uuid_smallint
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --hdfs --sql-ddl-only)
    set_tests_properties(pg_hdfs_iceberg_sql_ddl_partition_typed PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_sql_ddl_real --cases
      optional_column_schema_change
      add_column_reject_duplicate_lowercase add_column_reject_duplicate_uppercase add_column_reject_duplicate_quoted
      add_column_reject_not_null add_column_reject_default add_column_reject_generated
      add_column_reject_identity add_column_reject_unique add_column_reject_check
      add_column_reject_primary_key add_column_reject_reference add_column_reject_bounded_varchar
      add_column_reject_timestamp_precision add_column_reject_unbounded_numeric add_column_reject_excess_numeric_precision
      add_column_reject_scale_above_precision add_column_reject_negative_scale add_column_reject_if_not_exists_lowercase
      add_column_reject_if_not_exists_uppercase add_column_reject_if_not_exists_quoted add_column_reject_if_not_exists_missing
      add_column_reject_two_additions add_column_reject_add_then_drop add_column_reject_drop_then_add
      add_column_reject_add_then_default add_column_reject_default_then_add add_column_missing_table
      add_column_reject_reader add_column_suspended_portal_lock
      add_column_owner_search_path add_column_prepared_plan_invalidation
      add_column_abort_before_publication add_column_recover_after_publication
      add_column_recover_after_frontend_restart add_column_replay_receipt_after_restart
      add_column_if_exists_missing_table add_column_reject_transaction
      drop_suspended_portal_lock drop_abort_before_publication drop_recover_after_gc
      drop_held_read_and_recreate drop_recover_after_mapping_replacement
      drop_reject_view_dependency drop_reject_event_trigger drop_reject_not_owner drop_reject_transaction
      drop_reject_cascade drop_reject_if_exists drop_reject_managed_then_local drop_reject_local_then_managed
      create_managed_table_lifecycle create_without_schema_privilege create_status_without_privilege
      create_recover_without_privilege create_initialize_without_privilege create_concurrent_same_name
      create_external_publication_conflict create_crash_before_publication create_published_restart_recovery
      create_retired_receipt_recovery
      create_search_path_isolation create_if_not_exists_rejected create_quoted_if_not_exists_rejected
      create_basic_column_lifecycle create_extended_column_roundtrip
      create_numeric_minimum_precision create_numeric_maximum_scale create_decimal_alias create_dec_alias create_numeric_default_scale
      create_reject_unmapped_schema create_reject_missing_schema create_reject_default
      create_reject_mixed_case_column create_reject_space_in_column create_reject_non_ascii_column
      create_reject_reserved_column create_reject_generated_column create_reject_identity_column
      create_reject_collation create_reject_named_not_null create_reject_column_primary_key
      create_reject_column_unique create_reject_column_check create_reject_table_check
      create_reject_column_reference create_reject_table_primary_key create_reject_table_unique
      create_reject_table_foreign_key create_reject_duplicate_column create_reject_duplicate_case_folded_column
      create_reject_duplicate_quoted_column create_reject_unlogged create_reject_using_heap
      create_reject_inherits create_reject_numeric_unbounded create_reject_numeric_excess_precision
      create_reject_numeric_scale_above_precision create_reject_numeric_negative_scale create_reject_partition_missing_column
      create_reject_partition_transform_without_column create_reject_partition_month create_reject_partition_identity_transform
      create_reject_partition_duplicate_transform create_reject_partition_case_mismatch create_reject_partition_duplicate_column_option
      create_reject_partition_conflicting_spec create_reject_not_null_then_null create_reject_null_then_not_null
      create_reject_transaction
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --real-hdfs --sql-ddl-only --webhdfs-read)
    set_tests_properties(pg_hdfs_iceberg_sql_ddl_real PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_sql_ddl_partition_identity_real --cases
      identity_date identity_interleaved_append identity_integer identity_text
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --real-hdfs --sql-ddl-only --webhdfs-read)
    set_tests_properties(pg_hdfs_iceberg_sql_ddl_partition_identity_real PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_sql_ddl_partition_typed_real --cases
      identity_boolean_decimal identity_temporal_binary_float identity_time_uuid_smallint
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --real-hdfs --sql-ddl-only --webhdfs-read)
    set_tests_properties(pg_hdfs_iceberg_sql_ddl_partition_typed_real PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_sql_ddl_partition_recovery_real --cases
      real_partition_recovery
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --real-hdfs --sql-ddl-only --webhdfs-read)
    set_tests_properties(pg_hdfs_iceberg_sql_ddl_partition_recovery_real PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg --cases
      read_range_preparation_holds read_range_end_response_loss read_range_preparation_cancel read_range_version_mismatch read_range_close_journal_restart
      insert_explain_admission initial_append_and_snapshot out_of_range_pruning matching_key_read
      read_write_transaction_rejection read_execution_abort read_begin_response_loss read_end_response_loss
      prepared_empty_append begin_write_interruption
      seal_write_interruption commit_write_interruption historical_snapshot_after_self_append
      repeat_portal_execute publication_receipt_without_manifest
      read_close_journal_restart snapshot_expiration_gc table_drop_and_recreate
      schema_mapping
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_iceberg PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_cow_execution --cases
      cow_update_integer_key cow_update_bigint_key_without_value_change cow_update_smallint_key_to_null cow_delete_bigint_key
      cow_delete_smallint_key cow_delete_integer_key cow_delete_no_match_after_removal cow_statement_scope_update
      cow_statement_scope_delete
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_iceberg_cow_execution PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_cow_admission --cases
      cow_unsupported_statement_delete_without_predicate cow_unsupported_statement_delete_returning_key cow_unsupported_statement_delete_returning_star cow_unsupported_statement_delete_returning_no_match
      cow_unsupported_statement_delete_returning_expression cow_unsupported_statement_delete_subquery_key cow_unsupported_statement_delete_is_null cow_unsupported_statement_delete_false
      cow_unsupported_statement_delete_null_boolean cow_unsupported_statement_delete_equals_null cow_unsupported_statement_delete_reverse_equality cow_unsupported_statement_delete_range
      cow_unsupported_statement_delete_conjunction cow_unsupported_statement_delete_disjunction cow_unsupported_statement_delete_in cow_unsupported_statement_delete_between
      cow_unsupported_statement_delete_null_safe_equality cow_unsupported_statement_merge_matched_update cow_unsupported_statement_merge_matched_delete cow_unsupported_statement_merge_unmatched_insert
      cow_unsupported_statement_merge_matched_noop cow_unsupported_statement_merge_unmatched_target_noop cow_unsupported_statement_merge_unmatched_source_noop cow_unsupported_statement_merge_unmatched_source_update
      cow_unsupported_statement_merge_unmatched_source_delete cow_unsupported_statement_merge_unmatched_target_insert cow_unsupported_statement_truncate_plain cow_unsupported_statement_truncate_continue_identity
      cow_unsupported_statement_truncate_restart_identity cow_unsupported_statement_truncate_restrict cow_unsupported_statement_truncate_cascade cow_unsupported_statement_truncate_only
      cow_unsupported_statement_truncate_star cow_unsupported_statement_truncate_managed_first cow_unsupported_statement_truncate_input_first cow_unsupported_statement_update_without_predicate
      cow_unsupported_statement_update_returning_key cow_unsupported_statement_update_returning_star cow_unsupported_statement_update_returning_no_match cow_unsupported_statement_update_returning_expression
      cow_unsupported_statement_update_subquery_key cow_unsupported_statement_update_is_null cow_unsupported_statement_update_false cow_unsupported_statement_update_null_boolean
      cow_unsupported_statement_update_equals_null cow_unsupported_statement_update_reverse_equality cow_unsupported_statement_update_range cow_unsupported_statement_update_conjunction
      cow_unsupported_statement_update_disjunction cow_unsupported_statement_update_in cow_unsupported_statement_update_between cow_unsupported_statement_update_null_safe_equality
      cow_unsupported_statement_update_key cow_unsupported_statement_update_value_expression cow_unsupported_statement_update_multiple_columns cow_unsupported_statement_update_from
      cow_unsupported_statement_delete_using cow_unsupported_statement_update_with_cte cow_unsupported_statement_delete_with_cte
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_iceberg_cow_admission PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_cow_binding --cases
      cow_binding_error_update_missing_target cow_binding_error_update_missing_key cow_binding_error_delete_missing_key cow_binding_error_update_quoted_target
      cow_binding_error_update_quoted_key cow_binding_error_delete_quoted_key cow_binding_error_update_hidden_table_name cow_binding_error_delete_hidden_table_name
      cow_binding_error_update_alias_case_mismatch cow_binding_error_delete_alias_case_mismatch cow_identifier_no_match_update_casefold cow_identifier_no_match_update_quoted
      cow_identifier_no_match_delete_casefold cow_identifier_no_match_delete_quoted cow_identifier_no_match_update_alias_casefold cow_identifier_no_match_delete_alias_casefold
      cow_identifier_no_match_update_quoted_alias cow_identifier_no_match_delete_quoted_alias cow_typed_no_match_update_smallint cow_typed_no_match_update_integer
      cow_typed_no_match_update_bigint cow_typed_no_match_delete_smallint cow_typed_no_match_delete_integer cow_typed_no_match_delete_bigint
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_iceberg_cow_binding PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_cow_session --cases
      cow_explicit_transaction_default_update cow_explicit_transaction_default_delete cow_explicit_transaction_read_only_update cow_explicit_transaction_read_only_delete
      cow_permissions
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}")
    set_tests_properties(pg_iceberg_cow_session PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_master_scan --fallback-workflow benchmark_replay --cases
      legacy_master_read_fallback pinned_snapshot_and_expiration
      static_pruning_equality_hit static_pruning_equality_miss static_pruning_reversed_range
      static_pruning_between static_pruning_in_duplicates_and_null static_pruning_is_null static_pruning_is_not_null
      static_pruning_contradictory_equalities static_pruning_above_bigint_max static_pruning_below_bigint_min static_pruning_key_or_null
      static_pruning_disjunction_with_residual static_pruning_key_or_payload static_pruning_payload_only static_pruning_inner_join_predicate
      static_pruning_cross_join_shared_source static_pruning_left_join_predicate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_iceberg_master_scan PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_master_scan_typed_partitions --cases
      typed_pruning_events__epoch_eve typed_pruning_events__epoch_or_later typed_pruning_events__in_dates typed_pruning_events__is_null
      typed_pruning_events__or_payload typed_pruning_integers__maximum typed_pruning_integers__negative typed_pruning_integers__in_maximum_or_null
      typed_pruning_integers__is_null typed_pruning_integers__out_of_range_bigint typed_pruning_strings__first typed_pruning_strings__second
      typed_pruning_strings__empty typed_pruning_strings__in_empty_second_null typed_pruning_strings__is_null typed_pruning_strings__contradictory_keys
      typed_pruning_strings__key_or_null typed_pruning_strings__key_or_payload typed_pruning_strings__less_than_second typed_pruning_booleans__true
      typed_pruning_booleans__false typed_pruning_booleans__is_null typed_pruning_decimals38__first typed_pruning_decimals38__second
      typed_pruning_decimals38__negative typed_pruning_decimals38__is_null typed_pruning_decimals38__in_second_or_null typed_pruning_timestamps__less_than_second
      typed_pruning_timestamps__second typed_pruning_timestamps__is_null typed_pruning_instants__in_second_or_null typed_pruning_instants__first
      typed_pruning_blobs__second typed_pruning_blobs__empty_or_null typed_pruning_blobs__is_null typed_pruning_reals__signed_zero
      typed_pruning_reals__nan typed_pruning_reals__nan_or_infinity typed_pruning_reals__is_null typed_pruning_doubles__signed_zero
      typed_pruning_doubles__nan typed_pruning_doubles__nan_or_infinity typed_pruning_doubles__is_null typed_pruning_times__first_microsecond
      typed_pruning_times__before_first_microsecond typed_pruning_times__in_last_or_null typed_pruning_times__is_null typed_pruning_times__is_not_null
      typed_pruning_uuids__first typed_pruning_uuids__second typed_pruning_uuids__uppercase_third_or_null typed_pruning_uuids__fourth
      typed_pruning_uuids__is_null typed_pruning_shortints__maximum typed_pruning_shortints__negative typed_pruning_shortints__is_null
      typed_pruning_day_timestamps__before_epoch typed_pruning_day_timestamps__epoch_eve_last_microsecond typed_pruning_day_timestamps__epoch_or_later typed_pruning_day_timestamps__is_null
      typed_pruning_day_instants__epoch_or_later typed_pruning_day_instants__epoch_eve_last_microsecond multi_partition_invalid_spec_empty multi_partition_invalid_spec_duplicate_field
      multi_partition_invalid_spec_missing_field multi_partition_invalid_spec_trailing_comma multi_partition_invalid_spec_unsupported_month multi_partition_invalid_spec_unclosed_transform
      multi_partition_invalid_spec_missing_argument multi_partition_invalid_spec_extra_argument multi_partition_invalid_spec_missing_separator multi_partition_invalid_spec_quoted_case_mismatch
      multi_partition_invalid_day_date_single multi_partition_invalid_day_date_multi multi_partition_invalid_day_bigint_single multi_partition_invalid_day_bigint_multi
      multi_partition_invalid_day_text_single multi_partition_invalid_day_text_multi multi_partition_layout_day_region
      multi_partition_pruning_day_range multi_partition_pruning_region multi_partition_pruning_day_and_region multi_partition_pruning_null_pair
      multi_partition_pruning_disjunction
      multi_partition_layout_three_text multi_partition_pruning_suffix
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_iceberg_master_scan_typed_partitions PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_master_scan_join_pruning --cases
      independent_dynamic_pruning join_pruning_explicit_range join_pruning_implicit_range join_pruning_null_right_key
      join_pruning_explicit_partition_filter join_pruning_on_clause_equality join_pruning_transitive_inner_chain join_pruning_transitive_cross_chain
      join_pruning_disjunctive_on join_pruning_disjunctive_where join_pruning_cast_join_key join_pruning_null_safe_null
      join_pruning_left_join_on join_pruning_left_join_where
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_iceberg_master_scan_join_pruning PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_dpp_cost --cases
      independent_pruning_cost
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_iceberg_dpp_cost PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_partition_key_operations --cases
      bigints_join bigints_group bigints_expression bigints_join_plan
      integers_join integers_group integers_expression integers_join_plan
      shortints_join shortints_group shortints_expression shortints_join_plan
      times_join times_group times_expression times_join_plan
      uuids_join uuids_group uuids_expression uuids_join_plan
      uuids_group_keys_and_plan uuids_join_keys
      events_join events_group events_expression events_join_plan
      booleans_join booleans_group booleans_expression booleans_join_plan
      decimals9_join decimals9_group decimals9_expression decimals9_join_plan
      decimals18_join decimals18_group decimals18_expression decimals18_join_plan
      decimals38_join decimals38_group decimals38_expression decimals38_join_plan
      timestamps_join timestamps_group timestamps_expression timestamps_join_plan
      instants_join instants_group instants_expression instants_join_plan
      blobs_join blobs_group blobs_expression blobs_join_plan
      reals_join reals_group reals_expression reals_join_plan
      doubles_join doubles_group doubles_expression doubles_join_plan
      instants_group_keys_and_plan
      strings_join strings_group strings_expression strings_join_plan
      day_timestamps_join day_timestamps_group day_timestamps_expression day_timestamps_join_plan
      day_instants_join day_instants_group day_instants_expression day_instants_join_plan
      day_instants_group_keys_and_plan
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --partition-key-operations --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_iceberg_partition_key_operations PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    add_test(NAME pg_iceberg_uuid_partition_hash_join COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_iceberg_uuid_partition_hash_join --scenario uuid_partition_hash_join -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --uuid-partition-hash-join-only --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_iceberg_uuid_partition_hash_join PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    add_test(NAME pg_iceberg_timestamptz_partition_hash_join COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_iceberg_timestamptz_partition_hash_join --scenario timestamptz_partition_hash_join -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --timestamptz-partition-hash-join-only --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_iceberg_timestamptz_partition_hash_join PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_master_scan_real --fallback-workflow benchmark_replay --cases
      legacy_master_read_fallback pinned_snapshot_and_expiration
      static_pruning_equality_hit static_pruning_equality_miss static_pruning_reversed_range
      static_pruning_between static_pruning_in_duplicates_and_null static_pruning_is_null static_pruning_is_not_null
      static_pruning_contradictory_equalities static_pruning_above_bigint_max static_pruning_below_bigint_min static_pruning_key_or_null
      static_pruning_disjunction_with_residual static_pruning_key_or_payload static_pruning_payload_only static_pruning_inner_join_predicate
      static_pruning_cross_join_shared_source static_pruning_left_join_predicate
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --real-hdfs --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_hdfs_iceberg_master_scan_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_master_scan_typed_partitions_real --cases
      typed_pruning_events__epoch_eve typed_pruning_events__epoch_or_later typed_pruning_events__in_dates typed_pruning_events__is_null
      typed_pruning_events__or_payload typed_pruning_integers__maximum typed_pruning_integers__negative typed_pruning_integers__in_maximum_or_null
      typed_pruning_integers__is_null typed_pruning_integers__out_of_range_bigint typed_pruning_strings__first typed_pruning_strings__second
      typed_pruning_strings__empty typed_pruning_strings__in_empty_second_null typed_pruning_strings__is_null typed_pruning_strings__contradictory_keys
      typed_pruning_strings__key_or_null typed_pruning_strings__key_or_payload typed_pruning_strings__less_than_second typed_pruning_booleans__true
      typed_pruning_booleans__false typed_pruning_booleans__is_null typed_pruning_decimals38__first typed_pruning_decimals38__second
      typed_pruning_decimals38__negative typed_pruning_decimals38__is_null typed_pruning_decimals38__in_second_or_null typed_pruning_timestamps__less_than_second
      typed_pruning_timestamps__second typed_pruning_timestamps__is_null typed_pruning_instants__in_second_or_null typed_pruning_instants__first
      typed_pruning_blobs__second typed_pruning_blobs__empty_or_null typed_pruning_blobs__is_null typed_pruning_reals__signed_zero
      typed_pruning_reals__nan typed_pruning_reals__nan_or_infinity typed_pruning_reals__is_null typed_pruning_doubles__signed_zero
      typed_pruning_doubles__nan typed_pruning_doubles__nan_or_infinity typed_pruning_doubles__is_null typed_pruning_times__first_microsecond
      typed_pruning_times__before_first_microsecond typed_pruning_times__in_last_or_null typed_pruning_times__is_null typed_pruning_times__is_not_null
      typed_pruning_uuids__first typed_pruning_uuids__second typed_pruning_uuids__uppercase_third_or_null typed_pruning_uuids__fourth
      typed_pruning_uuids__is_null typed_pruning_shortints__maximum typed_pruning_shortints__negative typed_pruning_shortints__is_null
      typed_pruning_day_timestamps__before_epoch typed_pruning_day_timestamps__epoch_eve_last_microsecond typed_pruning_day_timestamps__epoch_or_later typed_pruning_day_timestamps__is_null
      typed_pruning_day_instants__epoch_or_later typed_pruning_day_instants__epoch_eve_last_microsecond multi_partition_invalid_spec_empty multi_partition_invalid_spec_duplicate_field
      multi_partition_invalid_spec_missing_field multi_partition_invalid_spec_trailing_comma multi_partition_invalid_spec_unsupported_month multi_partition_invalid_spec_unclosed_transform
      multi_partition_invalid_spec_missing_argument multi_partition_invalid_spec_extra_argument multi_partition_invalid_spec_missing_separator multi_partition_invalid_spec_quoted_case_mismatch
      multi_partition_invalid_day_date_single multi_partition_invalid_day_date_multi multi_partition_invalid_day_bigint_single multi_partition_invalid_day_bigint_multi
      multi_partition_invalid_day_text_single multi_partition_invalid_day_text_multi multi_partition_layout_day_region multi_partition_layout_three_text
      multi_partition_pruning_day_range multi_partition_pruning_region multi_partition_pruning_day_and_region multi_partition_pruning_null_pair
      multi_partition_pruning_disjunction multi_partition_pruning_suffix
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --real-hdfs --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_hdfs_iceberg_master_scan_typed_partitions_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_master_scan_join_pruning_real --cases
      join_pruning_explicit_range join_pruning_implicit_range join_pruning_null_right_key join_pruning_explicit_partition_filter
      join_pruning_on_clause_equality join_pruning_transitive_inner_chain join_pruning_transitive_cross_chain join_pruning_disjunctive_on
      join_pruning_disjunctive_where join_pruning_cast_join_key join_pruning_null_safe_null join_pruning_left_join_on
      join_pruning_left_join_where
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --real-hdfs --master-scan "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(pg_hdfs_iceberg_master_scan_join_pruning_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg --cases
      insert_explain_admission initial_append_and_snapshot out_of_range_pruning matching_key_read
      read_write_transaction_rejection read_execution_abort read_begin_response_loss read_end_response_loss
      prepared_empty_append begin_write_interruption
      seal_write_interruption commit_write_interruption historical_snapshot_after_self_append
      repeat_portal_execute publication_receipt_without_manifest hdfs_direct_io hdfs_result_disk_replacement hdfs_upload_cancel
      hdfs_metadata_footer_reads hdfs_unknown_data_close hdfs_metadata_output_close hdfs_metadata_publish_close
      hdfs_metadata_publish_exists hdfs_metadata_publish_lost hdfs_immutable_metadata_validation
      read_close_journal_restart snapshot_expiration_gc
      table_drop_and_recreate schema_mapping hdfs_unconfirmed_worker_exit
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --hdfs)
    set_tests_properties(pg_hdfs_iceberg PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_real --cases
      insert_explain_admission initial_append_and_snapshot out_of_range_pruning matching_key_read
      prepared_filtered_append prepared_empty_append publication_receipt_replay begin_write_interruption
      seal_write_interruption commit_write_interruption historical_snapshot_after_self_append read_write_transaction_rejection
      repeat_portal_execute parallel_publication_restart hdfs_direct_io hdfs_upload_cancel
      hdfs_metadata_footer_reads hdfs_unknown_data_close hdfs_metadata_output_close hdfs_metadata_publish_lost
      read_range_preparation_holds read_range_end_response_loss read_range_preparation_cancel read_range_version_mismatch read_range_close_journal_restart
      read_execution_abort read_begin_response_loss read_end_response_loss read_close_journal_restart
      snapshot_expiration_gc table_drop_and_recreate read_restart_gc schema_mapping
      manifest_rewrite_concurrent_publication manifest_rewrite_planning_comparison manifest_rewrite_crash_before_publication manifest_rewrite_crash_after_publication
      losing_attempt_cleanup_after_restart
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --real-hdfs --webhdfs-read)
    set_tests_properties(pg_hdfs_iceberg_real PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_partition_overwrite_real --cases
      overwrite_same_partition_conflict overwrite_disjoint_append overwrite_reply_loss_and_empty_scope overwrite_admission_and_permissions
      overwrite_disconnected_receipt overwrite_duplicate_operation_restart cow_delete_publication_and_restart cow_update_publication_and_restart
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --pg-partition-overwrite)
    set_tests_properties(pg_hdfs_iceberg_partition_overwrite_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_rewrite_partition_types --cases
      bigints integers dates strings empty_strings
      booleans decimals timestamps instants times
      uuids blobs empty_blobs floats doubles
      day_timestamps day_instants rewrite_multi rewrite_unpartitioned
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --local-partition-rewrite-types)
    set_tests_properties(pg_iceberg_rewrite_partition_types PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_auto_rewrite --cases
      auto_unpartitioned auto_identity auto_day auto_multi
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --local-auto-rewrite)
    set_tests_properties(pg_iceberg_auto_rewrite PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_auto_rewrite_embedded --cases
      auto_unpartitioned auto_identity auto_day auto_multi
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --local-auto-rewrite --embedded-auto-rewrite)
    set_tests_properties(pg_iceberg_auto_rewrite_embedded PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_iceberg_auto_rewrite_mode_recovery COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_iceberg_auto_rewrite_mode_recovery --scenario automatic_rewrite_mode_recovery -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --local-auto-rewrite-recovery)
    set_tests_properties(pg_iceberg_auto_rewrite_mode_recovery PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_hdfs_iceberg_auto_rewrite_mode_recovery COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_auto_rewrite_mode_recovery --scenario automatic_rewrite_fresh_master -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --local-auto-rewrite-recovery --hdfs)
    set_tests_properties(pg_hdfs_iceberg_auto_rewrite_mode_recovery PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_hdfs_iceberg_auto_rewrite_unsealed COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_auto_rewrite_unsealed --scenario unsealed_rewrite_fresh_master -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --auto-rewrite-unsealed --hdfs)
    set_tests_properties(pg_hdfs_iceberg_auto_rewrite_unsealed PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_hdfs_iceberg_auto_rewrite_worker_proof COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_auto_rewrite_worker_proof --scenario unsealed_rewrite_fresh_worker -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --auto-rewrite-worker-proof --hdfs)
    set_tests_properties(pg_hdfs_iceberg_auto_rewrite_worker_proof PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_partition_overwrite_types --cases
      bigints integers dates strings empty_strings
      booleans decimals timestamps instants times
      uuids blobs empty_blobs floats doubles
      shortints
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --local-partition-overwrite-types)
    set_tests_properties(pg_iceberg_partition_overwrite_types PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_iceberg_day_partition_overwrite --cases
      overwrite_days overwrite_utc_days
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --local-day-partition-overwrite)
    set_tests_properties(pg_iceberg_day_partition_overwrite PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_partition_overwrite_types_real --cases
      bigints integers dates strings empty_strings
      booleans decimals timestamps instants times
      uuids blobs empty_blobs floats doubles
      shortints
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --pg-partition-overwrite-types)
    set_tests_properties(pg_hdfs_iceberg_partition_overwrite_types_real PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_rewrite_files_real --cases
      rewrite_concurrent_append_preserves_snapshot rewrite_replaced_input_conflict rewrite_receipt_restart
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --rewrite-files)
    set_tests_properties(pg_hdfs_iceberg_rewrite_files_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    lemo_add_e2e_workflows(pg_hdfs_iceberg_rewrite_partition_files_real --cases
      rewrite_concurrent_append_preserves_snapshot rewrite_replaced_input_conflict rewrite_receipt_restart rewrite_cross_partition_explicit
      rewrite_cross_partition_implicit rewrite_preview_stability
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --rewrite-partition-files)
    set_tests_properties(pg_hdfs_iceberg_rewrite_partition_files_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_hdfs_iceberg_auto_rewrite_real COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_auto_rewrite_real --scenario automatic_rewrite_publication -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --auto-rewrite-case)
    set_tests_properties(pg_hdfs_iceberg_auto_rewrite_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_hdfs_iceberg_auto_rewrite_unsealed_real COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_auto_rewrite_unsealed_real --scenario automatic_rewrite_unsealed_recovery -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --auto-rewrite-unsealed)
    set_tests_properties(pg_hdfs_iceberg_auto_rewrite_unsealed_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_hdfs_iceberg_auto_rewrite_before_handoff_real COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_auto_rewrite_before_handoff_real --scenario automatic_rewrite_read_handoff_recovery -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --auto-rewrite-before-handoff)
    set_tests_properties(pg_hdfs_iceberg_auto_rewrite_before_handoff_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_hdfs_iceberg_auto_rewrite_before_begin_real COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_auto_rewrite_before_begin_real --scenario automatic_rewrite_write_begin_recovery -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --auto-rewrite-before-begin)
    set_tests_properties(pg_hdfs_iceberg_auto_rewrite_before_begin_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    add_test(NAME pg_hdfs_iceberg_auto_rewrite_worker_proof_real COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_auto_rewrite_worker_proof_real --scenario automatic_rewrite_worker_restart -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --auto-rewrite-worker-proof)
    set_tests_properties(pg_hdfs_iceberg_auto_rewrite_worker_proof_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    if(LEMO_HDFS_WRITER_ROOT)
      add_test(NAME pg_hdfs_iceberg_native_crash_real COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_native_crash_real --scenario partitioned_upload_crash_recovery -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --native-upload-crash)
      set_tests_properties(pg_hdfs_iceberg_native_crash_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
      add_test(NAME pg_hdfs_iceberg_native_unpartitioned_crash_real COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" pg_hdfs_iceberg_native_unpartitioned_crash_real --scenario unpartitioned_upload_crash_recovery -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_pg_iceberg.py" $<TARGET_FILE:lemo> "${LEMO_PG_FRONTEND_DEPS}" $<TARGET_FILE:lemo_pg> "${LEMO_METADATA_BINARY}" --native-unpartitioned-upload-crash)
      set_tests_properties(pg_hdfs_iceberg_native_unpartitioned_crash_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    endif()
    add_test(NAME iceberg_partition_overwrite_hdfs_real COMMAND lemo_it_scenario_test iceberg_partition_overwrite_hdfs_real -1 -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_iceberg_partition_overwrite_hdfs.py" "${LEMO_METADATA_BINARY}")
    lemo_label_googletest(iceberg_partition_overwrite_hdfs_real)
    set_tests_properties(iceberg_partition_overwrite_hdfs_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    if(LEMO_HDFS_WRITER_ROOT)
      add_executable(hdfs_upload_inode_fixture modules/storage/files/tests/hdfs_upload_inode_fixture.cpp)
      target_link_libraries(hdfs_upload_inode_fixture PRIVATE lemo_storage)
      add_test(NAME iceberg_upload_inode_hdfs_real COMMAND lemo_it_scenario_test iceberg_upload_inode_hdfs_real -1 -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_iceberg_upload_inode_hdfs.py" "${LEMO_METADATA_BINARY}" $<TARGET_FILE:hdfs_upload_inode_fixture>)
      lemo_label_googletest(iceberg_upload_inode_hdfs_real)
      set_tests_properties(iceberg_upload_inode_hdfs_real PROPERTIES TIMEOUT 300 RUN_SERIAL TRUE)
    endif()
    lemo_add_e2e_workflows(console_resident --cases
      deployed_console_detects_frontend_readiness
      observe_compaction_state observe_cluster_configuration observe_external_services
      catalog_without_manifests preview_without_manifests compile_only_preview query_execution_details
      query_csv_download failed_binding_has_no_read_transaction reject_multiple_statements observe_external_pg_execution
      crash_restart_removes_stale_results result_expiration shutdown_preserves_cluster
      -- "${LEMO_S3_TEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/test_console_resident.py" --binary $<TARGET_FILE:lemo> --metadata "${LEMO_METADATA_BINARY}" --pg-deps "${LEMO_PG_FRONTEND_DEPS}" --pg-module $<TARGET_FILE:lemo_pg>)
  endif()
  set(LEMO_HUDI_TEST_ORACLE "${CMAKE_SOURCE_DIR}/.deps/hudi/oracle" CACHE FILEPATH "Independent test Spark oracle launcher; rebuild when oracle sources change")
endmacro()

macro(lemo_register_storage_tests_part_089)
# Included in the root source scope; original ordering/conditions are preserved.

  if(LEMO_S3_TEST_PYTHON)
  endif()
endmacro()

macro(lemo_register_file_io_api_tests)
  add_executable(storage_publication_failure_contract_test modules/storage/files/tests/publication_failure_contract_test.cpp)
  target_link_libraries(storage_publication_failure_contract_test PRIVATE lemo_storage_base)
  add_test(NAME storage_publication_failure_contract COMMAND storage_publication_failure_contract_test)
  lemo_use_googletest(storage_publication_failure_contract_test storage_publication_failure_contract)
  set_tests_properties(storage_publication_failure_contract PROPERTIES TIMEOUT 30)
  add_executable(storage_local_contract_test modules/storage/files/tests/storage_local_contract_test.cpp)
  target_link_libraries(storage_local_contract_test PRIVATE lemo_storage_base)
  add_test(NAME storage_local_contract COMMAND storage_local_contract_test)
  lemo_use_googletest(storage_local_contract_test storage_local_contract)
  set_tests_properties(storage_local_contract PROPERTIES TIMEOUT 60)

  add_executable(storage_s3_contract_test modules/storage/files/tests/s3_contract_test.cpp)
  target_link_libraries(storage_s3_contract_test PRIVATE lemo_storage_base CURL::libcurl)
  add_test(NAME storage_s3_contract COMMAND storage_s3_contract_test)
  lemo_use_googletest(storage_s3_contract_test storage_s3_contract)
  set_tests_properties(storage_s3_contract PROPERTIES TIMEOUT 60)

  add_executable(storage_hdfs_contract_test modules/storage/files/tests/hdfs_contract_test.cpp)
  target_link_libraries(storage_hdfs_contract_test PRIVATE lemo_storage CURL::libcurl)
  add_test(NAME storage_hdfs_contract COMMAND storage_hdfs_contract_test)
  lemo_use_googletest(storage_hdfs_contract_test storage_hdfs_contract)
  set_tests_properties(storage_hdfs_contract PROPERTIES TIMEOUT 60)

  add_executable(storage_parquet_contract_test modules/storage/formats/tests/parquet_contract_test.cpp)
  target_link_libraries(storage_parquet_contract_test PRIVATE lemo_storage)
  add_test(NAME storage_parquet_contract COMMAND storage_parquet_contract_test)
  lemo_use_googletest(storage_parquet_contract_test storage_parquet_contract)
  set_tests_properties(storage_parquet_contract PROPERTIES TIMEOUT 60)

  add_executable(storage_s3_engine_contract_test modules/storage/files/tests/s3_engine_contract_test.cpp)
  target_link_libraries(storage_s3_engine_contract_test PRIVATE lemo_storage)
  add_test(NAME storage_s3_engine_contract COMMAND storage_s3_engine_contract_test)
  lemo_use_googletest(storage_s3_engine_contract_test storage_s3_engine_contract)
  set_tests_properties(storage_s3_engine_contract PROPERTIES TIMEOUT 60)

  add_executable(storage_s3_metadata_contract_test modules/storage/files/tests/s3_metadata_contract_test.cpp)
  target_link_libraries(storage_s3_metadata_contract_test PRIVATE lemo_storage)
  add_test(NAME storage_s3_metadata_contract COMMAND storage_s3_metadata_contract_test)
  lemo_use_googletest(storage_s3_metadata_contract_test storage_s3_metadata_contract)
  set_tests_properties(storage_s3_metadata_contract PROPERTIES TIMEOUT 60)

  add_executable(storage_hdfs_writer_contract_test modules/storage/files/tests/hdfs_writer_contract_test.cpp)
  target_link_libraries(storage_hdfs_writer_contract_test PRIVATE lemo_storage_base)
  add_test(NAME storage_hdfs_writer_contract COMMAND storage_hdfs_writer_contract_test)
  lemo_use_googletest(storage_hdfs_writer_contract_test storage_hdfs_writer_contract)
  set_tests_properties(storage_hdfs_writer_contract PROPERTIES TIMEOUT 60)

  add_executable(storage_engine_contract_test modules/storage/files/tests/storage_engine_contract_test.cpp)
  target_link_libraries(storage_engine_contract_test PRIVATE lemo_storage)
  add_test(NAME storage_engine_contract COMMAND storage_engine_contract_test)
  lemo_use_googletest(storage_engine_contract_test storage_engine_contract)
  set_tests_properties(storage_engine_contract PROPERTIES TIMEOUT 60)

  add_executable(storage_native_hdfs_contract_test modules/storage/files/tests/native_hdfs_contract_test.cpp)
  target_link_libraries(storage_native_hdfs_contract_test PRIVATE lemo_storage_base)
  target_include_directories(storage_native_hdfs_contract_test BEFORE PRIVATE modules/storage/files/tests/mock_hdfspp)
  add_test(NAME storage_native_hdfs_contract COMMAND storage_native_hdfs_contract_test)
  lemo_use_googletest(storage_native_hdfs_contract_test storage_native_hdfs_contract)
  set_tests_properties(storage_native_hdfs_contract PROPERTIES TIMEOUT 60)

  add_executable(file_io_capability_test modules/storage/files/tests/file_io_capability_test.cpp)
  target_link_libraries(file_io_capability_test PRIVATE lemo_file_io_binding lemo_executor)
  add_test(NAME file_io_capability_metadata_only COMMAND file_io_capability_test --gtest_filter=FileIoCapabilityTest.metadata_only)
  lemo_use_googletest(file_io_capability_test file_io_capability_metadata_only)
  set_tests_properties(file_io_capability_metadata_only PROPERTIES TIMEOUT 30)
  add_test(NAME file_io_capability_native COMMAND file_io_capability_test --gtest_filter=FileIoCapabilityTest.native)
  lemo_use_googletest(file_io_capability_test file_io_capability_native)
  set_tests_properties(file_io_capability_native PROPERTIES TIMEOUT 30)
  add_test(NAME file_io_capability_failure COMMAND file_io_capability_test --gtest_filter=FileIoCapabilityTest.failure)
  lemo_use_googletest(file_io_capability_test file_io_capability_failure)
  set_tests_properties(file_io_capability_failure PROPERTIES TIMEOUT 30)
  add_executable(hdfs_file_io_test modules/storage/files/tests/hdfs_file_io_test.cpp)
  target_link_libraries(hdfs_file_io_test PRIVATE lemo_storage)
  add_test(NAME hdfs_file_io_identity COMMAND hdfs_file_io_test --gtest_filter=HdfsFileIoTest.identity)
  lemo_use_googletest(hdfs_file_io_test hdfs_file_io_identity)
  set_tests_properties(hdfs_file_io_identity PROPERTIES TIMEOUT 30)
  set_property(TEST hdfs_file_io_identity APPEND PROPERTY ENVIRONMENT "LEMO_STORAGE_HDFS_READ_BACKEND=webhdfs")
  add_test(NAME hdfs_file_io_namespace COMMAND hdfs_file_io_test --gtest_filter=HdfsFileIoTest.namespace)
  lemo_use_googletest(hdfs_file_io_test hdfs_file_io_namespace)
  set_tests_properties(hdfs_file_io_namespace PROPERTIES TIMEOUT 30)
  set_property(TEST hdfs_file_io_namespace APPEND PROPERTY ENVIRONMENT "LEMO_STORAGE_HDFS_READ_BACKEND=webhdfs")
  add_test(NAME hdfs_file_io_stopped_location COMMAND hdfs_file_io_test --gtest_filter=HdfsFileIoTest.stopped_location)
  lemo_use_googletest(hdfs_file_io_test hdfs_file_io_stopped_location)
  set_tests_properties(hdfs_file_io_stopped_location PROPERTIES TIMEOUT 30)
  set_property(TEST hdfs_file_io_stopped_location APPEND PROPERTY ENVIRONMENT "LEMO_STORAGE_HDFS_READ_BACKEND=webhdfs")
  add_executable(s3_file_io_test modules/storage/files/tests/s3_file_io_test.cpp)
  target_link_libraries(s3_file_io_test PRIVATE lemo_storage)
  add_test(NAME s3_file_io_identity COMMAND s3_file_io_test --gtest_filter=S3FileIoTest.identity)
  lemo_use_googletest(s3_file_io_test s3_file_io_identity)
  set_tests_properties(s3_file_io_identity PROPERTIES TIMEOUT 30)
  add_test(NAME s3_file_io_missing_object COMMAND s3_file_io_test --gtest_filter=S3FileIoTest.missing_object)
  lemo_use_googletest(s3_file_io_test s3_file_io_missing_object)
  set_tests_properties(s3_file_io_missing_object PROPERTIES TIMEOUT 30)
  add_test(NAME s3_file_io_unsafe_selector COMMAND s3_file_io_test --gtest_filter=S3FileIoTest.unsafe_selector)
  lemo_use_googletest(s3_file_io_test s3_file_io_unsafe_selector)
  set_tests_properties(s3_file_io_unsafe_selector PROPERTIES TIMEOUT 30)
  add_test(NAME s3_file_io_invalid_bucket COMMAND s3_file_io_test --gtest_filter=S3FileIoTest.invalid_bucket)
  lemo_use_googletest(s3_file_io_test s3_file_io_invalid_bucket)
  set_tests_properties(s3_file_io_invalid_bucket PROPERTIES TIMEOUT 30)
  add_executable(local_file_io_test modules/storage/files/tests/local_file_io_test.cpp)
  target_link_libraries(local_file_io_test PRIVATE lemo_storage_base)
  add_test(NAME local_file_io_empty COMMAND local_file_io_test --gtest_filter=LocalFileIoTest.empty)
  lemo_use_googletest(local_file_io_test local_file_io_empty)
  set_tests_properties(local_file_io_empty PROPERTIES TIMEOUT 10)
  add_test(NAME local_file_io_embedded_nul COMMAND local_file_io_test --gtest_filter=LocalFileIoTest.embedded_nul)
  lemo_use_googletest(local_file_io_test local_file_io_embedded_nul)
  set_tests_properties(local_file_io_embedded_nul PROPERTIES TIMEOUT 10)
  add_test(NAME local_file_io_remote COMMAND local_file_io_test --gtest_filter=LocalFileIoTest.remote)
  lemo_use_googletest(local_file_io_test local_file_io_remote)
  set_tests_properties(local_file_io_remote PROPERTIES TIMEOUT 10)
  add_test(NAME local_file_io_non_normalized COMMAND local_file_io_test --gtest_filter=LocalFileIoTest.non_normalized)
  lemo_use_googletest(local_file_io_test local_file_io_non_normalized)
  set_tests_properties(local_file_io_non_normalized PROPERTIES TIMEOUT 10)
  add_test(NAME local_file_io_identity COMMAND local_file_io_test --gtest_filter=LocalFileIoTest.identity)
  lemo_use_googletest(local_file_io_test local_file_io_identity)
  set_tests_properties(local_file_io_identity PROPERTIES TIMEOUT 10)
  add_executable(file_io_contract_fixture modules/storage/files/tests/file_io_contract_fixture.cpp)
  target_link_libraries(file_io_contract_fixture PRIVATE lemo_storage_base)
  lemo_forbid_dependencies(file_io_contract_fixture lemo_file_io_binding lemo_storage lemo_executor
    lemo_duckdb_types lemo_master lemo_worker lemo_catalog lemo_table lemo_transaction)
  add_test(NAME file_io_contracts COMMAND file_io_contract_fixture)
  lemo_use_googletest(file_io_contract_fixture file_io_contracts)
  add_executable(file_io_binding_api_fixture modules/storage/files/tests/file_io_binding_api_fixture.cpp)
  target_link_libraries(file_io_binding_api_fixture PRIVATE lemo_file_io_binding)
  lemo_forbid_dependencies(file_io_binding_api_fixture lemo_storage lemo_executor lemo_duckdb_types
    lemo_master lemo_worker lemo_catalog lemo_table lemo_transaction)
  add_test(NAME file_io_binding_api COMMAND "${LEMO_PYTEST_PYTHON}"
    "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" file_io_binding_api -- $<TARGET_FILE:file_io_binding_api_fixture>)
  set_tests_properties(file_io_contracts file_io_binding_api PROPERTIES TIMEOUT 30)
endmacro()
