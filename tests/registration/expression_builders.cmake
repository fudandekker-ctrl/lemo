# Descriptor inference is fixture-only; production uses the native Binder.
if(BUILD_TESTING)
  lemo_module(lemo_test_expression_builders tests/expression_builders.cpp)
  target_link_libraries(lemo_test_expression_builders PRIVATE lemo_duckdb_types)
  foreach(fixture_user IN ITEMS
    protocol_wire_fixture worker_node_test worker_execution_test shuffle_materialization_test
    master_control_test scheduler_scale_test cluster_service_fixture cluster_registry_test
    hdfs_test hdfs_result_test aggregate_contract_fixture scan_test s3_write_test
    native_job_test stage_statistics_test dataset_test pg_gateway_test native_query_test
    consumption_test plan_service_test typed_execution_test
    native_analysis_test native_physical_pipeline_test topn_offset_cost_test task_test scheduler_test
    network_test task_result_metadata_test task_definition_test
  )
    if(TARGET ${fixture_user})
      target_link_libraries(${fixture_user} PRIVATE lemo_test_expression_builders)
    endif()
  endforeach()
endif()
