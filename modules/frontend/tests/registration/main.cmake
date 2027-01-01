# Module-owned registration; macros preserve the original caller scope.

macro(lemo_register_frontend_tests_part_095)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(duckdb_frontend_adapter_test modules/frontend/duckdb/tests/adapter_test.cpp)
  target_link_libraries(duckdb_frontend_adapter_test PRIVATE lemo_frontend_duckdb lemo_query_plan)
  add_test(NAME duckdb_frontend_adapter COMMAND duckdb_frontend_adapter_test)
  lemo_use_googletest(duckdb_frontend_adapter_test duckdb_frontend_adapter)
  set_tests_properties(duckdb_frontend_adapter PROPERTIES TIMEOUT 30)

  add_executable(duckdb_frontend_transport_test modules/frontend/duckdb/tests/transport_test.cpp)
  target_link_libraries(duckdb_frontend_transport_test PRIVATE lemo_frontend_duckdb lemo_duckdb_frontend_wire lemo_query_result_wire)
  add_test(NAME duckdb_frontend_transport COMMAND duckdb_frontend_transport_test)
  lemo_use_googletest(duckdb_frontend_transport_test duckdb_frontend_transport)
  set_tests_properties(duckdb_frontend_transport PROPERTIES TIMEOUT 60)

  if(LEMO_S3_TEST_PYTHON AND EXISTS "${LEMO_METADATA_BINARY}")
    add_test(NAME duckdb_frontend_sql COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" duckdb_frontend_sql
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_duckdb_frontend.py" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    set_tests_properties(duckdb_frontend_sql PROPERTIES TIMEOUT 180)
    add_test(NAME duckdb_frontend_fragments COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" duckdb_frontend_fragments
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_duckdb_fragments.py" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}" "${LEMO_DUCKDB_EXTENSIONS}")
    set_tests_properties(duckdb_frontend_fragments PROPERTIES TIMEOUT 180)
    add_test(NAME duckdb_frontend_tpcds_local COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" duckdb_frontend_tpcds_local
      --pytest "${CMAKE_SOURCE_DIR}/scripts/e2e_duckdb_tpcds.py" "${LEMO_S3_TEST_PYTHON}" $<TARGET_FILE:lemo> "${LEMO_METADATA_BINARY}")
    set_tests_properties(duckdb_frontend_tpcds_local PROPERTIES TIMEOUT 7200)
  endif()

  add_executable(spark_sql_dialect_test modules/frontend/spark_sql/tests/dialect_test.cpp)
  target_include_directories(spark_sql_dialect_test PRIVATE modules/frontend/spark_sql/src)
  target_link_libraries(spark_sql_dialect_test PRIVATE lemo_frontend_spark_sql lemo_plan)
  add_test(NAME spark_sql_dialect COMMAND spark_sql_dialect_test)
  lemo_use_googletest(spark_sql_dialect_test spark_sql_dialect)
  set_tests_properties(spark_sql_dialect PROPERTIES TIMEOUT 30)
endmacro()

macro(lemo_register_frontend_tests_part_097)
# Included in the root source scope; original ordering/conditions are preserved.


  add_executable(pg_gateway_transport_test modules/frontend/postgres/tests/pg_gateway_transport_test.cpp)
  target_link_libraries(pg_gateway_transport_test PRIVATE lemo_frontend_runtime lemo_cluster_client lemo_fingerprint)
  add_test(NAME pg_gateway_transport COMMAND pg_gateway_transport_test)
  lemo_use_googletest(pg_gateway_transport_test pg_gateway_transport)
  set_tests_properties(pg_gateway_transport PROPERTIES TIMEOUT 60)

  add_executable(pg_backend_contract_test modules/frontend/postgres/tests/pg_backend_contract_test.cpp)
  lemo_instrument_pg_contract_test(pg_backend_contract_test)
  target_link_libraries(pg_backend_contract_test PRIVATE lemo_frontend_runtime)
  target_include_directories(pg_backend_contract_test SYSTEM PRIVATE "${LEMO_PG_SERVER_INCLUDE}")
  add_test(NAME pg_backend_contract COMMAND pg_backend_contract_test)
  lemo_use_googletest(pg_backend_contract_test pg_backend_contract)
  set_tests_properties(pg_backend_contract PROPERTIES TIMEOUT 30)

  add_executable(pg_session_test modules/frontend/postgres/tests/pg_session_test.cpp)
  lemo_instrument_pg_contract_test(pg_session_test)
  target_link_libraries(pg_session_test PRIVATE lemo_frontend_runtime lemo_cluster_client lemo_fingerprint)
  add_test(NAME pg_session COMMAND pg_session_test)
  lemo_use_googletest(pg_session_test pg_session)
  set_tests_properties(pg_session PROPERTIES TIMEOUT 60)

  add_executable(pg_gateway_runtime_test modules/frontend/postgres/tests/pg_gateway_runtime_test.cpp)
  lemo_instrument_pg_contract_test(pg_gateway_runtime_test)
  target_link_libraries(pg_gateway_runtime_test PRIVATE lemo_frontend_runtime lemo_cluster_client lemo_fingerprint)
  add_test(NAME pg_gateway_runtime COMMAND pg_gateway_runtime_test)
  lemo_use_googletest(pg_gateway_runtime_test pg_gateway_runtime)
  set_tests_properties(pg_gateway_runtime PROPERTIES TIMEOUT 30)

  add_executable(pg_adapter_contract_test modules/frontend/postgres/tests/pg_adapter_contract_test.cpp)
  target_link_libraries(pg_adapter_contract_test PRIVATE lemo_frontend_runtime lemo_query_plan)
  add_test(NAME pg_adapter_contract COMMAND pg_adapter_contract_test)
  lemo_use_googletest(pg_adapter_contract_test pg_adapter_contract)
  set_tests_properties(pg_adapter_contract PROPERTIES TIMEOUT 30)

  add_executable(pg_gateway_contract_test modules/frontend/postgres/tests/pg_gateway_contract_test.cpp)
  target_link_libraries(pg_gateway_contract_test PRIVATE lemo_frontend_runtime lemo_query_plan lemo_grpc_wire)
  add_test(NAME pg_gateway_contract COMMAND pg_gateway_contract_test)
  lemo_use_googletest(pg_gateway_contract_test pg_gateway_contract)
  set_tests_properties(pg_gateway_contract PROPERTIES TIMEOUT 30)

  add_executable(pg_adapter_boundary_test modules/frontend/postgres/tests/pg_adapter_boundary_test.cpp)
  target_link_libraries(pg_adapter_boundary_test PRIVATE lemo_frontend_runtime lemo_query_plan)
  add_test(NAME pg_session_partitions COMMAND pg_adapter_boundary_test --gtest_filter=PgAdapterBoundaryTest.session_partitions)
  lemo_use_googletest(pg_adapter_boundary_test pg_session_partitions)
  add_test(NAME pg_session_principal COMMAND pg_adapter_boundary_test --gtest_filter=PgAdapterBoundaryTest.session_principal)
  lemo_use_googletest(pg_adapter_boundary_test pg_session_principal)
  set_tests_properties(pg_session_partitions pg_session_principal PROPERTIES TIMEOUT 30)
  add_test(NAME pg_adapter_null_query COMMAND pg_adapter_boundary_test --gtest_filter=PgAdapterBoundaryTest.null_query)
  lemo_use_googletest(pg_adapter_boundary_test pg_adapter_null_query)
  set_tests_properties(pg_adapter_null_query PROPERTIES TIMEOUT 30)
  add_test(NAME pg_adapter_source_count COMMAND pg_adapter_boundary_test --gtest_filter=PgAdapterBoundaryTest.source_count)
  lemo_use_googletest(pg_adapter_boundary_test pg_adapter_source_count)
  set_tests_properties(pg_adapter_source_count PROPERTIES TIMEOUT 30)
  add_test(NAME pg_adapter_missing_block COMMAND pg_adapter_boundary_test --gtest_filter=PgAdapterBoundaryTest.missing_block)
  lemo_use_googletest(pg_adapter_boundary_test pg_adapter_missing_block)
  set_tests_properties(pg_adapter_missing_block PROPERTIES TIMEOUT 30)
  add_executable(pg_adapter_test modules/frontend/postgres/tests/pg_adapter_test.cpp)
  target_link_libraries(pg_adapter_test PRIVATE lemo_frontend_runtime lemo_query_plan)
  add_test(NAME pg_adapter COMMAND pg_adapter_test)
  lemo_use_googletest(pg_adapter_test pg_adapter)
  set_tests_properties(pg_adapter PROPERTIES TIMEOUT 30)
endmacro()
