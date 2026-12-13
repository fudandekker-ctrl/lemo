# Module-owned registration; macros preserve the original caller scope.

macro(lemo_register_frontend_tests_part_095)
# Included in the root source scope; original ordering/conditions are preserved.

endmacro()

macro(lemo_register_frontend_tests_part_097)
# Included in the root source scope; original ordering/conditions are preserved.


  add_executable(pg_adapter_boundary_test modules/frontend/postgres/tests/pg_adapter_boundary_test.cpp)
  target_link_libraries(pg_adapter_boundary_test PRIVATE lemo_frontend_runtime lemo_query_plan)
  add_test(NAME pg_session_partitions COMMAND pg_adapter_boundary_test session-partitions)
  add_test(NAME pg_session_principal COMMAND pg_adapter_boundary_test session-principal)
  set_tests_properties(pg_session_partitions pg_session_principal PROPERTIES TIMEOUT 30)
  add_test(NAME pg_adapter_null_query COMMAND pg_adapter_boundary_test null-query)
  set_tests_properties(pg_adapter_null_query PROPERTIES TIMEOUT 30)
  add_test(NAME pg_adapter_source_count COMMAND pg_adapter_boundary_test source-count)
  set_tests_properties(pg_adapter_source_count PROPERTIES TIMEOUT 30)
  add_test(NAME pg_adapter_missing_block COMMAND pg_adapter_boundary_test missing-block)
  set_tests_properties(pg_adapter_missing_block PROPERTIES TIMEOUT 30)
  add_executable(pg_adapter_test modules/frontend/postgres/tests/pg_adapter_test.cpp)
  target_link_libraries(pg_adapter_test PRIVATE lemo_frontend_runtime lemo_query_plan)
  add_test(NAME pg_adapter COMMAND pg_adapter_test)
  lemo_use_googletest(pg_adapter_test pg_adapter)
  set_tests_properties(pg_adapter PROPERTIES TIMEOUT 30)
endmacro()
