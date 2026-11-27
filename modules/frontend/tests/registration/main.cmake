# Module-owned registration; macros preserve the original caller scope.

macro(lemo_register_frontend_tests_part_095)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(pg_gateway_test modules/frontend/postgres/tests/pg_gateway_test.cpp)
  target_link_libraries(pg_gateway_test PRIVATE lemo_task_wire)
  target_link_libraries(pg_gateway_test PRIVATE lemo_frontend_runtime lemo_master lemo_worker lemo_cluster_client lemo_query_compilation)
  add_test(NAME pg_gateway COMMAND pg_gateway_test)
  add_test(NAME pg_gateway_status_retry COMMAND pg_gateway_test --status-retry)
  set_tests_properties(pg_gateway_status_retry PROPERTIES TIMEOUT 30)
  set_tests_properties(pg_gateway PROPERTIES TIMEOUT 30)
endmacro()

macro(lemo_register_frontend_tests_part_097)
# Included in the root source scope; original ordering/conditions are preserved.


  add_executable(pg_adapter_test modules/frontend/postgres/tests/pg_adapter_test.cpp)
  target_link_libraries(pg_adapter_test PRIVATE lemo_frontend_runtime lemo_query_plan)
  add_test(NAME pg_adapter COMMAND pg_adapter_test)
  set_tests_properties(pg_adapter PROPERTIES TIMEOUT 30)
endmacro()
