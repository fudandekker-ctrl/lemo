# Module-owned registration; macros preserve the original caller scope.

macro(lemo_register_frontend_tests_part_095)
# Included in the root source scope; original ordering/conditions are preserved.

endmacro()

macro(lemo_register_frontend_tests_part_097)
# Included in the root source scope; original ordering/conditions are preserved.


  add_executable(pg_adapter_test modules/frontend/postgres/tests/pg_adapter_test.cpp)
  target_link_libraries(pg_adapter_test PRIVATE lemo_frontend_runtime lemo_query_plan)
  add_test(NAME pg_adapter COMMAND pg_adapter_test)
  lemo_use_googletest(pg_adapter_test pg_adapter)
  set_tests_properties(pg_adapter PROPERTIES TIMEOUT 30)
endmacro()
