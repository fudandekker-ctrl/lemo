    add_executable(pg_adapter_test modules/frontend/postgres/tests/pg_adapter_test.cpp)
    target_link_libraries(pg_adapter_test PRIVATE lemo_frontend_runtime lemo_query_plan)
    add_test(NAME pg_adapter COMMAND pg_adapter_test)
