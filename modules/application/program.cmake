# Included from the project root; source paths remain root-relative.
include(modules/frontend/duckdb/runtime.cmake)
include(modules/frontend/spark_sql/runtime.cmake)
add_library(lemo_application_commands STATIC modules/application/src/cluster.cpp
  modules/application/src/metadata_cli.cpp)
add_library(lemo_application_open_table STATIC modules/application/src/open_table_execution.cpp)
target_link_libraries(lemo_application_open_table PRIVATE lemo_common)
target_compile_definitions(lemo_application_open_table PRIVATE LEMO_HUDI_BRIDGE="${LEMO_HUDI_BRIDGE}")
add_executable(lemo modules/application/src/main.cpp)
target_compile_definitions(lemo PRIVATE LEMO_HUDI_BRIDGE="${LEMO_HUDI_BRIDGE}"
  LEMO_FRONTEND_SCRIPT="${CMAKE_SOURCE_DIR}/modules/frontend/postgres/runtime/pg_frontend.py")
target_link_libraries(lemo PRIVATE lemo_frontend_duckdb lemo_frontend_spark_sql lemo_query_write_preparation lemo_query_preparation lemo_native_read_environment lemo_query_compilation lemo_query_read_adapter lemo_query_write_adapter lemo_master lemo_worker lemo_cluster_client
  lemo_catalog lemo_catalog_rpc lemo_catalog_client lemo_iceberg_references lemo_transaction lemo_metadata_client lemo_metadata_maintenance lemo_spark_task lemo_table)
target_compile_options(lemo PRIVATE -Wall -Wextra -Wpedantic)

# Application owns these objects once; the CLI and direct UT reuse the same code.
get_target_property(application_runtime_libraries lemo LINK_LIBRARIES)
target_link_libraries(lemo_application_commands PRIVATE ${application_runtime_libraries})
target_compile_options(lemo_application_commands PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(lemo PRIVATE lemo_application_commands lemo_application_open_table)

if(LEMO_WITH_STANDALONE_HOST)
  target_compile_definitions(lemo PRIVATE
    LEMO_STANDALONE_SCRIPT="${CMAKE_SOURCE_DIR}/modules/application/runtime/standalone.py"
    LEMO_STANDALONE_PG="${LEMO_PG_FRONTEND_DEPS}"
    LEMO_STANDALONE_METADATA="${LEMO_METADATA_BINARY}")
  set(LEMO_METADATA_FOUNDATIONS lemo_metadata_client lemo_storage_base lemo_transport)
  include(modules/catalog/service/runtime.cmake)
  target_link_libraries(lemo_application_commands PRIVATE lemo_metadata_runtime)
  target_compile_definitions(lemo_application_commands PRIVATE LEMO_WITH_STANDALONE_HOST=1)
endif()
