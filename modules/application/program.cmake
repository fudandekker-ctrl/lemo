# Included from the project root; source paths remain root-relative.
add_executable(lemo modules/application/src/main.cpp modules/application/src/cluster.cpp
  modules/application/src/internal_execution.cpp
  modules/application/src/metadata_cli.cpp
  modules/application/src/open_table_execution.cpp)
target_compile_definitions(lemo PRIVATE LEMO_HUDI_BRIDGE="${LEMO_HUDI_BRIDGE}"
  LEMO_FRONTEND_SCRIPT="${CMAKE_SOURCE_DIR}/modules/frontend/postgres/runtime/pg_frontend.py")
add_custom_command(TARGET lemo POST_BUILD
  COMMAND ${CMAKE_COMMAND} -E create_symlink "$<TARGET_FILE_NAME:lemo>" "$<TARGET_FILE_DIR:lemo>/cspark")
add_custom_target(cspark DEPENDS lemo)
target_link_libraries(lemo PRIVATE lemo_query_write_preparation lemo_query_preparation lemo_native_read_environment lemo_query_compilation lemo_query_read_adapter lemo_query_write_adapter lemo_master lemo_worker lemo_cluster_client
  lemo_catalog lemo_catalog_rpc lemo_catalog_client lemo_iceberg_references lemo_transaction lemo_metadata_client lemo_metadata_maintenance lemo_spark_task lemo_table)
target_compile_options(lemo PRIVATE -Wall -Wextra -Wpedantic)
