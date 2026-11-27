# Module-owned registration; macros preserve the original caller scope.

macro(lemo_register_catalog_tests_part_072)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(metadata_seed_fixture modules/catalog/metastore/tests/metadata_seed_fixture.cpp)
  target_link_libraries(metadata_seed_fixture PRIVATE lemo_metadata_client lemo_storage_base)
  add_dependencies(lemo worker_server_fixture metadata_seed_fixture)
endmacro()

macro(lemo_register_catalog_tests_part_082)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(internal_transaction_test modules/catalog/transaction/tests/internal_test.cpp)
  target_link_libraries(internal_transaction_test PRIVATE lemo_transaction lemo_table)
  target_compile_options(internal_transaction_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME internal_transaction COMMAND internal_transaction_test)
  set_tests_properties(internal_transaction PROPERTIES TIMEOUT 60)
endmacro()

macro(lemo_register_catalog_tests_part_084)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(catalog_gc_test modules/catalog/metastore/tests/catalog_gc_test.cpp)
  target_link_libraries(catalog_gc_test PRIVATE lemo_transaction lemo_spark_read_application SQLite::SQLite3)
  target_compile_options(catalog_gc_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME catalog_gc COMMAND catalog_gc_test)
  set_tests_properties(catalog_gc PROPERTIES TIMEOUT 30)
endmacro()

macro(lemo_register_catalog_tests_part_091)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(catalog_service_test modules/catalog/metastore/tests/catalog_service_test.cpp)
  target_link_libraries(catalog_service_test PRIVATE lemo_metadata_model)
  target_link_libraries(catalog_service_test PRIVATE lemo_transaction lemo_spark_read_application SQLite::SQLite3 lemo_worker_client)
  target_compile_options(catalog_service_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME catalog_service COMMAND catalog_service_test $<TARGET_FILE:lemo>)
  set_tests_properties(catalog_service PROPERTIES TIMEOUT 30)
  add_executable(catalog_test modules/catalog/metastore/tests/catalog_test.cpp)
  target_link_libraries(catalog_test PRIVATE lemo_transaction lemo_spark_read_application SQLite::SQLite3)
  target_compile_options(catalog_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME catalog COMMAND catalog_test)
  set_tests_properties(catalog PROPERTIES TIMEOUT 30)
endmacro()

macro(lemo_register_metadata_model_tests)
  add_executable(metadata_model_fixture modules/catalog/model/tests/contract_fixture.cpp)
  target_link_libraries(metadata_model_fixture PRIVATE lemo_metadata_model)
  lemo_forbid_dependencies(metadata_model_fixture lemo_metadata_client lemo_transport lemo_grpc_wire)
  add_test(NAME metadata_model COMMAND metadata_model_fixture)
  set_tests_properties(metadata_model PROPERTIES TIMEOUT 30)
endmacro()
