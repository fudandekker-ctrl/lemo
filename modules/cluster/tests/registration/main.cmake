# Module-owned registration; macros preserve the original caller scope.

macro(lemo_register_cluster_tests_part_071)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(worker_server_fixture modules/cluster/worker/tests/server_fixture.cpp)
  target_link_libraries(worker_server_fixture PRIVATE lemo_worker)
endmacro()

macro(lemo_register_cluster_tests_part_074)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(partition_rows_test modules/cluster/worker/tests/partition_rows_test.cpp)
  target_link_libraries(partition_rows_test PRIVATE lemo_common)
  target_compile_options(partition_rows_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME partition_rows COMMAND partition_rows_test)
  lemo_use_googletest(partition_rows_test partition_rows)
endmacro()

macro(lemo_register_cluster_tests_part_077)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(shuffle_batch_test modules/cluster/worker/tests/shuffle_batch_test.cpp)
  target_link_libraries(shuffle_batch_test PRIVATE lemo_worker)
  add_test(NAME shuffle_batch COMMAND shuffle_batch_test)
  set_tests_properties(shuffle_batch PROPERTIES TIMEOUT 30)
  add_executable(worker_execution_test modules/cluster/worker/tests/execution_contract_test.cpp
    modules/cluster/worker/tests/execution_native_contracts.cpp modules/cluster/worker/tests/execution_input_contracts.cpp
    modules/cluster/worker/tests/execution_output_contracts.cpp modules/cluster/worker/tests/execution_shuffle_contracts.cpp
    modules/cluster/worker/tests/result_store_contracts.cpp
    modules/cluster/worker/tests/disk_cache_partitions_contracts.cpp)
  target_link_libraries(worker_execution_test PRIVATE lemo_task_wire)
  target_link_libraries(worker_execution_test PRIVATE lemo_worker lemo_spark_read_application lemo_result lemo_storage_base lemo_master)
  add_test(NAME worker_execution COMMAND worker_execution_test)
  set_tests_properties(worker_execution PROPERTIES TIMEOUT 30)
  add_test(NAME worker_input_binding COMMAND worker_execution_test --case input)
  add_test(NAME worker_output_contract COMMAND worker_execution_test --case output)
  add_test(NAME worker_result_store COMMAND worker_execution_test --case result-store)
  add_test(NAME worker_disk_cache_partitions COMMAND worker_execution_test --case disk-cache)
  add_test(NAME worker_shuffle_contract COMMAND worker_execution_test --case shuffle)
  set_tests_properties(worker_input_binding worker_output_contract worker_result_store worker_shuffle_contract worker_disk_cache_partitions PROPERTIES TIMEOUT 30)
  # Fault boundaries exist only in this test host, which compiles the production
  # server/artifact/fragment sources instead of extracting those static objects.
  add_executable(worker_publication_cleanup_test modules/cluster/worker/tests/publication_cleanup_test.cpp
    modules/cluster/worker/tests/publication_cleanup_server.cpp modules/cluster/worker/tests/publication_cleanup_artifacts.cpp
    modules/cluster/worker/tests/publication_cleanup_fragment.cpp)
  target_link_libraries(worker_publication_cleanup_test PRIVATE lemo_task_wire)
  target_link_libraries(worker_publication_cleanup_test PRIVATE lemo_worker lemo_spark_read_application lemo_result lemo_storage lemo_master)
  add_test(NAME worker_publication_cleanup COMMAND worker_publication_cleanup_test)
  set_tests_properties(worker_publication_cleanup PROPERTIES TIMEOUT 60)
  add_executable(shuffle_io_measurement_test modules/cluster/worker/tests/shuffle_io_measurement_test.cpp)
  target_link_libraries(shuffle_io_measurement_test PRIVATE lemo_worker lemo_storage_base)
  add_test(NAME shuffle_io_measurement COMMAND shuffle_io_measurement_test)
  set_tests_properties(shuffle_io_measurement PROPERTIES TIMEOUT 60)
  add_executable(shuffle_format_experiment_test modules/cluster/worker/tests/shuffle_format_experiment.cpp)
  target_link_libraries(shuffle_format_experiment_test PRIVATE lemo_worker)
  add_test(NAME shuffle_format_experiment COMMAND shuffle_format_experiment_test)
  set_tests_properties(shuffle_format_experiment PROPERTIES TIMEOUT 120)
  add_executable(worker_memory_budget_test modules/cluster/worker/tests/memory_budget_test.cpp)
  target_link_libraries(worker_memory_budget_test PRIVATE lemo_worker lemo_spark_read_application lemo_test_expression_builders)
  add_test(NAME worker_memory_budget COMMAND worker_memory_budget_test)
  set_tests_properties(worker_memory_budget PROPERTIES TIMEOUT 90)
  add_executable(block_store_descriptors_test modules/cluster/worker/tests/block_store_descriptors.cpp)
  target_link_libraries(block_store_descriptors_test PRIVATE lemo_worker)
  add_test(NAME block_store_descriptors COMMAND block_store_descriptors_test)
  set_tests_properties(block_store_descriptors PROPERTIES TIMEOUT 30)
  add_executable(worker_input_budget_test modules/cluster/worker/tests/input_budget_test.cpp
    modules/cluster/worker/tests/multi_fetch_contracts.cpp modules/cluster/worker/tests/artifact_lifecycle_contracts.cpp)
  target_link_libraries(worker_input_budget_test PRIVATE lemo_worker lemo_storage_base lemo_result)
  target_compile_options(worker_input_budget_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME worker_multi_fetch_cost COMMAND worker_input_budget_test --multi-fetch-cost-only)
  set_tests_properties(worker_multi_fetch_cost PROPERTIES TIMEOUT 60)
  add_test(NAME worker_shuffle_io_retry COMMAND worker_input_budget_test --io-retry-contract-only)
  set_tests_properties(worker_shuffle_io_retry PROPERTIES TIMEOUT 60)
  add_test(NAME worker_shuffle_busy COMMAND worker_input_budget_test --busy-contract-only)
  set_tests_properties(worker_shuffle_busy PROPERTIES TIMEOUT 60)
  add_test(NAME worker_input_budget COMMAND worker_input_budget_test)
  set_tests_properties(worker_input_budget PROPERTIES TIMEOUT 30)
  lemo_use_googletest(worker_input_budget_test worker_input_budget worker_multi_fetch_cost worker_shuffle_busy worker_shuffle_io_retry)
  add_test(NAME partitioned_output_types COMMAND worker_execution_test --buffered-writer-only)
  set_tests_properties(partitioned_output_types PROPERTIES TIMEOUT 30)
endmacro()

macro(lemo_register_cluster_tests_part_079)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(shuffle_materialization_test modules/cluster/worker/tests/shuffle_materialization_test.cpp)
  target_link_libraries(shuffle_materialization_test PRIVATE lemo_task_wire)
  target_link_libraries(shuffle_materialization_test PRIVATE lemo_worker lemo_master lemo_storage_base lemo_native_query_analysis)
  add_test(NAME shuffle_materialization COMMAND shuffle_materialization_test)
  set_tests_properties(shuffle_materialization PROPERTIES TIMEOUT 120 RUN_SERIAL TRUE)
endmacro()

macro(lemo_register_cluster_tests_part_093)
# Included in the root source scope; original ordering/conditions are preserved.


  add_executable(result_batch_test modules/cluster/protocol/tests/result_batch_test.cpp)
  target_link_libraries(result_batch_test PRIVATE lemo_protocol lemo_query_result_wire)
  add_test(NAME result_batch COMMAND result_batch_test)
  lemo_use_googletest(result_batch_test result_batch)
  set_tests_properties(result_batch PROPERTIES TIMEOUT 30)
endmacro()

macro(lemo_register_cluster_tests_part_103)
# Included in the root source scope; original ordering/conditions are preserved.

  add_executable(native_fragment_network_test modules/cluster/worker/tests/native_fragment_network_test.cpp)
  target_link_libraries(native_fragment_network_test PRIVATE lemo_task_wire)
  target_link_libraries(native_fragment_network_test PRIVATE lemo_worker lemo_cluster_client lemo_storage lemo_master_headers lemo_native_fragment lemo_native_query_analysis)
  add_test(NAME native_fragment_network COMMAND native_fragment_network_test)
  set_tests_properties(native_fragment_network PROPERTIES TIMEOUT 60)
  add_executable(task_test modules/cluster/protocol/tests/task_test.cpp)
  target_link_libraries(task_test PRIVATE lemo_task_wire)
  target_link_libraries(task_test PRIVATE lemo_worker lemo_storage_base lemo_native_query_analysis)
  target_link_libraries(task_test PRIVATE lemo_master)
  target_compile_options(task_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME task_protocol COMMAND task_test)
  lemo_use_googletest(task_test task_protocol)
  set_tests_properties(task_protocol PROPERTIES TIMEOUT 30)
endmacro()

macro(lemo_register_task_contract_tests)
  add_executable(task_contract_fixture modules/cluster/protocol/tests/contract_fixture.cpp)
  target_link_libraries(task_contract_fixture PRIVATE lemo_protocol)
  lemo_forbid_dependencies(task_contract_fixture lemo_task_wire lemo_transport lemo_grpc_wire)
  add_test(NAME task_contracts COMMAND task_contract_fixture)
  set_tests_properties(task_contracts PROPERTIES TIMEOUT 30)
endmacro()
