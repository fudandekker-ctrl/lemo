cmake_minimum_required(VERSION 3.20)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR AND NOT LEMO_MANAGED_BUILD)
  message(FATAL_ERROR "Use python3 scripts/prepare_dev.py for daily builds, or scripts/run_tests.py for selected tests; direct configuration bypasses dependency package checks")
endif()
project(lemo LANGUAGES C CXX)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
option(LEMO_WITH_STANDALONE_HOST "Compose the C++23 metastore into the same-toolchain Master host" OFF)
if(LEMO_WITH_STANDALONE_HOST)
  get_filename_component(host_compiler "${CMAKE_CXX_COMPILER}" REALPATH)
  get_filename_component(metadata_compiler "${LEMO_METADATA_CXX_COMPILER}" REALPATH)
  if(NOT host_compiler STREQUAL metadata_compiler)
    message(FATAL_ERROR "Standalone requires one verified compiler/runtime; use prepare_dev.py --standalone-host")
  endif()
  include(cmake/MetadataToolchain.cmake)
endif()
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
include(cmake/DevelopmentLinking.cmake)
include(cmake/CoreCoverage.cmake)
include(cmake/ModuleHeaders.cmake)
include(cmake/GoogleTest.cmake)
option(LEMO_FRONTEND_ONLY "Build the PG service without backend dependencies" OFF)
find_package(Threads REQUIRED)
function(lemo_module name)
  add_library(${name} ${ARGN})
  target_compile_options(${name} PRIVATE -Wall -Wextra -Wpedantic)
endfunction()
function(lemo_register_foundation_tests)
  include(modules/query/tests/registration/early_trees.cmake)
  include(modules/foundation/tests/registration/early_heap.cmake)
  include(modules/query/tests/registration/early_collector.cmake)
endfunction()
# PRIVATE static-library dependencies remain link-only requirements. Check the
# compile interface separately without weakening the actual link-graph guards.
function(lemo_forbid_public_dependencies target)
  set(pending ${target})
  set(visited "")
  while(pending)
    list(POP_FRONT pending current)
    if(current IN_LIST visited OR NOT TARGET "${current}")
      continue()
    endif()
    list(APPEND visited "${current}")
    if(current IN_LIST ARGN)
      message(FATAL_ERROR "${target} must not publicly expose ${current}")
    endif()
    get_target_property(dependencies "${current}" INTERFACE_LINK_LIBRARIES)
    foreach(dependency IN LISTS dependencies)
      if(NOT dependency MATCHES "^[$]<LINK_ONLY:")
        list(APPEND pending "${dependency}")
      endif()
    endforeach()
  endwhile()
endfunction()
set(LEMO_CPPGC_ROOT "" CACHE PATH "Verified standalone cppgc package from the managed runner")
option(BUILD_TESTING "Build lemo tests" ON)
option(LEMO_SCRIPT_TESTS_ONLY "Register script checks without engine dependencies" OFF)
if(LEMO_SCRIPT_TESTS_ONLY)
  include(CTest)
  find_package(Python3 REQUIRED COMPONENTS Interpreter)
  if(NOT LEMO_PYTEST_PYTHON)
    set(LEMO_PYTEST_PYTHON "${Python3_EXECUTABLE}")
  endif()
  add_test(NAME module_boundaries COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" module_boundaries -- "${Python3_EXECUTABLE}" "${CMAKE_SOURCE_DIR}/scripts/check_module_boundaries.py")
  add_test(NAME console_diagnostics COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" console_diagnostics --pytest "${CMAKE_SOURCE_DIR}/scripts/test_console_diagnostics.py")
  include(cmake/TestLabels.cmake)
  return()
endif()
option(LEMO_FOUNDATION_TESTS_ONLY "Configure engine-free planning foundation tests" OFF)
if(NOT LEMO_FRONTEND_ONLY)
  if(NOT LEMO_CPPGC_ROOT)
    message(FATAL_ERROR "The native planning entry requires standalone cppgc; prepare it through scripts/prepare_dev.py or scripts/run_tests.py")
  endif()
  include("${LEMO_CPPGC_ROOT}/cmake/lemo-cppgc-config.cmake")
  include(cmake/Foundations.cmake)
endif()
if(LEMO_FOUNDATION_TESTS_ONLY)
  if(LEMO_FRONTEND_ONLY)
    message(FATAL_ERROR "Foundation and frontend-only configurations are mutually exclusive")
  endif()
  include(CTest)
  find_package(Python3 REQUIRED COMPONENTS Interpreter)
  if(NOT LEMO_PYTEST_PYTHON)
    set(LEMO_PYTEST_PYTHON "${Python3_EXECUTABLE}")
  endif()
  if(BUILD_TESTING)
    lemo_register_foundation_tests()
    add_test(NAME module_boundaries COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" module_boundaries -- "${Python3_EXECUTABLE}" "${CMAKE_SOURCE_DIR}/scripts/check_module_boundaries.py")
    add_test(NAME console_diagnostics COMMAND "${LEMO_PYTEST_PYTHON}" "${CMAKE_SOURCE_DIR}/scripts/run_e2e_pytest.py" console_diagnostics --pytest "${CMAKE_SOURCE_DIR}/scripts/test_console_diagnostics.py")
  endif()
  include(cmake/TestLabels.cmake)
  return()
endif()
include(cmake/Frontend.cmake)
if(LEMO_FRONTEND_ONLY)
  include(CTest)
  if(BUILD_TESTING)
    include(modules/frontend/tests/registration/frontend_only.cmake)
    include(cmake/TestLabels.cmake)
  endif()
  return()
endif()
set(LEMO_DUCKDB_EXTENSIONS "${CMAKE_SOURCE_DIR}/.deps/duckdb_extensions" CACHE PATH "Pinned test/runtime extension directory")
set(LEMO_HUDI_BRIDGE "${CMAKE_SOURCE_DIR}/.deps/hudi/run" CACHE FILEPATH "Isolated Hudi bridge launcher")
set(LEMO_METADATA_ORACLE "${CMAKE_SOURCE_DIR}/.deps/metadata-oracle/run" CACHE FILEPATH "Independent metadata test oracle")
set(DUCKDB_ROOT "${CMAKE_SOURCE_DIR}/.deps/duckdb" CACHE PATH "DuckDB distribution directory")
find_path(DUCKDB_INCLUDE_DIR duckdb.h PATHS "${DUCKDB_ROOT}" NO_DEFAULT_PATH REQUIRED)
find_library(DUCKDB_LIBRARY NAMES duckdb PATHS "${DUCKDB_ROOT}" NO_DEFAULT_PATH REQUIRED)
find_package(SQLite3 REQUIRED)
find_package(CURL 7.75 REQUIRED)
find_package(Python3 REQUIRED COMPONENTS Interpreter)
# Shared foundations and wire/value contracts.
include(modules/storage/files/base.cmake)
include(modules/cluster/api/task_protocol.cmake)
include(modules/query/lowering/plan.cmake)

# Backend plans and execution share native type values. The frontend/query,
# transport and storage foundations remain independent of DuckDB.
if(NOT EXISTS "${DUCKDB_ROOT}/source/src/include/duckdb.hpp")
  message(FATAL_ERROR "Prepare matching C++ headers: python3 scripts/bootstrap_duckdb.py --cpp")
endif()
if(NOT EXISTS "${DUCKDB_ROOT}/source/extension/core_functions/include/core_functions/scalar/generic_functions.hpp")
  message(FATAL_ERROR "Prepare matching core builtin headers through python3 scripts/prepare_dev.py")
endif()
if(NOT EXISTS "${DUCKDB_ROOT}/source/extension/core_functions/include/core_functions/aggregate/distributive_functions.hpp")
  message(FATAL_ERROR "Prepare matching aggregate builtin headers through python3 scripts/prepare_dev.py")
endif()
foreach(JSON_NATIVE_HEADER
    extension/json/include/json_functions.hpp
    extension/json/include/json_common.hpp
    third_party/yyjson/include/yyjson.hpp
    third_party/yyjson/include/yyjson_memory.hpp
    third_party/fmt/include/fmt/format.h
    third_party/fmt/include/fmt/core.h)
  if(NOT EXISTS "${DUCKDB_ROOT}/source/${JSON_NATIVE_HEADER}")
    message(FATAL_ERROR "Prepare matching JSON builtin headers through python3 scripts/prepare_dev.py")
  endif()
endforeach()
include(modules/engine/execution.cmake)
include(modules/engine/types.cmake)
include(modules/engine/semantics.cmake)
include(modules/query/catalyst/expressions.cmake)
include(modules/query/duckdb_binding.cmake)
set(LEMO_BOOST_ROOT "" CACHE PATH "Verified standalone Boost.Multiprecision/Config snapshot")
if(NOT EXISTS "${LEMO_BOOST_ROOT}/include/boost/multiprecision/cpp_int.hpp" OR
   NOT EXISTS "${LEMO_BOOST_ROOT}/include/boost/config.hpp")
  message(FATAL_ERROR "Prepare pinned Boost headers through scripts/prepare_dev.py or scripts/run_tests.py")
endif()
include(modules/query/catalyst/plans.cmake)
include(modules/query/runtime/model/task_backend.cmake)
include(modules/query/runtime/model/stages.cmake)
include(modules/query/physical/execution.cmake)
# Fixed-source facts consumed by Spark planning.
include(modules/query/lowering/fixed_source.cmake)
include(modules/query/analysis/ingress.cmake)
include(modules/query/lowering/spark_task.cmake)
include(modules/query/catalyst/analysis.cmake)
include(modules/query/catalyst/optimizer.cmake)
# Native planning bridge used by the resident master; frontend remains engine-free.
include(modules/query/duckdb_fragments.cmake)
include(modules/query/duckdb_aggregate_binding.cmake)
include(modules/query/native_query_analysis.cmake)
include(modules/storage/files/engine_io.cmake)
include(modules/query/results.cmake)
include(modules/query/api/execution.cmake)
include(modules/query/runtime_filter.cmake)

# Existing roles: compilation, worker execution and master control.
include(modules/cluster/worker/client.cmake)
include(modules/cluster/worker/server.cmake)
include(modules/query/compilation/contracts.cmake)
include(modules/query/lowering/physical.cmake)
include(modules/query/adaptive/contracts.cmake)
include(modules/query/adaptive/statistics.cmake)
include(modules/query/adaptive/native.cmake)
include(modules/cluster/membership.cmake)
include(modules/query/runtime/master/server.cmake)

include(modules/catalog/model/model.cmake)
include(modules/catalog/metastore/client.cmake)

# Metadata, table-format adapters and existing transaction implementation.
include(modules/catalog/metastore/legacy_catalog.cmake)
include(modules/catalog/table_metadata.cmake)
include(modules/query/table_access/tables.cmake)
include(modules/catalog/metastore/file_publication.cmake)

# Current cross-role convenience entry points, not role-owned services.
include(modules/query/integration/query_compilation.cmake)
include(modules/query/integration/materialization_failure.cmake)
include(modules/query/integration/spark_planning_adapters.cmake)
include(modules/query/integration/spark_query_components.cmake)
include(modules/query/integration/spark_aqe.cmake)
include(modules/query/integration/spark_read_application.cmake)
include(modules/query/integration/read_adapter.cmake)
include(modules/query/integration/write_adapter.cmake)
include(modules/query/integration/metadata_maintenance.cmake)
include(modules/query/integration/query_preparation.cmake)
include(modules/query/integration/query_write_preparation.cmake)
include(modules/application/program.cmake)
# Guard the actual transitive link graph, not just directory names.
function(lemo_forbid_dependencies target)
  set(pending ${target})
  set(visited "")
  while(pending)
    list(POP_FRONT pending current)
    if(current IN_LIST visited OR NOT TARGET "${current}")
      continue()
    endif()
    list(APPEND visited "${current}")
    if(current IN_LIST ARGN)
      message(FATAL_ERROR "${target} must not depend on ${current}")
    endif()
    # Header-only module interfaces carry transitive requirements too. Include
    # private static-library link edges when represented as LINK_ONLY entries.
    foreach(property LINK_LIBRARIES INTERFACE_LINK_LIBRARIES)
      get_target_property(dependencies "${current}" "${property}")
      if(dependencies)
        foreach(dependency IN LISTS dependencies)
          if(dependency MATCHES [=[^\$<LINK_ONLY:([^>]+)>$]=])
            set(dependency "${CMAKE_MATCH_1}")
          endif()
          list(APPEND pending "${dependency}")
        endforeach()
      endif()
    endforeach()
  endwhile()
endfunction()
set(lemo_role_targets lemo_frontend_duckdb lemo_native_read_environment lemo_native_rdd_columns lemo_native_rdd_input_headers lemo_native_rdd_column_headers lemo_native_rdd_computation_headers lemo_native_rdd_read_headers lemo_native_rdd_analysis lemo_native_rdd_read_domains lemo_native_rdd_computations lemo_native_aqe_observer lemo_native_source_aqe_observer lemo_native_aqe_observer_common lemo_native_aqe_task_plan lemo_physical_compilation lemo_query_write_preparation lemo_catalog_client lemo_catalog_rpc lemo_query_preparation lemo_pg lemo_frontend_runtime lemo_frontend_spark_sql lemo_master lemo_worker lemo_catalog lemo_table lemo_transaction lemo_spark_read_application lemo_query_compilation lemo_materialization_failure lemo_query_read_adapter lemo_query_write_adapter lemo_native_query_analysis)
foreach(foundation lemo_native_state_binding lemo_native_fragment lemo_planning_owner lemo_native_source lemo_sql_configuration lemo_configuration lemo_catalyst_ingress lemo_scheduler_core lemo_rdd lemo_spark_execution lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans lemo_catalyst_optimizer lemo_catalyst_analysis lemo_cluster_client lemo_common lemo_storage_base lemo_transport lemo_query_protocol lemo_query_plan lemo_protocol lemo_plan lemo_duckdb_types lemo_duckdb_semantics lemo_catalyst_duckdb)
  lemo_forbid_dependencies(${foundation} ${lemo_role_targets} lemo_executor)
endforeach()
if(TARGET lemo_planning_heap)
  lemo_forbid_dependencies(lemo_planning_heap ${lemo_role_targets} lemo_executor
    lemo_spark_execution lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans
    lemo_catalyst_optimizer lemo_catalyst_analysis lemo_rdd lemo_duckdb_types lemo_duckdb_semantics)
endif()
lemo_forbid_dependencies(lemo_planning_owner lemo_catalyst lemo_catalyst_expressions
  lemo_catalyst_plans lemo_catalyst_optimizer lemo_catalyst_analysis lemo_spark_execution
  lemo_duckdb_types lemo_duckdb_semantics lemo_rdd)
lemo_forbid_dependencies(lemo_task_backend ${lemo_role_targets} lemo_spark_execution
  lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans lemo_catalyst_optimizer lemo_catalyst_analysis)
lemo_forbid_dependencies(lemo_scheduler_core lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans lemo_spark_execution lemo_duckdb_types lemo_duckdb_semantics)
lemo_forbid_dependencies(lemo_configuration lemo_sql_configuration lemo_rdd lemo_scheduler_core lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans lemo_spark_execution lemo_duckdb_types lemo_duckdb_semantics)
lemo_forbid_dependencies(lemo_sql_configuration lemo_scheduler_core lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans lemo_spark_execution lemo_duckdb_types lemo_duckdb_semantics)
lemo_forbid_dependencies(lemo_rdd lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans
  lemo_spark_execution lemo_duckdb_types lemo_duckdb_semantics)
lemo_forbid_dependencies(lemo_native_fragment lemo_native_planning_headers lemo_native_query_analysis lemo_spark_task lemo_catalyst_duckdb
  lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans lemo_catalyst_analysis lemo_catalyst_optimizer)
lemo_forbid_dependencies(lemo_native_state_binding lemo_native_query_analysis lemo_spark_task lemo_spark_read_application)
lemo_forbid_dependencies(lemo_spark_task lemo_native_query_analysis)
lemo_forbid_dependencies(lemo_duckdb_semantics lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans)
lemo_forbid_dependencies(lemo_catalyst lemo_catalyst_expressions lemo_catalyst_plans lemo_duckdb_types)
lemo_forbid_dependencies(lemo_catalyst_expressions lemo_catalyst_plans lemo_spark_execution)
lemo_forbid_dependencies(lemo_catalyst_plans lemo_catalyst_optimizer lemo_catalyst_analysis lemo_spark_execution)
lemo_forbid_dependencies(lemo_native_query_analysis lemo_pg lemo_frontend_runtime
  lemo_master lemo_worker lemo_catalog lemo_table lemo_transaction lemo_spark_read_application lemo_executor)
lemo_forbid_dependencies(lemo_frontend_runtime lemo_master lemo_worker lemo_catalog lemo_table lemo_transaction lemo_executor lemo_spark_read_application)
lemo_forbid_dependencies(lemo_frontend_duckdb lemo_frontend_runtime lemo_frontend_spark_sql
  lemo_master lemo_worker lemo_catalog lemo_table lemo_transaction lemo_executor lemo_spark_read_application)
lemo_forbid_public_dependencies(lemo_frontend_duckdb lemo_duckdb_types lemo_cluster_client lemo_duckdb_frontend_wire)
lemo_forbid_dependencies(lemo_frontend_spark_sql lemo_frontend_duckdb lemo_frontend_runtime lemo_master lemo_worker
  lemo_catalog lemo_table lemo_transaction lemo_executor lemo_spark_read_application lemo_duckdb_types)
lemo_forbid_dependencies(lemo_result ${lemo_role_targets})
lemo_forbid_dependencies(lemo_native_adaptive_planning ${lemo_role_targets} lemo_executor)

lemo_forbid_dependencies(lemo_worker_client ${lemo_role_targets} lemo_executor)
# Membership/resource authority and metadata codecs cannot link query execution.
lemo_forbid_dependencies(lemo_cluster_membership lemo_master lemo_native_adaptive_planning
  lemo_worker lemo_executor lemo_spark_execution lemo_spark_read_application)
lemo_forbid_dependencies(lemo_master lemo_frontend_runtime lemo_worker lemo_catalog lemo_table lemo_transaction lemo_spark_read_application)
lemo_forbid_dependencies(lemo_worker lemo_frontend_runtime lemo_master lemo_catalog lemo_table lemo_transaction lemo_spark_read_application
  lemo_native_planning_headers lemo_native_query_analysis lemo_spark_execution lemo_spark_task lemo_catalyst_analysis lemo_catalyst_optimizer)
lemo_forbid_dependencies(lemo_catalog lemo_frontend_runtime lemo_master lemo_worker lemo_table lemo_transaction lemo_executor lemo_spark_read_application)
lemo_forbid_dependencies(lemo_transaction lemo_frontend_runtime lemo_master lemo_worker lemo_spark_read_application
  lemo_plan lemo_table lemo_native_query_analysis lemo_spark_execution)

# Adaptive facts, statistics and native candidates must not acquire live role owners.
foreach(adaptive lemo_adaptive_contracts lemo_stage_statistics lemo_native_adaptive_planning)
  lemo_forbid_dependencies(${adaptive} lemo_master_headers lemo_master lemo_worker lemo_executor
    lemo_transport lemo_grpc_wire lemo_spark_execution lemo_spark_task lemo_native_query_analysis
    lemo_physical_compilation lemo_catalog lemo_table lemo_transaction)
endforeach()
lemo_forbid_dependencies(lemo_adaptive_contracts lemo_stage_statistics lemo_native_adaptive_planning lemo_compilation_contracts)
lemo_forbid_dependencies(lemo_stage_statistics lemo_native_adaptive_planning lemo_compilation_contracts)
lemo_forbid_dependencies(lemo_compilation_contracts lemo_adaptive_contracts lemo_stage_statistics lemo_native_adaptive_planning)
lemo_forbid_dependencies(lemo_plan lemo_adaptive_contracts lemo_stage_statistics lemo_native_adaptive_planning)

# Shared compilation contracts and static lowering have no runtime authority.
lemo_forbid_dependencies(lemo_compilation_contracts lemo_master_headers lemo_master lemo_native_adaptive_planning
  lemo_physical_compilation lemo_worker lemo_executor lemo_transport lemo_grpc_wire
  lemo_spark_execution lemo_spark_task lemo_native_query_analysis)
lemo_forbid_dependencies(lemo_physical_compilation lemo_master_headers lemo_master lemo_native_adaptive_planning
  lemo_worker lemo_executor lemo_transport lemo_grpc_wire lemo_spark_execution lemo_spark_task
  lemo_native_query_analysis lemo_catalog lemo_table lemo_transaction)
lemo_forbid_dependencies(lemo_master lemo_physical_compilation)
lemo_forbid_dependencies(lemo_native_adaptive_planning lemo_physical_compilation)
lemo_forbid_dependencies(lemo_plan lemo_compilation_contracts lemo_physical_compilation)
lemo_forbid_public_dependencies(lemo_master lemo_stage_statistics lemo_native_adaptive_planning lemo_physical_compilation)

# Legacy catalog contracts/codecs cannot regain RPC, store or engine dependencies.
lemo_forbid_dependencies(lemo_catalog_model lemo_catalog lemo_catalog_client lemo_catalog_rpc lemo_catalog_wire
  lemo_transport lemo_grpc_wire lemo_executor lemo_storage lemo_iceberg_references)
# Metadata/local file access does not link native scan capabilities or engines.
lemo_forbid_dependencies(lemo_storage_base lemo_file_io_binding lemo_storage lemo_executor lemo_duckdb_types
  lemo_catalog lemo_catalog_client lemo_catalog_rpc lemo_transaction lemo_table lemo_master lemo_worker)
lemo_forbid_dependencies(lemo_executor lemo_file_io_binding lemo_storage)
lemo_forbid_dependencies(lemo_file_io_binding lemo_storage lemo_executor lemo_duckdb_types
  lemo_catalog lemo_catalog_client lemo_catalog_rpc lemo_transaction lemo_table lemo_master lemo_worker)
lemo_forbid_dependencies(lemo_catalog lemo_catalog_client lemo_catalog_rpc lemo_catalog_wire lemo_transport)
lemo_forbid_dependencies(lemo_catalog_client lemo_catalog lemo_catalog_rpc lemo_query_write_preparation
  lemo_master lemo_worker lemo_executor lemo_storage lemo_table)
lemo_forbid_dependencies(lemo_catalog_wire lemo_catalog lemo_catalog_client lemo_catalog_rpc
  lemo_query_write_preparation lemo_master lemo_worker lemo_executor lemo_storage)
lemo_forbid_dependencies(lemo_catalog_rpc lemo_catalog_client lemo_query_write_preparation
  lemo_master lemo_worker lemo_executor lemo_storage lemo_table)
lemo_forbid_dependencies(lemo_iceberg_references lemo_catalog lemo_catalog_client lemo_catalog_rpc
  lemo_plan lemo_table lemo_master lemo_worker lemo_spark_read_application)
lemo_forbid_public_dependencies(lemo_catalog_client lemo_catalog_wire lemo_transport lemo_grpc_wire)
lemo_forbid_public_dependencies(lemo_catalog_rpc lemo_catalog lemo_catalog_wire lemo_transport lemo_grpc_wire)
lemo_forbid_public_dependencies(lemo_iceberg_references lemo_executor lemo_file_io_binding)

# Owned query values do not depend on their protobuf/RPC adapter targets.
lemo_forbid_dependencies(lemo_query_protocol lemo_transport lemo_grpc_wire lemo_query_result_wire)
lemo_forbid_dependencies(lemo_query_plan lemo_transport lemo_grpc_wire lemo_query_plan_wire)
lemo_forbid_dependencies(lemo_endpoint lemo_transport lemo_grpc_wire lemo_task_wire)
lemo_forbid_dependencies(lemo_protocol lemo_transport lemo_grpc_wire lemo_task_wire)
lemo_forbid_dependencies(lemo_cluster_contracts lemo_transport lemo_grpc_wire lemo_task_wire)
lemo_forbid_dependencies(lemo_metadata_model lemo_metadata_client lemo_transport lemo_grpc_wire lemo_task_wire)
# Maintenance composition must never become a lower-level runtime dependency.
lemo_forbid_dependencies(lemo_master lemo_metadata_maintenance)
lemo_forbid_dependencies(lemo_query_read_adapter lemo_metadata_maintenance)
lemo_forbid_dependencies(lemo_query_write_adapter lemo_metadata_maintenance)
lemo_forbid_dependencies(lemo_worker lemo_metadata_maintenance)
lemo_forbid_dependencies(lemo_query_compilation lemo_spark_read_application lemo_query_read_adapter lemo_query_write_adapter
  lemo_materialization_failure lemo_master lemo_worker lemo_catalog lemo_table lemo_transaction)
lemo_forbid_dependencies(lemo_materialization_failure lemo_spark_read_application lemo_query_read_adapter lemo_query_write_adapter
  lemo_query_compilation lemo_master lemo_worker)
foreach(adapter lemo_metrics_completion lemo_planning_request_context lemo_native_job_capture lemo_aqe_shuffle_read
    lemo_spark_read_adapters lemo_spark_read_session lemo_native_rdd_regions
    lemo_native_rdd_graph lemo_aqe_controller_context)
  lemo_forbid_dependencies(${adapter} lemo_spark_read_application lemo_master lemo_worker lemo_query_read_adapter lemo_query_write_adapter)
  lemo_forbid_dependencies(lemo_master ${adapter})
  lemo_forbid_dependencies(lemo_worker ${adapter})
endforeach()
lemo_forbid_dependencies(lemo_native_result_action lemo_spark_read_application lemo_query_read_adapter lemo_query_write_adapter)
lemo_forbid_dependencies(lemo_native_result_stage lemo_spark_read_application lemo_query_read_adapter lemo_query_write_adapter)
lemo_forbid_dependencies(lemo_master lemo_native_result_stage)
lemo_forbid_dependencies(lemo_worker lemo_native_result_stage)
lemo_forbid_dependencies(lemo_master lemo_native_result_action)
lemo_forbid_dependencies(lemo_worker lemo_native_result_action)
lemo_forbid_dependencies(lemo_native_aqe_observer lemo_spark_read_application lemo_native_aqe_replanning
  lemo_native_adaptive_plan lemo_native_adaptive_result lemo_master lemo_worker)
# Observer paths share facts, not graph lowering or one another's state owners.
foreach(observer lemo_native_aqe_observer lemo_native_source_aqe_observer lemo_native_aqe_observer_common lemo_native_aqe_task_plan)
  lemo_forbid_dependencies(${observer} lemo_native_rdd_graph lemo_native_rdd_lowering lemo_native_aqe_replanning
    lemo_native_adaptive_plan lemo_native_adaptive_result lemo_spark_read_application
    lemo_query_read_adapter lemo_query_write_adapter lemo_master lemo_worker)
  lemo_forbid_dependencies(lemo_master ${observer})
  lemo_forbid_dependencies(lemo_worker ${observer})
endforeach()
lemo_forbid_dependencies(lemo_native_rdd_graph lemo_native_aqe_observer lemo_native_source_aqe_observer lemo_native_aqe_observer_common)
lemo_forbid_dependencies(lemo_native_aqe_observer lemo_native_source_aqe_observer)
lemo_forbid_dependencies(lemo_native_source_aqe_observer lemo_native_aqe_observer)
lemo_forbid_dependencies(lemo_native_aqe_observer_common lemo_native_aqe_observer lemo_native_source_aqe_observer)
lemo_forbid_dependencies(lemo_native_aqe_task_plan lemo_native_aqe_observer_common lemo_native_aqe_observer
  lemo_native_source_aqe_observer lemo_spark_task)

lemo_forbid_dependencies(lemo_native_aqe_replanning lemo_spark_read_application
  lemo_native_adaptive_result lemo_master lemo_worker)
lemo_forbid_dependencies(lemo_native_adaptive_plan lemo_spark_read_application lemo_native_aqe_replanning
  lemo_native_adaptive_result lemo_master lemo_worker)
lemo_forbid_dependencies(lemo_native_adaptive_result lemo_spark_read_application lemo_worker lemo_query_read_adapter lemo_query_write_adapter)
lemo_forbid_dependencies(lemo_master lemo_native_aqe_observer lemo_native_aqe_replanning
  lemo_native_adaptive_plan lemo_native_adaptive_result)
lemo_forbid_dependencies(lemo_spark_read_application lemo_worker lemo_query_read_adapter lemo_query_write_adapter lemo_metadata_client lemo_catalog lemo_table lemo_transaction)
lemo_forbid_dependencies(lemo_query_read_adapter lemo_spark_read_application lemo_query_compilation lemo_materialization_failure lemo_master lemo_worker lemo_transaction)
lemo_forbid_dependencies(lemo_query_write_adapter lemo_spark_read_application lemo_query_compilation lemo_materialization_failure lemo_master lemo_worker lemo_transaction)
lemo_forbid_dependencies(lemo_master lemo_query_read_adapter lemo_query_write_adapter)
lemo_forbid_dependencies(lemo_worker lemo_query_read_adapter lemo_query_write_adapter)

# Read acquisition must not acquire durable-write or full-planner dependencies.
lemo_forbid_dependencies(lemo_query_read_adapter lemo_query_write_adapter lemo_native_query_analysis)
lemo_forbid_dependencies(lemo_query_write_adapter lemo_query_read_adapter)
lemo_forbid_dependencies(lemo_query_preparation lemo_query_write_adapter)
# Handoff declarations have no runtime/service implementation dependencies.
lemo_forbid_dependencies(lemo_query_execution_contracts lemo_master_headers lemo_master lemo_worker
  lemo_native_adaptive_planning lemo_stage_statistics lemo_spark_execution lemo_spark_task
  lemo_native_query_analysis lemo_executor lemo_transport lemo_query_read_adapter lemo_query_write_adapter)
lemo_forbid_dependencies(lemo_runtime_filter lemo_master_headers lemo_master)
lemo_forbid_public_dependencies(lemo_query_compilation lemo_master_headers)
lemo_forbid_public_dependencies(lemo_native_read_result_headers lemo_master_headers)
lemo_forbid_public_dependencies(lemo_query_preparation lemo_master_headers)
lemo_forbid_public_dependencies(lemo_query_write_preparation lemo_master_headers)

# Query preparation is consumed by the product, never by the lower-level services it composes.
foreach(owner lemo_master lemo_worker lemo_query_compilation lemo_query_read_adapter lemo_query_write_adapter lemo_spark_read_application)
  lemo_forbid_dependencies(${owner} lemo_query_preparation)
endforeach()
lemo_forbid_public_dependencies(lemo_query_preparation lemo_query_read_adapter lemo_query_write_adapter lemo_query_compilation
  lemo_spark_read_application lemo_master lemo_worker lemo_metadata_client lemo_catalog lemo_transaction)

lemo_forbid_dependencies(lemo_native_read_result_headers lemo_native_rdd_input_headers lemo_native_rdd_column_headers lemo_native_rdd_computation_headers lemo_native_rdd_read_headers lemo_native_rdd_analysis lemo_native_rdd_computations lemo_native_rdd_read_domains lemo_native_source_aqe_observer lemo_native_aqe_observer_common lemo_native_aqe_task_plan lemo_physical_compilation lemo_native_rdd_lowering lemo_native_rdd_graph
  lemo_native_aqe_observer lemo_spark_task lemo_native_adaptive_planning lemo_spark_execution
  lemo_spark_read_session lemo_spark_read_application lemo_master lemo_worker)

# Graph compiler helpers cannot pull in final EP compilation or runtime attachments.
foreach(part lemo_native_rdd_columns lemo_native_rdd_input_headers lemo_native_rdd_column_headers lemo_native_rdd_computation_headers lemo_native_rdd_read_headers lemo_native_rdd_analysis lemo_native_rdd_read_domains lemo_native_rdd_computations)
  lemo_forbid_dependencies(${part} lemo_native_rdd_graph lemo_native_rdd_lowering lemo_native_job_capture
    lemo_physical_compilation lemo_native_aqe_observer lemo_native_source_aqe_observer
    lemo_native_adaptive_plan lemo_native_aqe_replanning lemo_native_adaptive_result
    lemo_query_read_adapter lemo_query_write_adapter lemo_spark_read_application lemo_master lemo_worker)
endforeach()
lemo_forbid_dependencies(lemo_native_rdd_columns lemo_native_rdd_analysis lemo_native_rdd_read_domains lemo_native_rdd_computations)
lemo_forbid_dependencies(lemo_native_rdd_analysis lemo_native_rdd_columns lemo_native_rdd_computations lemo_native_rdd_read_domains)
lemo_forbid_dependencies(lemo_native_rdd_input_headers lemo_native_rdd_column_headers lemo_native_rdd_computation_headers
  lemo_native_rdd_columns lemo_native_rdd_read_headers)
lemo_forbid_dependencies(lemo_native_rdd_read_headers lemo_native_rdd_input_headers lemo_native_rdd_column_headers
  lemo_native_rdd_computation_headers lemo_native_rdd_columns)
lemo_forbid_dependencies(lemo_native_rdd_read_domains lemo_native_rdd_analysis lemo_native_rdd_computations)
lemo_forbid_public_dependencies(lemo_native_rdd_graph lemo_native_rdd_columns lemo_native_rdd_input_headers lemo_native_rdd_column_headers lemo_native_rdd_computation_headers lemo_native_rdd_read_headers lemo_native_rdd_analysis
  lemo_native_rdd_computations lemo_native_rdd_read_domains)

# Lowering is an integration composition, never a dependency of its graph or observer.
foreach(owner lemo_native_rdd_graph lemo_native_rdd_regions lemo_native_aqe_observer lemo_master lemo_worker)
  lemo_forbid_dependencies(${owner} lemo_native_rdd_lowering)
endforeach()
lemo_forbid_dependencies(lemo_native_rdd_lowering lemo_spark_read_application lemo_query_preparation
  lemo_query_read_adapter lemo_query_write_adapter lemo_master lemo_worker)
lemo_forbid_public_dependencies(lemo_native_rdd_lowering lemo_native_rdd_graph lemo_native_aqe_observer
  lemo_spark_task lemo_native_adaptive_planning)

# Write orchestration is composed by application; lower libraries cannot own it.
foreach(owner lemo_master lemo_worker lemo_query_preparation lemo_query_compilation lemo_query_read_adapter lemo_query_write_adapter
    lemo_spark_read_application lemo_transaction lemo_catalog lemo_catalog_client lemo_catalog_rpc)
  lemo_forbid_dependencies(${owner} lemo_query_write_preparation)
endforeach()
lemo_forbid_dependencies(lemo_query_write_preparation lemo_worker lemo_catalog lemo_catalog_rpc)
lemo_forbid_public_dependencies(lemo_query_write_preparation lemo_master lemo_query_preparation lemo_query_read_adapter lemo_query_write_adapter
  lemo_catalog_client lemo_metadata_client lemo_transaction lemo_table lemo_native_adaptive_planning lemo_physical_compilation lemo_transport)

# Public consumers need planning contracts, never a planner or Session implementation.
lemo_forbid_public_dependencies(lemo_query_compilation lemo_physical_compilation lemo_native_adaptive_planning lemo_native_query_analysis)
lemo_forbid_dependencies(lemo_spark_read_application lemo_native_read_environment)
lemo_forbid_dependencies(lemo_query_preparation lemo_native_read_environment)
lemo_forbid_public_dependencies(lemo_native_read_environment lemo_spark_read_application
  lemo_native_read_result_headers lemo_native_planning_headers lemo_rdd lemo_spark_execution lemo_spark_task
  lemo_planning_heap lemo_sql_configuration lemo_native_rdd_graph lemo_native_rdd_lowering
  lemo_native_aqe_observer lemo_native_adaptive_result lemo_master lemo_worker lemo_executor lemo_storage)
lemo_forbid_public_dependencies(lemo_spark_read_application lemo_native_rdd_lowering lemo_native_rdd_graph lemo_physical_compilation lemo_native_adaptive_planning lemo_native_query_analysis lemo_spark_read_session)
lemo_forbid_dependencies(lemo_native_rdd_service_contracts lemo_spark_task lemo_master lemo_worker
  lemo_native_query_analysis lemo_spark_read_session lemo_spark_read_application lemo_executor)
lemo_forbid_public_dependencies(lemo_spark_read_application lemo_master lemo_worker lemo_transaction
  lemo_query_compilation lemo_native_aqe_observer lemo_native_aqe_replanning lemo_native_adaptive_plan lemo_native_adaptive_result
  lemo_metadata_client lemo_catalog lemo_table lemo_result lemo_storage lemo_executor lemo_cluster_client)
lemo_forbid_public_dependencies(lemo_master lemo_worker_client lemo_result lemo_executor)
lemo_forbid_public_dependencies(lemo_worker lemo_native_query_analysis lemo_native_adaptive_planning
  lemo_plan lemo_result lemo_storage lemo_cluster_client)

include(CTest)
set(LEMO_S3_TEST_PYTHON "" CACHE FILEPATH "Pinned Python with grpcio/Protobuf and integration fixtures")
set(LEMO_ICEBERG_FIXTURE "" CACHE PATH "Generated Iceberg integration fixture directory")
if(BUILD_TESTING)
  include(cmake/ModuleTests.cmake)
endif()

include(tests/registration/expression_builders.cmake)
