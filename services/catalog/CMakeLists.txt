cmake_minimum_required(VERSION 3.25)
project(cspark_metadata LANGUAGES C CXX)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
# Separate process/toolchain boundary: the C++17 execution targets do not link Iceberg.
include(../../cmake/MetadataToolchain.cmake)
include(../../cmake/DevelopmentLinking.cmake)
set(CSPARK_METADATA_PREFIX "" CACHE PATH "Verified C++23 dependency package")
if(NOT CSPARK_METADATA_PREFIX)
  message(FATAL_ERROR "Prepare metadata dependencies through scripts/run_tests.py --environment-only")
endif()
set(CSPARK_ARROW_ROOT "${CSPARK_METADATA_PREFIX}/arrow/pyarrow" CACHE PATH "Pinned Arrow payload" FORCE)
set(Arrow_DIR "${CMAKE_CURRENT_SOURCE_DIR}/arrow-package" CACHE PATH "Pinned Arrow package" FORCE)
set(Parquet_DIR "${CMAKE_CURRENT_SOURCE_DIR}/arrow-package" CACHE PATH "Pinned Parquet package" FORCE)
set(iceberg_DIR "${CSPARK_METADATA_PREFIX}/lib/cmake/iceberg" CACHE PATH "Verified Iceberg package" FORCE)
find_package(iceberg CONFIG REQUIRED PATHS "${CSPARK_METADATA_PREFIX}/lib/cmake/iceberg" NO_DEFAULT_PATH)
# The pinned upstream export omits ZLIB from the static core interface.
# Match its build-tree dependency without changing library code or compression.
target_link_libraries(iceberg::iceberg_static INTERFACE ZLIB::ZLIB)
add_library(iceberg_sql_catalog_static ALIAS iceberg::iceberg_sql_catalog_static)
add_library(iceberg_bundle_static ALIAS iceberg::iceberg_bundle_static)
set(CSPARK_GRPC_PREFIX "${CSPARK_METADATA_PREFIX}" CACHE PATH "C++23 gRPC package" FORCE)
find_package(SQLite3 REQUIRED)
find_package(CURL REQUIRED)
add_library(cspark_catalog_management ../../src/catalog/catalog_manager.cpp)
target_link_libraries(cspark_catalog_management PUBLIC SQLite::SQLite3)
target_compile_options(cspark_catalog_management PRIVATE -Wall -Wextra -Wpedantic)
add_library(cspark_iceberg_store ../../src/catalog/iceberg/sqlite_store.cpp)
target_include_directories(cspark_iceberg_store PUBLIC ../../src/catalog/iceberg PRIVATE ../../include)
target_link_libraries(cspark_iceberg_store PUBLIC iceberg_sql_catalog_static SQLite::SQLite3)
target_compile_options(cspark_iceberg_store PRIVATE -Wall -Wextra -Wpedantic)
enable_testing()
add_executable(iceberg_store_test ../../tests/catalog/iceberg_store_test.cpp)
target_link_libraries(iceberg_store_test PRIVATE cspark_iceberg_store)
add_test(NAME iceberg_store COMMAND iceberg_store_test)
# Rebuild these shared foundations with this toolchain. C++ standard library
# objects/exceptions never cross the C++17/C++23 process boundary.
include(../../cmake/Grpc.cmake)
add_library(metadata_foundations
  ../../src/common/async_log.cpp
  ../../src/common/schema.cpp
  ../../src/catalog/metadata_client.cpp ../../src/catalog/metadata_rpc_client.cpp ../../src/catalog/metadata_wire.cpp
  ../../src/storage/fingerprint.cpp ../../src/storage/immutable_file.cpp
  ../../src/storage/hdfs.cpp
  ../../src/transport/endpoint.cpp ../../src/transport/client.cpp ../../src/transport/server.cpp ../../src/transport/rpc_pool.cpp ../../src/transport/rpc_trace.cpp ../../src/transport/value_wire.cpp)
target_include_directories(metadata_foundations PUBLIC ../../include)
find_package(Threads REQUIRED)
target_link_libraries(metadata_foundations PUBLIC cspark_grpc_wire Threads::Threads CURL::libcurl)
add_library(cspark_internal_catalog ../../src/catalog/iceberg/provider.cpp ../../src/catalog/external_catalog.cpp)
target_link_libraries(cspark_internal_catalog PUBLIC cspark_catalog_management cspark_iceberg_store iceberg_bundle_static metadata_foundations)
add_library(cspark_iceberg_service ../../src/transaction/iceberg/service.cpp ../../src/transaction/iceberg/warehouse.cpp ../../src/transaction/iceberg/validated_files.cpp)
target_include_directories(cspark_iceberg_service PUBLIC ../../src/transaction/iceberg ../../src/catalog/iceberg ../../include)
target_link_libraries(cspark_iceberg_service PUBLIC cspark_internal_catalog iceberg_bundle_static metadata_foundations Threads::Threads)
set(CSPARK_HUDI_BRIDGE "${CMAKE_CURRENT_SOURCE_DIR}/../../.deps/hudi/run" CACHE FILEPATH "Isolated Hudi bridge launcher")
target_compile_definitions(cspark_iceberg_service PRIVATE CSPARK_HUDI_BRIDGE="${CSPARK_HUDI_BRIDGE}")
add_executable(cspark-metadata main.cpp)
target_link_libraries(cspark-metadata PRIVATE cspark_iceberg_service)
add_executable(metadata_fault_worker ../../tests/catalog/metadata_fault_worker.cpp)
target_link_libraries(metadata_fault_worker PRIVATE cspark_iceberg_service)
add_executable(metadata_runtime_test ../../tests/catalog/metadata_runtime_test.cpp)
target_link_libraries(metadata_runtime_test PRIVATE cspark_iceberg_service)
add_test(NAME metadata_runtime COMMAND metadata_runtime_test $<TARGET_FILE:cspark-metadata>)

# Share layer, ownership and resource metadata with the main test entry point.
include("${CMAKE_CURRENT_SOURCE_DIR}/../../cmake/TestLabels.cmake")
