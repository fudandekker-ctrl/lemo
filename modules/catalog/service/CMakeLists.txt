cmake_minimum_required(VERSION 3.25)
project(lemo_metadata LANGUAGES C CXX)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
# Separate process/toolchain boundary: the C++17 execution targets do not link Iceberg.
include(../../../cmake/MetadataToolchain.cmake)
include(../../../cmake/DevelopmentLinking.cmake)
include(../../../cmake/ModuleHeaders.cmake)
set(LEMO_METADATA_PREFIX "${LEMO_METADATA_PREFIX}" CACHE PATH "Verified C++23 dependency package")
if(NOT LEMO_METADATA_PREFIX)
  message(FATAL_ERROR "Prepare metadata dependencies through scripts/run_tests.py --environment-only")
endif()
set(LEMO_ARROW_ROOT "${LEMO_METADATA_PREFIX}/arrow/pyarrow" CACHE PATH "Pinned Arrow payload" FORCE)
set(LEMO_ARROW_ROOT "${LEMO_ARROW_ROOT}")
set(Arrow_DIR "${CMAKE_CURRENT_SOURCE_DIR}/arrow-package" CACHE PATH "Pinned Arrow package" FORCE)
set(Parquet_DIR "${CMAKE_CURRENT_SOURCE_DIR}/arrow-package" CACHE PATH "Pinned Parquet package" FORCE)
set(iceberg_DIR "${LEMO_METADATA_PREFIX}/lib/cmake/iceberg" CACHE PATH "Verified Iceberg package" FORCE)
find_package(iceberg CONFIG REQUIRED PATHS "${LEMO_METADATA_PREFIX}/lib/cmake/iceberg" NO_DEFAULT_PATH)
# The pinned upstream export omits ZLIB from the static core interface.
# Match its build-tree dependency without changing library code or compression.
target_link_libraries(iceberg::iceberg_static INTERFACE ZLIB::ZLIB)
add_library(iceberg_sql_catalog_static ALIAS iceberg::iceberg_sql_catalog_static)
add_library(iceberg_bundle_static ALIAS iceberg::iceberg_bundle_static)
set(LEMO_GRPC_PREFIX "${LEMO_METADATA_PREFIX}" CACHE PATH "C++23 gRPC package" FORCE)
find_package(SQLite3 REQUIRED)
find_package(CURL REQUIRED)
add_library(lemo_catalog_management ../metastore/src/catalog_manager.cpp)
target_include_directories(lemo_catalog_management PUBLIC ../metastore/include)
target_link_libraries(lemo_catalog_management PUBLIC SQLite::SQLite3)
target_compile_options(lemo_catalog_management PRIVATE -Wall -Wextra -Wpedantic)
add_library(lemo_iceberg_store ../metastore/src/iceberg/sqlite_store.cpp ../metastore/src/iceberg/view_metadata.cpp)
target_include_directories(lemo_iceberg_store PUBLIC ../metastore/src/iceberg PRIVATE ../metastore/include)
target_link_libraries(lemo_iceberg_store PUBLIC iceberg_sql_catalog_static SQLite::SQLite3)
target_link_libraries(lemo_iceberg_store PUBLIC iceberg::nlohmann_json PRIVATE lemo_metadata_model_headers)
target_compile_options(lemo_iceberg_store PRIVATE -Wall -Wextra -Wpedantic)
enable_testing()
add_executable(iceberg_store_test ../metastore/tests/iceberg_store_test.cpp)
target_link_libraries(iceberg_store_test PRIVATE lemo_iceberg_store)
add_test(NAME iceberg_store COMMAND iceberg_store_test)
# Rebuild these shared foundations with this toolchain. C++ standard library
# objects/exceptions never cross the C++17/C++23 process boundary.
include(../../../cmake/Grpc.cmake)
add_library(metadata_foundations
  ../../foundation/common/src/query_trace.cpp
  ../../foundation/common/src/rpc_trace_context.cpp
  ../../foundation/common/src/async_log.cpp
  ../../foundation/common/src/schema.cpp
  ../model/src/metadata_model.cpp ../metastore/src/metadata_rpc_client.cpp ../metastore/src/metadata_wire.cpp
  ../../foundation/common/src/fingerprint.cpp ../../storage/files/src/immutable_file.cpp
  ../../storage/files/src/hdfs.cpp ../../storage/files/src/hdfs_native_backend.cpp ../../storage/files/src/hdfs_writer.cpp
  ../../foundation/transport/src/endpoint.cpp ../../foundation/transport/src/client.cpp ../../foundation/transport/src/server.cpp ../../foundation/transport/src/rpc_pool.cpp ../../foundation/transport/src/rpc_trace.cpp ../../foundation/transport/src/value_wire.cpp)
target_include_directories(metadata_foundations PUBLIC
  ../../foundation/transport/include ../metastore/include ../../storage/files/include)
find_package(Threads REQUIRED)
target_link_libraries(metadata_foundations PUBLIC lemo_grpc_wire Threads::Threads CURL::libcurl lemo_common_headers lemo_metadata_model_headers)
set(LEMO_HDFSPP_ROOT "" CACHE PATH "Verified libhdfspp built for the metadata toolchain")
set(LEMO_HDFS_WRITER_ROOT "" CACHE PATH "Pinned HDFS extension writer bridge")
if(DEFINED ENV{LEMO_METADATA_HDFSPP_ROOT})
  set(LEMO_HDFSPP_ROOT "$ENV{LEMO_METADATA_HDFSPP_ROOT}" CACHE PATH "Managed metadata libhdfspp SDK" FORCE)
  set(LEMO_HDFS_WRITER_ROOT "$ENV{LEMO_METADATA_HDFS_WRITER_ROOT}" CACHE PATH "Managed metadata native writer" FORCE)
endif()
if(LEMO_HDFSPP_ROOT OR LEMO_HDFS_WRITER_ROOT)
  if(NOT LEMO_HDFSPP_ROOT OR NOT LEMO_HDFS_WRITER_ROOT)
    message(FATAL_ERROR "Native HDFS warehouse requires both libhdfspp and the native writer")
  endif()
  find_package(OpenSSL REQUIRED)
  unset(LEMO_HDFSPP_LIBRARY CACHE)
  find_library(LEMO_HDFSPP_LIBRARY hdfspp_static PATHS "${LEMO_HDFSPP_ROOT}/install/lib" NO_DEFAULT_PATH REQUIRED)
  target_compile_definitions(metadata_foundations PRIVATE LEMO_WITH_HDFSPP=1 LEMO_WITH_HDFS_WRITER=1)
  target_include_directories(metadata_foundations SYSTEM PRIVATE "${LEMO_HDFSPP_ROOT}/install/include" "${LEMO_HDFSPP_ROOT}/boost/include")
  target_link_libraries(metadata_foundations PRIVATE "${LEMO_HDFSPP_LIBRARY}" protobuf::libprotobuf
    OpenSSL::SSL OpenSSL::Crypto "${LEMO_HDFS_WRITER_ROOT}/lib/libhdfs_bridge.a" ${CMAKE_DL_LIBS})
  if(APPLE)
    target_link_libraries(metadata_foundations PRIVATE "-framework Security" "-framework SystemConfiguration" "-framework CoreFoundation" iconv)
  endif()
endif()
add_library(lemo_internal_catalog ../metastore/src/iceberg/provider.cpp ../metastore/src/external_catalog.cpp)
target_link_libraries(lemo_internal_catalog PUBLIC lemo_catalog_management lemo_iceberg_store iceberg_bundle_static metadata_foundations)
add_library(lemo_iceberg_service ../transaction/src/iceberg/service.cpp ../transaction/src/iceberg/warehouse.cpp ../transaction/src/iceberg/validated_files.cpp
  ../transaction/src/iceberg/view_publication.cpp)
target_include_directories(lemo_iceberg_service PUBLIC ../transaction/src/iceberg ../metastore/src/iceberg ../transaction/include)
target_link_libraries(lemo_iceberg_service PUBLIC lemo_internal_catalog iceberg_bundle_static metadata_foundations Threads::Threads)
set(LEMO_HUDI_BRIDGE "${CMAKE_CURRENT_SOURCE_DIR}/../../../.deps/hudi/run" CACHE FILEPATH "Isolated Hudi bridge launcher")
target_compile_definitions(lemo_iceberg_service PRIVATE LEMO_HUDI_BRIDGE="${LEMO_HUDI_BRIDGE}")
add_executable(lemo-metadata src/main.cpp)
target_link_libraries(lemo-metadata PRIVATE lemo_iceberg_service)
add_executable(metadata_fault_worker ../metastore/tests/metadata_fault_worker.cpp)
target_link_libraries(metadata_fault_worker PRIVATE lemo_iceberg_service)
add_executable(metadata_runtime_test ../metastore/tests/metadata_runtime_test.cpp)
target_link_libraries(metadata_runtime_test PRIVATE lemo_iceberg_service)
add_test(NAME metadata_runtime COMMAND metadata_runtime_test $<TARGET_FILE:lemo-metadata>)

# Share layer, ownership and resource metadata with the main test entry point.
include("${CMAKE_CURRENT_SOURCE_DIR}/../../../cmake/TestLabels.cmake")
