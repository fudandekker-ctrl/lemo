# Included from the project root; source paths remain root-relative.
lemo_module(lemo_storage_base modules/storage/files/src/file_io.cpp modules/storage/files/src/uri.cpp modules/storage/files/src/immutable_file.cpp
  modules/storage/files/src/s3_write.cpp modules/storage/files/src/hdfs.cpp
  modules/storage/files/src/hdfs_native_backend.cpp modules/storage/files/src/hdfs_writer.cpp)
target_link_libraries(lemo_storage_base PUBLIC lemo_fingerprint PRIVATE CURL::libcurl)
if(NOT APPLE)
  find_package(OpenSSL REQUIRED COMPONENTS Crypto)
  target_link_libraries(lemo_storage_base PRIVATE OpenSSL::Crypto)
endif()
target_include_directories(lemo_storage_base PUBLIC modules/storage/files/include)

# Narrow native scan binding: only virtual capability dispatch and LocalFileIO's
# existing no-op case. Concrete S3/HDFS setup remains in lemo_storage.
lemo_module(lemo_file_io_binding modules/storage/files/src/file_io_binding.cpp)
target_link_libraries(lemo_file_io_binding PUBLIC lemo_storage_base)

# Pure native HDFS byte I/O is also consumed by the metadata role.
set(LEMO_HDFS_WRITER_ROOT "" CACHE PATH "Pinned HDFS extension writer bridge")
if(LEMO_HDFS_WRITER_ROOT)
  target_compile_definitions(lemo_storage_base PRIVATE LEMO_WITH_HDFS_WRITER=1)
  target_link_libraries(lemo_storage_base PRIVATE "${LEMO_HDFS_WRITER_ROOT}/lib/libhdfs_bridge.a" ${CMAKE_DL_LIBS})
  if(APPLE)
    target_link_libraries(lemo_storage_base PRIVATE "-framework Security" "-framework SystemConfiguration" "-framework CoreFoundation" iconv)
  endif()
endif()
set(LEMO_HDFSPP_ROOT "" CACHE PATH "Optional verified Hadoop 3.4.2 C++ SDK")
if(LEMO_HDFSPP_ROOT)
  unset(LEMO_HDFSPP_LIBRARY CACHE)
  find_library(LEMO_HDFSPP_LIBRARY hdfspp_static PATHS "${LEMO_HDFSPP_ROOT}/install/lib" NO_DEFAULT_PATH REQUIRED)
  find_package(OpenSSL REQUIRED)
  target_include_directories(lemo_storage_base SYSTEM PRIVATE "${LEMO_HDFSPP_ROOT}/install/include" "${LEMO_HDFSPP_ROOT}/boost/include")
  target_compile_definitions(lemo_storage_base PRIVATE LEMO_WITH_HDFSPP=1)
  target_link_libraries(lemo_storage_base PRIVATE "${LEMO_HDFSPP_LIBRARY}" protobuf::libprotobuf OpenSSL::SSL OpenSSL::Crypto Threads::Threads)
endif()
