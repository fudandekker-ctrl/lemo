# Included from the project root; source paths remain root-relative.
lemo_module(lemo_storage_base modules/storage/files/src/file_io.cpp modules/storage/files/src/uri.cpp modules/storage/files/src/immutable_file.cpp
  modules/storage/files/src/s3_write.cpp modules/storage/files/src/hdfs.cpp)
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
