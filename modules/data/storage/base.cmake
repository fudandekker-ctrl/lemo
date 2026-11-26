# Included from the project root; source paths remain root-relative.
lemo_module(lemo_storage_base modules/data/storage/src/uri.cpp modules/data/storage/src/immutable_file.cpp
  modules/data/storage/src/s3_write.cpp modules/data/storage/src/hdfs.cpp)
target_link_libraries(lemo_storage_base PUBLIC lemo_fingerprint PRIVATE CURL::libcurl)
if(NOT APPLE)
  find_package(OpenSSL REQUIRED COMPONENTS Crypto)
  target_link_libraries(lemo_storage_base PRIVATE OpenSSL::Crypto)
endif()
target_include_directories(lemo_storage_base PUBLIC modules/data/storage/include)
