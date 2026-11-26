# Included from the project root; source paths remain root-relative.
lemo_module(lemo_fingerprint modules/data/storage/src/fingerprint.cpp)
if(NOT APPLE)
  find_package(OpenSSL REQUIRED COMPONENTS Crypto)
  target_link_libraries(lemo_fingerprint PRIVATE OpenSSL::Crypto)
endif()
