# Included from the project root; source paths remain root-relative.
lemo_module(lemo_fingerprint modules/foundation/common/src/fingerprint.cpp modules/foundation/common/src/message_key.cpp)
target_link_libraries(lemo_fingerprint PUBLIC lemo_common_headers)
if(NOT APPLE)
  find_package(OpenSSL REQUIRED COMPONENTS Crypto)
  target_link_libraries(lemo_fingerprint PRIVATE OpenSSL::Crypto)
endif()
