# Included from the project root; source paths remain root-relative.
lemo_module(lemo_frontend_runtime modules/frontend/postgres/src/pg_adapter.cpp modules/frontend/postgres/src/pg_gateway.cpp)
# The public frontend ABI contains only C values and opaque handles.
target_link_libraries(lemo_frontend_runtime PRIVATE lemo_cluster_client lemo_fingerprint)
if(NOT APPLE)
  target_link_libraries(lemo_frontend_runtime PRIVATE OpenSSL::Crypto)
endif()
target_include_directories(lemo_frontend_runtime PUBLIC modules/frontend/postgres/include)
