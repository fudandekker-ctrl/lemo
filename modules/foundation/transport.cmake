# Included from the project root; source paths remain root-relative.
lemo_module(lemo_endpoint modules/foundation/transport/src/endpoint.cpp)
target_link_libraries(lemo_endpoint PUBLIC lemo_common)
target_include_directories(lemo_endpoint PUBLIC modules/foundation/transport/include)

lemo_module(lemo_transport modules/foundation/transport/src/client.cpp modules/foundation/transport/src/server.cpp modules/foundation/transport/src/rpc_pool.cpp modules/foundation/transport/src/rpc_trace.cpp modules/foundation/transport/src/value_wire.cpp)
target_link_libraries(lemo_transport PUBLIC lemo_endpoint lemo_common Threads::Threads lemo_grpc_wire PRIVATE lemo_fingerprint)
target_include_directories(lemo_transport PUBLIC modules/foundation/transport/include)
