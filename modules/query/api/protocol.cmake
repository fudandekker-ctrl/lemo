# Included from the project root; source paths remain root-relative.
lemo_module(lemo_query_protocol
  modules/distributed/protocol/src/result_wire.cpp modules/distributed/protocol/src/read_context.cpp modules/distributed/protocol/src/write_result.cpp)
target_link_libraries(lemo_query_protocol PUBLIC lemo_common PRIVATE lemo_transport)
target_include_directories(lemo_query_protocol PUBLIC modules/distributed/protocol/include)
