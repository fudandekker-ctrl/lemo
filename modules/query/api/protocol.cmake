# Plain query contracts and their optional protobuf boundary have separate owners.
lemo_module(lemo_query_protocol
  modules/query/api/protocol/src/read_context.cpp modules/query/api/protocol/src/write_result.cpp)
target_link_libraries(lemo_query_protocol PUBLIC lemo_common)
target_include_directories(lemo_query_protocol PUBLIC modules/query/api/protocol/include)
lemo_module(lemo_query_result_wire modules/query/api/protocol/src/result_wire.cpp)
target_link_libraries(lemo_query_result_wire PUBLIC lemo_query_protocol lemo_transport)
