# Included from the project root; source paths remain root-relative.
lemo_module(lemo_result modules/query/result/src/cursor.cpp)
target_link_libraries(lemo_result PUBLIC lemo_executor lemo_protocol PRIVATE lemo_query_result_wire lemo_transport)
target_include_directories(lemo_result PUBLIC modules/query/result/include)
