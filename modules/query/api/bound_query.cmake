# Included from the project root; source paths remain root-relative.
lemo_module(lemo_query_plan modules/query/plan/src/source_binding.cpp modules/query/plan/src/native_query.cpp modules/query/plan/src/statement.cpp
  modules/query/plan/src/native_values.cpp modules/query/plan/src/native_analysis.cpp)
target_link_libraries(lemo_query_plan PUBLIC lemo_query_protocol lemo_storage_headers)
target_include_directories(lemo_query_plan PUBLIC modules/query/plan/include)

# Encoding belongs to the transport adapter, not the owned query model.
lemo_module(lemo_query_plan_wire modules/query/plan/src/query_wire.cpp)
target_link_libraries(lemo_query_plan_wire PUBLIC lemo_query_plan lemo_transport)
