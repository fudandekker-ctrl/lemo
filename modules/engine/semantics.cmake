# Included from the project root; source paths remain root-relative.
lemo_module(lemo_duckdb_semantics modules/engine/duckdb/src/lambda.cpp modules/engine/duckdb/src/local_relation_data.cpp modules/engine/duckdb/src/expression_definition.cpp modules/engine/duckdb/src/semantic.cpp modules/engine/duckdb/src/array_item.cpp modules/engine/duckdb/src/order.cpp modules/engine/duckdb/src/grouping.cpp)
target_link_libraries(lemo_duckdb_semantics PUBLIC lemo_duckdb_types)
