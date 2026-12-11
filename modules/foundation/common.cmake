# Included from the project root; source paths remain root-relative.
lemo_module(lemo_common modules/foundation/common/src/query_trace.cpp modules/foundation/common/src/rpc_trace_context.cpp modules/foundation/common/src/statistics.cpp modules/foundation/common/src/async_log.cpp modules/foundation/common/src/schema.cpp modules/foundation/common/src/expression.cpp modules/foundation/common/src/partition_rows.cpp modules/foundation/common/src/integer_series.cpp)
target_link_libraries(lemo_common PUBLIC Threads::Threads lemo_common_headers)
