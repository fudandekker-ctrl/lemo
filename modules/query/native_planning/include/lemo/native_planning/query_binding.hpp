#pragma once
#include <duckdb/common/unique_ptr.hpp>
#include <functional>
namespace duckdb { class Connection; class SQLStatement; class LogicalOperator; class Binder; }
namespace lemo {
struct NativeLogicalPlan;
// Optional query-local semantic preparation runs after binding, before optimization,
// with the same Binder identity allocator. Empty preserves the fragment-only path.
NativeLogicalPlan plan_native_query(duckdb::Connection &connection,
    duckdb::unique_ptr<duckdb::SQLStatement> statement,
    const std::function<void(duckdb::unique_ptr<duckdb::LogicalOperator> &, duckdb::Binder &)> &prepare = {});
} // namespace lemo
