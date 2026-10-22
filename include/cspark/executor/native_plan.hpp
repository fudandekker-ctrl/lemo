#pragma once

#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
#include <functional>

namespace cspark {
// Worker-local factory: never serialized or retained across task connections.
// Binding must finish before returning; the executor resolves types and transfers
// ownership to ClientContext for optimization and execution.
struct DuckDBPlan {
    std::function<duckdb::unique_ptr<duckdb::LogicalOperator>(duckdb::Connection &)> bind;
};
} // namespace cspark
