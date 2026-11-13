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
    std::function<duckdb::unique_ptr<duckdb::SQLStatement>(
        duckdb::Connection &, duckdb::unique_ptr<duckdb::LogicalOperator>)> statement = {};
};
duckdb::unique_ptr<duckdb::SQLStatement> native_create_table_statement(
    duckdb::Connection &connection, const std::string &sql,
    duckdb::unique_ptr<duckdb::LogicalOperator> source, duckdb::vector<duckdb::Identifier> names);
} // namespace cspark
