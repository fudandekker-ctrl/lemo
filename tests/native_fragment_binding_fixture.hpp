#pragma once
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/parser/sql_statement.hpp>
#include <stdexcept>

namespace lemo::test {
// Bind one fixed task body for fragment and transport contract fixtures.
// Exact pre-optimization metadata fixtures may opt out of Optimize; ordinary
// callers retain the default optimizer path and its qualification checks.
inline NativeLogicalPlan bind_fragment(duckdb::Connection &connection,
        duckdb::unique_ptr<duckdb::SQLStatement> statement, bool optimize = true) {
    if (!statement || statement->type != duckdb::StatementType::SELECT_STATEMENT)
        throw std::invalid_argument("fragment fixture accepts SELECT only");
    NativeLogicalPlan result;
    result.binding_environment = capture_native_binding_environment(connection);
    connection.context->RunFunctionInTransaction([&] {
        duckdb::Planner planner(*connection.context);
        planner.CreatePlan(std::move(statement));
        if (!planner.properties.bound_all_parameters || !planner.plan)
            throw std::invalid_argument("fragment fixture has unresolved parameters");
        if (optimize) planner.Optimize();
        planner.plan->ResolveOperatorTypes();
        result.names = std::move(planner.names);
        result.types = std::move(planner.types);
        result.root = std::move(planner.plan);
    });
    validate_native_binding_environment(connection, result.binding_environment);
    return result;
}
} // namespace lemo::test
