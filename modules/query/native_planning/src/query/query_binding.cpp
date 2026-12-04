#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/query_binding.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/common/startup_trace.hpp"
#include "fragment_validation.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/parser/sql_statement.hpp>
#include <stdexcept>
#include <utility>

namespace lemo {
namespace d = duckdb;
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}
} // namespace
NativeLogicalPlan plan_native_query(d::Connection &connection, d::unique_ptr<d::SQLStatement> statement,
    const std::function<void(d::unique_ptr<d::LogicalOperator> &, d::Binder &)> &prepare) {
    native_fragment_detail::require_engine_version();

    require(statement && statement->type == d::StatementType::SELECT_STATEMENT,
        "native planning first slice accepts SELECT only");
    NativeLogicalPlan result;
    result.binding_environment=capture_native_binding_environment(connection);
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);
        { StartupTrace timing("master","native.binder"); planner.CreatePlan(std::move(statement)); }

        require(planner.properties.bound_all_parameters && planner.plan, "native query has unresolved parameters");
        if (prepare) {
            prepare(planner.plan, *planner.binder);
            planner.plan->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection.context, planner.plan);
        }
        { StartupTrace timing("master","native.optimizer"); planner.Optimize(); }
        { StartupTrace timing("master","native.resolve_types"); planner.plan->ResolveOperatorTypes(); }
        { StartupTrace timing("master","native.fragment_validate"); native_fragment_detail::validate_planned_fragment(*planner.plan); }
        result.names = std::move(planner.names); result.types = std::move(planner.types);
        result.root = std::move(planner.plan);
    });
    validate_native_binding_environment(connection,result.binding_environment);
    return result;
}
} // namespace lemo
