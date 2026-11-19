#pragma once
#include "../../src/native_planning/physical_closed.hpp"
#include <duckdb/parser/parser.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>

namespace cspark::test {
inline void verify_scalar_boundary_contracts() {
    namespace d = duckdb;
    d::DuckDB database(nullptr); d::Connection connection(database);
    register_native_fragment_source(connection,{1,"scalar-boundary-left",{"k","v"},{d::LogicalType::BIGINT,d::LogicalType::BIGINT}});
    register_native_fragment_source(connection,{2,"scalar-boundary-right",{"k","v"},{d::LogicalType::BIGINT,d::LogicalType::BIGINT}});
    const auto left = native_source_function(1) + "()";
    const auto right = native_source_function(2) + "()";
    size_t inline_dependencies = 0;
    enum class GuardChange { None, CountThreshold, FunctionDefinition };
    const auto inspect = [&](const std::string &sql, bool enabled, GuardChange change = GuardChange::None) {
        d::Parser parser(*connection.context); parser.ParseQuery(sql);
        auto plan = plan_native_query(connection,std::move(parser.statements[0]));
        if (change != GuardChange::None) {
            bool changed = false;
            const auto visit = [&](const auto &self,d::LogicalOperator &node) -> void {
                for (auto &expression : node.expressions) if (expression->GetExpressionClass() == d::ExpressionClass::BOUND_CASE) {
                    auto &choice = expression->Cast<d::BoundCaseExpression>();
                    if (choice.CaseChecks().size() == 1 && d::BoundComparisonExpression::IsComparison(*choice.CaseChecks()[0].when_expr)) {
                        auto &comparison = choice.CaseChecksMutable()[0].when_expr->Cast<d::BoundFunctionExpression>();
                        if (change == GuardChange::CountThreshold) {
                            d::BoundComparisonExpression::RightMutable(comparison) =
                                d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0));
                        } else {
                            auto &guard = choice.CaseChecksMutable()[0].then_expr->Cast<d::BoundFunctionExpression>();
                            auto &function = guard.FunctionMutable();
                            function.SetDefinition(d::make_shared_ptr<d::ScalarFunction>(*function.GetDefinition()));
                        }
                        changed = true;
                    }
                }
                for (auto &child : node.children) self(self,*child);
            };
            visit(visit,*plan.root);
            if (!changed) throw std::runtime_error("scalar guard forgery fixture did not locate its CASE");
        }
        const auto demands = native_query_detail::evaluation_demands(*plan.root);
        const d::vector<d::ColumnBinding> outputs;
        native_physical::ClosedBuildContext context{connection,3,enabled,demands,outputs,{},{},{},{},{},{}};
        const auto selection = native_physical::ClosedRegionBuilder(std::move(context)).separable_scalar_ancestors(*plan.root);
        inline_dependencies = selection.inline_dependencies.size();
        return !selection.ordinary.empty();
    };
    const auto scalar = "(SELECT v FROM " + right + " WHERE k=1)";
    const auto ordinary = "SELECT k,sum(v::DOUBLE) FROM " + left + " WHERE k=" + scalar + " GROUP BY k";
    if (!inspect(ordinary, true)) throw std::runtime_error("native scalar guard lost its positive proof");
    const auto grouped_scalar = "(SELECT AVG(v) FROM " + right + " WHERE k=1 GROUP BY k)";
    const auto ranked = "SELECT k, RANK() OVER (ORDER BY AVG(v)) FROM " + left +
        " GROUP BY k HAVING AVG(v) > " + grouped_scalar;
    if (!inspect(ranked, true)) throw std::runtime_error("ranked grouped scalar guard lost its positive proof");
    const auto scaled_ranked = "SELECT k, RANK() OVER (ORDER BY AVG(v)) FROM " + left +
        " GROUP BY k HAVING AVG(v) > 0.9 * " + grouped_scalar;
    if (!inspect(scaled_ranked, true))
        throw std::runtime_error("scaled grouped scalar guard lost its positive proof");
    const auto values = "VALUES ((SELECT max(v) FROM " + left + ")), (" + scalar + "), (NULL::BIGINT)";
    if (!inspect(values, true))
        throw std::runtime_error("VALUES scalar inputs lost their separate evaluation domains");
    if (inspect(ordinary, false)) throw std::runtime_error("scalar separation ignored opt-out");
    if (inspect(ordinary, true, GuardChange::CountThreshold))
        throw std::runtime_error("scalar separation accepted a changed count threshold");
    if (inspect(ordinary, true, GuardChange::FunctionDefinition))
        throw std::runtime_error("scalar separation accepted a foreign guard definition");
    for (const auto &sql : {
        "SELECT CAST(v AS TINYINT) FROM " + left + " WHERE k=" + scalar,
        "SELECT CAST(sum(v::DOUBLE) AS DECIMAL(1,0)) FROM " + left + " WHERE k=" + scalar
    }) if (!inspect(sql,true)) throw std::runtime_error("complete expression owner was rejected: " + sql);
    const auto deferred = "SELECT k FROM " + left + " WHERE k=" + scalar + " AND CAST(v AS DECIMAL(1,0))>0";
    if (!inspect(deferred,true) || !inline_dependencies)
        throw std::runtime_error("possibly skipped checked input lost its native-inline requirement");
    const auto checked_key = "SELECT a.k FROM (SELECT k,CAST(v AS TINYINT) AS x FROM " + left +
        " WHERE k=" + scalar + ") a JOIN " + right + " b ON a.x=b.v";
    if (inspect(checked_key,true) && !inline_dependencies)
        throw std::runtime_error("checked routing expression was admitted without a native-inline requirement");
    for (const auto &sql : {
        "SELECT CASE WHEN k=1 THEN " + scalar + " ELSE 0 END FROM " + left,

        "SELECT random(),k FROM " + left + " WHERE k=" + scalar,
        "SELECT list(k) FROM " + left + " WHERE k=" + scalar,
        "SELECT (SELECT v FROM " + right + " r WHERE r.k=l.k) FROM " + left + " l",
        "SELECT k FROM " + left + " WHERE k=(SELECT v FROM " + right + " WHERE k=1 LIMIT 1)",
        "SELECT k FROM " + left + " WHERE k=" + scalar + " UNION ALL SELECT k FROM " + left + " LIMIT 1"
    }) if (inspect(sql,true)) throw std::runtime_error("unsafe scalar boundary was admitted: " + sql);
}
} // namespace cspark::test
