#pragma once
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/operator/logical_empty_result.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <stdexcept>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <set>

namespace cspark::detail {
struct RowBindingLess {
    bool operator()(const duckdb::ColumnBinding &a,const duckdb::ColumnBinding &b) const {
        if (a.table_index.index!=b.table_index.index) return a.table_index.index<b.table_index.index;
        return a.column_index.GetIndex()<b.column_index.GetIndex();
    }
};
using RowWitnesses=std::set<duckdb::ColumnBinding,RowBindingLess>;
// Preserve a zero-column row bag at materialized boundaries. The payload is
// meaningless; only its one-slot-per-original-row cardinality may be consumed.
inline void retain_row_domains(duckdb::unique_ptr<duckdb::LogicalOperator> &root, duckdb::Binder &binder,
                               RowWitnesses &witnesses) {
    namespace d=duckdb;
    auto &op=*root;
    const bool zero=op.GetColumnBindings().empty();
    for (auto &child : op.children) retain_row_domains(child,binder,witnesses);
    if (zero && op.type==d::LogicalOperatorType::LOGICAL_PROJECTION) {
        op.expressions.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    } else if (zero && op.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        auto &aggregate=op.Cast<d::LogicalAggregate>();
        if (aggregate.groups.empty() && aggregate.expressions.empty() && aggregate.grouping_functions.empty()) {
            // DuckDB RemoveUnusedColumns retains COUNT(*) when all aggregate
            // outputs were pruned. Preserve the original aggregate row domain,
            // then canonicalize its unused payload below like other zero tuples.
            auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(binder.context,
                d::QualifiedName("system","main",d::Identifier("count_star")));
            auto function=entry.functions.GetFunctionByArguments(binder.context,{});
            d::FunctionBinder functions(binder);
            aggregate.expressions.push_back(functions.BindAggregateFunction(std::move(function),{}));
        }
    } else if (zero && op.type==d::LogicalOperatorType::LOGICAL_EXPRESSION_GET) {
        auto &values=op.Cast<d::LogicalExpressionGet>();
        values.expr_types={d::LogicalType::BIGINT};
        for (auto &row : values.expressions)
            row.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    } else if (zero && op.type==d::LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
        auto &empty=op.Cast<d::LogicalEmptyResult>();
        empty.return_types={d::LogicalType::BIGINT};
        empty.bindings={{binder.GenerateTableIndex(),d::ProjectionIndex(0)}};
    } else if (zero && (op.type==d::LogicalOperatorType::LOGICAL_UNION ||
                       op.type==d::LogicalOperatorType::LOGICAL_INTERSECT ||
                       op.type==d::LogicalOperatorType::LOGICAL_EXCEPT)) {
        op.Cast<d::LogicalSetOperation>().column_count=1;
    } else if (zero && op.type==d::LogicalOperatorType::LOGICAL_DISTINCT) {
        auto &distinct=op.Cast<d::LogicalDistinct>();
        if (distinct.distinct_targets.empty() && !op.children.empty()) {
            distinct.distinct_targets.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        }
    }
    op.ResolveOperatorTypes();
    if (op.types.empty()) throw std::invalid_argument("zero-column native row domain is not connected for operator " + op.GetName());
    if (zero) {
        for (const auto &binding : op.GetColumnBindings()) witnesses.insert(binding);
        // An outer join can NULL-extend carrier slots. Canonicalize the
        // zero-tuple payload before downstream set/duplicate comparisons.
        if (op.type!=d::LogicalOperatorType::LOGICAL_PROJECTION &&
            op.type!=d::LogicalOperatorType::LOGICAL_EXPRESSION_GET &&
            op.type!=d::LogicalOperatorType::LOGICAL_EMPTY_RESULT) {
            d::vector<d::unique_ptr<d::Expression>> expressions;
            expressions.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
            auto carrier=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(expressions));
            carrier->children.push_back(std::move(root));carrier->ResolveOperatorTypes();root=std::move(carrier);
            witnesses.insert(root->GetColumnBindings().front());
        }
    }
}
} // namespace cspark::detail
