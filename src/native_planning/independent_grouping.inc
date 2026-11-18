// SPDX-License-Identifier: MIT
/*
Copyright 2018-2026 Stichting DuckDB Foundation

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
*/
// Explicit branch expansion adapted from DuckDB v2.0.0
// src/optimizer/grouping_sets_optimizer.cpp (DuckDB Foundation).
// Retain input staging, binding replacement, NULLs and set occurrences;
// select independent branches rather than a node-local state cascade.
namespace independent_grouping {
using namespace duckdb;
using duckdb::Expression;
using duckdb::unique_ptr;
using duckdb::vector;
class IndependentGroupingSets final : public LogicalOperatorVisitor {
public:
    explicit IndependentGroupingSets(Optimizer &value) : optimizer(value) {}
    void VisitOperator(unique_ptr<LogicalOperator> &op) override {
        LogicalOperatorVisitor::VisitOperator(op);
        if (op->type == LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY)
            expand(op);
    }
private:
    bool expand(unique_ptr<LogicalOperator> &op);
    unique_ptr<Expression> VisitReplace(BoundColumnRefExpression &expr, unique_ptr<Expression> *) override {
        auto found = replacement_map.find(expr.Binding());
        if (found != replacement_map.end()) expr.BindingMutable() = found->second;
        return nullptr;
    }
    Optimizer &optimizer;
    column_binding_map_t<ColumnBinding> replacement_map;
};
static int64_t GetGroupingValue(const GroupingSet &grouping_set,
                                const unsafe_vector<ProjectionIndex> &grouping_function) {
    int64_t grouping_value = 0;
    for (idx_t i = 0; i < grouping_function.size(); i++) {
        if (grouping_set.find(grouping_function[i]) == grouping_set.end()) {
            // we do not group on this column in this grouping set
            grouping_value += 1LL << (grouping_function.size() - (i + 1));
        }
    }
    return grouping_value;
}

bool IndependentGroupingSets::expand(unique_ptr<LogicalOperator> &op) {
    auto &aggr = op->Cast<LogicalAggregate>();
    if (aggr.grouping_sets.empty() || aggr.grouping_sets.size() > 1024) return false;
    if (aggr.grouping_sets.size() == 1 && aggr.grouping_functions.empty() &&
        aggr.grouping_sets.front().size() == aggr.groups.size()) {
        bool ordinary = true;
        for (idx_t i = 0; i < aggr.groups.size(); ++i)
            ordinary = ordinary && aggr.grouping_sets.front().count(ProjectionIndex(i));
        if (ordinary) return false;
    }
    const idx_t group_count = aggr.groups.size();
    const idx_t aggregate_count = aggr.expressions.size();
    const bool rewrite_distinct = !optimizer.OptimizerDisabled(OptimizerType::DISTINCT_AGGREGATE_REWRITE) &&
        std::any_of(aggr.expressions.begin(), aggr.expressions.end(), [](const auto &expression) {
            return expression->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE &&
                expression->template Cast<BoundAggregateExpression>().IsDistinct();
        });

    AggregateRewriteHelper::StageVolatileAggregateInputs(optimizer, aggr, op->children[0]);

    op->children[0]->ResolveOperatorTypes();
    auto input_types = op->children[0]->types;
    auto input_names = AggregateRewriteHelper::GenerateColumnNames("__grouping_sets_input", input_types.size());
    auto input_bindings = op->children[0]->GetColumnBindings();
    const auto cte_index = optimizer.binder.GenerateTableIndex();

    vector<unique_ptr<LogicalOperator>> branches(aggr.grouping_sets.size());
    for (idx_t grouping_set_idx = 0; grouping_set_idx < aggr.grouping_sets.size(); grouping_set_idx++) {
        auto &grouping_set = aggr.grouping_sets[grouping_set_idx];

        column_binding_map_t<ColumnBinding> input_replacements;
        auto branch_child = AggregateRewriteHelper::CreateCTERef(optimizer, cte_index, input_types, input_names,
                                                                 input_bindings, input_replacements);

        map<ProjectionIndex, idx_t> group_positions;
        vector<unique_ptr<Expression>> branch_groups;
        branch_groups.reserve(grouping_set.size());
        for (auto &group_idx : grouping_set) {
            group_positions[group_idx] = branch_groups.size();
            branch_groups.push_back(AggregateRewriteHelper::CopyAndRebind(*aggr.groups[group_idx], input_replacements));
        }

        vector<unique_ptr<Expression>> branch_aggregates;
        branch_aggregates.reserve(aggregate_count);
        for (auto &expr : aggr.expressions) {
            branch_aggregates.push_back(AggregateRewriteHelper::CopyAndRebind(*expr, input_replacements));
        }

        auto branch_group_index = optimizer.binder.GenerateTableIndex();
        auto branch_aggregate_index = optimizer.binder.GenerateTableIndex();
        auto branch_aggregate =
            make_uniq<LogicalAggregate>(branch_group_index, branch_aggregate_index, std::move(branch_aggregates));
        branch_aggregate->groups = std::move(branch_groups);
        branch_aggregate->children.push_back(std::move(branch_child));
        if (aggr.has_estimated_cardinality) {
            branch_aggregate->SetEstimatedCardinality(aggr.estimated_cardinality);
        }

        vector<unique_ptr<Expression>> projection_expressions;
        projection_expressions.reserve(group_count + aggregate_count + aggr.grouping_functions.size());
        for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
            auto &group_type = aggr.groups[group_idx]->GetReturnType();
            auto entry = group_positions.find(ProjectionIndex(group_idx));
            if (entry == group_positions.end()) {
                projection_expressions.push_back(make_uniq<BoundConstantExpression>(Value(group_type)));
            } else {
                projection_expressions.push_back(make_uniq<BoundColumnRefExpression>(
                    group_type, ColumnBinding(branch_group_index, ProjectionIndex(entry->second))));
            }
        }
        for (idx_t aggregate_idx = 0; aggregate_idx < aggregate_count; aggregate_idx++) {
            projection_expressions.push_back(make_uniq<BoundColumnRefExpression>(
                aggr.expressions[aggregate_idx]->GetReturnType(),
                ColumnBinding(branch_aggregate_index, ProjectionIndex(aggregate_idx))));
        }
        for (auto &grouping_function : aggr.grouping_functions) {
            projection_expressions.push_back(
                make_uniq<BoundConstantExpression>(Value::BIGINT(GetGroupingValue(grouping_set, grouping_function))));
        }

        unique_ptr<LogicalOperator> projection =
            make_uniq<LogicalProjection>(optimizer.binder.GenerateTableIndex(), std::move(projection_expressions));
        projection->children.push_back(std::move(branch_aggregate));
        if (rewrite_distinct) {
            // The kernel pass ran before this branch existed. Visit its
            // projection as well so the rewriter can update output bindings.
            MultiStageAggregateRewriter rewrite(optimizer, AggregateRewritePolicy::UNCONDITIONAL, true);
            rewrite.VisitOperator(projection);
        }
        branches[grouping_set_idx] = std::move(projection);
    }

    const idx_t column_count = group_count + aggregate_count + aggr.grouping_functions.size();
    const auto union_index = optimizer.binder.GenerateTableIndex();
    unique_ptr<LogicalOperator> result = make_uniq<LogicalSetOperation>(union_index, column_count, std::move(branches),
                                                                        LogicalOperatorType::LOGICAL_UNION, true);
    if (aggr.has_estimated_cardinality) {
        result->SetEstimatedCardinality(aggr.estimated_cardinality);
    }

    auto cte_name = Identifier(StringUtil::Format("__grouping_sets_input_cte_%llu", cte_index.index));
    auto input = LogicalProjection::CreateIdentity(optimizer.binder.GenerateTableIndex(), std::move(op->children[0]));
    result = make_uniq<LogicalMaterializedCTE>(std::move(cte_name), cte_index, input_types.size(), std::move(input),
                                               std::move(result), CTEMaterialize::CTE_MATERIALIZE_DEFAULT);
    if (aggr.has_estimated_cardinality) {
        result->SetEstimatedCardinality(aggr.estimated_cardinality);
    }

    for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
        replacement_map[ColumnBinding(aggr.group_index, ProjectionIndex(group_idx))] =
            ColumnBinding(union_index, ProjectionIndex(group_idx));
    }
    for (idx_t aggregate_idx = 0; aggregate_idx < aggregate_count; aggregate_idx++) {
        replacement_map[ColumnBinding(aggr.aggregate_index, ProjectionIndex(aggregate_idx))] =
            ColumnBinding(union_index, ProjectionIndex(group_count + aggregate_idx));
    }
    for (idx_t grouping_idx = 0; grouping_idx < aggr.grouping_functions.size(); grouping_idx++) {
        replacement_map[ColumnBinding(aggr.groupings_index, ProjectionIndex(grouping_idx))] =
            ColumnBinding(union_index, ProjectionIndex(group_count + aggregate_count + grouping_idx));
    }

    result->ResolveOperatorTypes();
    op = std::move(result);
    return true;
}

} // namespace independent_grouping
