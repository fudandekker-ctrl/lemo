/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include <unordered_map>
namespace lemo::catalyst {
RewriteDistinctAggregates::GCArgs RewriteDistinctAggregates::prepare(PlanningOwnerAccess &access, RewriteDistinctAggregateBindings bindings) {
    return {"org.apache.spark.sql.catalyst.optimizer.RewriteDistinctAggregates", {FieldCodec<RewriteDistinctAggregateBindings>::store(access, std::move(bindings))}};
}
RewriteDistinctAggregates::RewriteDistinctAggregates(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
void RewriteDistinctAggregates::Trace(cppgc::Visitor *visitor) const { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }

namespace {
using Expr = Expression::Ptr;
using Aggregates = std::vector<PlanningBorrow<const AggregateExpression>>;
using Map = std::unordered_map<Expr, Expr, ExpressionHash, StructuralExpressionEquals>;
Aggregates collect_aggregate_exprs(const Aggregate &plan) {
    Aggregates result;
    for (const auto &expr : plan.aggregate_expressions()) expr->foreach([&](const Expr &node) {
        if (auto aggregate = CurrentAccess::get().cast<const AggregateExpression>(node)) result.push_back(std::move(aggregate));
    });
    return result;
}
Aggregates distinct_exprs(const Aggregates &aggregates) {
    Aggregates result;
    for (const auto &expr : aggregates) if (expr->is_distinct()) result.push_back(expr);
    return result;
}
template<class Expressions> bool all_foldable(const Expressions &expressions) {
    return std::all_of(expressions.begin(), expressions.end(), [](const auto &expr) { return expr->foldable(); });
}
template<class Expressions> bool must_rewrite(const Aggregates &distinct, const Expressions &groups) {
    return std::any_of(distinct.begin(), distinct.end(), [&](const auto &expr) {
        return expr->filter() || (groups.empty() && all_foldable(expr->aggregate_function()->children()));
    });
}
PlanningBorrow<const AttributeReference> fresh_attribute(const Expr &expr, bool nullable) {
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(access, expr->sql(), expr->data_type(), nullable, Metadata{},
        ExprId::new_expr_id(), std::vector<std::string>{}, expr->type_annotations()); }();
}
Expr nullify(const Expr &expr) { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(expr->data_type()), expr->type_annotations()); }(); }
void append_unique(Expression::Children &result, const Expr &expr) {
    if (std::none_of(result.begin(), result.end(), [&](const auto &e) { return e->fast_equals(*expr); })) result.push_back(expr);
}
PlanningBorrow<const AggregateFunction> patch(const PlanningBorrow<const AggregateFunction> &function, const Map &lookup, bool canonical) {
    Expression::Children children;
    for (const auto &expr : function->children()) {
        const auto found = lookup.find(canonical ? expr->canonicalized() : expr);
        children.push_back(found == lookup.end() ? expr : found->second);
    }
    auto result = CurrentAccess::get().cast<const AggregateFunction>(function->with_new_children(std::move(children)));
    if (!result) throw std::logic_error("DISTINCT child patch lost AggregateFunction");
    return result;
}
PlanningBorrow<const AggregateExpression> copy_aggregate(const PlanningBorrow<const AggregateExpression> &expr,
    PlanningBorrow<const AggregateFunction> function, bool distinct, std::optional<Expr> filter) {
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<AggregateExpression>::make(access, std::move(function), expr->mode(), distinct, std::move(filter), expr->result_id()); }();
}
void validate_function(const PlanningBorrow<const AggregateFunction> &function, const Expr &child) {
    if (!function || function->children().size() != 1 || function->children()[0] != child ||
        !function->resolved() || !function->data_type().EqualsIncludingCollation(child->data_type()) ||
        !same_type_annotations(function->type_annotations(), child->type_annotations()))
        throw std::logic_error("RewriteDistinctAggregates received incompatible native aggregate binding");
}
}
Expression::Ptr RewriteDistinctAggregates::equality(const Expr &left, const Expr &right) const {
    if (!bindings().equality) throw std::logic_error("RewriteDistinctAggregates requires native equality binding");
    auto result = bindings().equality(left, right);
    if (!result || result->left() != left || result->right() != right || !result->binding_matches_input())
        throw std::logic_error("RewriteDistinctAggregates received incompatible native equality binding");
    return result;
}
PlanningBorrow<const AggregateFunction> RewriteDistinctAggregates::max(const Expr &child) const {
    if (!bindings().max) throw std::logic_error("RewriteDistinctAggregates requires native Max binding");
    auto result = bindings().max(child); validate_function(result, child); return result;
}
PlanningBorrow<const AggregateFunction> RewriteDistinctAggregates::first(const Expr &child) const {
    if (!bindings().first) throw std::logic_error("RewriteDistinctAggregates requires native First(ignoreNulls=true) binding");
    auto result = bindings().first(child, true); validate_function(result, child); return result;
}
LogicalPlan::Ptr RewriteDistinctAggregates::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null RewriteDistinctAggregates plan");
    // Source does not register/use a RuleId for this traversal.
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::AGGREGATE); },
        unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
            auto aggregate = CurrentAccess::get().cast<const Aggregate>(node);
            if (!aggregate) return {};
            const auto distinct = distinct_exprs(collect_aggregate_exprs(*aggregate));
            if (distinct.size() > 1 || must_rewrite(distinct, aggregate->grouping_expressions())) return rewrite(aggregate);
            return {};
        });
}
PlanningBorrow<const Aggregate> RewriteDistinctAggregates::rewrite(const PlanningBorrow<const Aggregate> &plan) const {
    const auto aggregates = collect_aggregate_exprs(*plan);
    const auto distinct = distinct_exprs(aggregates);
    struct Group { ExpressionSet key; Aggregates aggregates; };
    std::vector<Group> groups;
    for (const auto &expr : distinct) {
        Expression::Children children;
        for (const auto &child : expr->aggregate_function()->children()) if (!child->foldable()) children.push_back(child);
        if (children.empty() && !expr->aggregate_function()->children().empty()) children.push_back(expr->aggregate_function()->children()[0]);
        ExpressionSet key(children);
        auto found = std::find_if(groups.begin(), groups.end(), [&](const auto &group) { return group.key == key; });
        if (found == groups.end()) groups.push_back({std::move(key), {expr}});
        else found->aggregates.push_back(expr);
    }
    if (groups.size() <= 1 && !must_rewrite(distinct, plan->grouping_expressions())) return plan;
    auto gid = [&] { auto access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(access, "gid", duckdb::LogicalType::INTEGER, false); }();
    std::vector<std::pair<Expr, AttributePtr>> group_by_map;
    LogicalPlan::Attributes group_attrs;
    for (const auto &expr : plan->grouping_expressions()) {
        const auto named = CurrentAccess::get().cast<const NamedExpression>(expr);
        AttributePtr attribute = named ? named->to_attribute() : fresh_attribute(expr, expr->nullable());
        group_by_map.emplace_back(expr, attribute); group_attrs.push_back(std::move(attribute));
    }
    Expression::Children distinct_children;
    for (const auto &group : groups) for (const auto &expr : group.key.iterator()) append_unique(distinct_children, expr);
    auto expand_input = plan->child();
    Map projected_inputs;
    Project::ProjectList input_project;
    const auto project_input = [&](const Expr &expr) {
        if (!expr->deterministic() || expr->foldable() || dynamic_cast<const Attribute *>(&*expr) ||
                projected_inputs.count(expr))
            return;
        auto access = CurrentAccess::get();
        auto alias = NodeFactory<Alias>::make(access, expr, expr->sql());
        input_project.push_back(alias);
        projected_inputs.emplace(expr, alias->to_attribute());
    };
    const auto projected_input = [&](const Expr &expr) -> Expr {
        const auto found = projected_inputs.find(expr);
        return found == projected_inputs.end() ? expr : found->second;
    };
    for (const auto &aggregate : distinct) {
        if (const auto filter = aggregate->filter()) project_input(*filter);
        else for (const auto &key : aggregate->aggregate_function()->children()) project_input(key);
    }
    // DISTINCT filters and unfiltered keys are evaluated for every input row.
    // Keep that evaluation in the child Project before Expand changes row count.
    if (!input_project.empty()) {
        const auto input = expand_input->output();
        input_project.insert(input_project.begin(), input.begin(), input.end());
        auto access = CurrentAccess::get();
        expand_input = NodeFactory<Project>::make(access, std::move(input_project), expand_input);
    }
    LogicalPlan::Attributes distinct_attrs, filter_attrs;
    Map distinct_lookup, filter_lookup;
    for (const auto &expr : distinct_children) {
        auto attribute = fresh_attribute(expr, true); distinct_attrs.push_back(attribute);
        if (!expr->canonicalized()->foldable()) distinct_lookup[expr->canonicalized()] = attribute;
    }
    Expression::Children filters;
    Aggregate::AggregateList max_conditions;
    for (const auto &expr : distinct) if (expr->filter()) {
        const auto filter = *expr->filter(); auto attribute = fresh_attribute(filter, true);
        auto condition = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, max(attribute)->to_aggregate_expression(), attribute->name()); }();
        filters.push_back(filter); filter_attrs.push_back(attribute); max_conditions.push_back(condition);
        filter_lookup[filter] = condition->to_attribute();
    }
    Expand::Projections distinct_projections;
    Map transformations;
    for (size_t index = 0; index < groups.size(); ++index) {
        const auto &group = groups[index];
        const Expr group_id = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(static_cast<int32_t>(index + 1))); }();
        Expression::Children projection;
        for (const auto &expr : distinct_children)
            projection.push_back(group.key.contains(expr) ? projected_input(expr) : nullify(expr));
        projection.push_back(group_id);
        for (const auto &filter : filters) {
            const bool active = std::any_of(group.aggregates.begin(), group.aggregates.end(), [&](const auto &expr) {
                return expr->filter() && (*expr->filter())->fast_equals(*filter);
            });
            projection.push_back(active ? projected_input(filter) : nullify(filter));
        }
        distinct_projections.push_back(std::move(projection));
        for (const auto &expr : group.aggregates) {
            auto function = all_foldable(expr->aggregate_function()->children()) ? expr->aggregate_function() :
                patch(expr->aggregate_function(), distinct_lookup, true);
            Expr condition = equality(gid, group_id);
            if (expr->filter()) condition = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, condition, filter_lookup.at(*expr->filter())); }();
            transformations[expr] = copy_aggregate(expr, function, false, condition);
        }
    }
    Aggregates regular;
    Expression::Children regular_children;
    for (const auto &expr : aggregates) if (!expr->is_distinct() &&
        std::any_of(expr->children().begin(), expr->children().end(), [](const auto &child) { return !child->foldable(); })) {
        regular.push_back(expr);
        for (const auto &child : expr->aggregate_function()->children()) if (!child->foldable()) append_unique(regular_children, child);
    }
    // Source concatenates ALL regular function children before ALL filter attributes.
    for (const auto &expr : regular) {
        const auto attributes = expr->filter_attributes();
        for (const auto &attribute : attributes.iterator()) append_unique(regular_children, attribute);
    }
    LogicalPlan::Attributes regular_attrs;
    Map regular_lookup;
    for (const auto &expr : regular_children) {
        auto attribute = fresh_attribute(expr, true); regular_attrs.push_back(attribute); regular_lookup[expr] = attribute;
    }
    const Expr regular_id = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(0)); }();
    Aggregate::AggregateList regular_operators;
    for (const auto &expr : regular) {
        auto function = patch(expr->aggregate_function(), regular_lookup, false);
        std::optional<Expr> filter;
        if (expr->filter()) filter = (*expr->filter())->transform_down([&](const Expr &e) -> std::optional<Expr> {
            if (!dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return {};
            const auto found = regular_lookup.find(e);
            return found == regular_lookup.end() ? std::nullopt : std::optional<Expr>(found->second);
        });
        auto op = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, copy_aggregate(expr, function, false, filter), expr->sql()); }();
        regular_operators.push_back(op);
        Expr result = first(op->to_attribute())->to_aggregate_expression(false, equality(gid, regular_id));
        if (auto default_result = function->default_result()) result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Coalesce>::make(access, Expression::Children{result, default_result}); }();
        transformations[expr] = result;
    }
    LogicalPlan::Attributes expand_output = group_attrs;
    expand_output.insert(expand_output.end(), distinct_attrs.begin(), distinct_attrs.end()); expand_output.push_back(gid);
    expand_output.insert(expand_output.end(), filter_attrs.begin(), filter_attrs.end());
    expand_output.insert(expand_output.end(), regular_attrs.begin(), regular_attrs.end());
    Expand::Projections projections;
    if (!regular.empty()) {
        const auto groups_view = plan->grouping_expressions();
        Expression::Children projection(groups_view.begin(), groups_view.end());
        for (const auto &expr : distinct_children) projection.push_back(nullify(expr));
        projection.push_back(regular_id);
        for (const auto &filter : filters) projection.push_back(nullify(filter));
        projection.insert(projection.end(), regular_children.begin(), regular_children.end()); projections.push_back(std::move(projection));
    }
    for (const auto &distinct_projection : distinct_projections) {
        const auto groups_view = plan->grouping_expressions();
        Expression::Children projection(groups_view.begin(), groups_view.end()); projection.insert(projection.end(), distinct_projection.begin(), distinct_projection.end());
        for (const auto &expr : regular_children) projection.push_back(nullify(expr));
        projections.push_back(std::move(projection));
    }
    auto expand = [&] { auto access = CurrentAccess::get(); return NodeFactory<Expand>::make(access, projections, expand_output, expand_input); }();
    Aggregate::AggregateList inner_results(group_attrs.begin(), group_attrs.end());
    inner_results.insert(inner_results.end(), distinct_attrs.begin(), distinct_attrs.end()); inner_results.push_back(gid);
    LogicalPlan::Expressions inner_grouping(inner_results.begin(), inner_results.end());
    inner_results.insert(inner_results.end(), max_conditions.begin(), max_conditions.end());
    inner_results.insert(inner_results.end(), regular_operators.begin(), regular_operators.end());
    auto inner = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, inner_grouping, inner_results, expand); }();
    Aggregate::AggregateList outputs;
    for (const auto &expr : plan->aggregate_expressions()) {
        auto rewritten = expr->transform_down([&](const Expr &e) -> std::optional<Expr> {
            for (const auto &group : group_by_map)
                if (!group.first->foldable() && e->semantic_equals(*group.first)) return group.second;
            const auto found = transformations.find(e);
            return found == transformations.end() ? std::nullopt : std::optional<Expr>(found->second);
        });
        auto named = CurrentAccess::get().cast<const NamedExpression>(rewritten);
        if (!named) throw std::logic_error("DISTINCT result rewrite lost NamedExpression");
        outputs.push_back(std::move(named));
    }
    // Source creates both aggregates with default hint, rather than copying it.
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, LogicalPlan::Expressions(group_attrs.begin(), group_attrs.end()), outputs, inner); }();
}
} // namespace lemo::catalyst
