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
#include "lemo/catalyst/analysis/resolve_grouping_analytics.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/expressions/virtual_column.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
#include "lemo/catalyst/expressions/bitwise_expressions.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
namespace lemo::catalyst {
ResolveGroupingAnalytics::GCArgs ResolveGroupingAnalytics::prepare(PlanningOwnerAccess &access,
    PlanningBorrow<const CatalogManager> catalog, ColumnResolutionSettings settings,
    PlanningBorrow<const ResolveAggregateFunctions> aggregate_functions, bool legacy_integer_grouping_id,
    PlanningBorrow<const ResolveSubquery> subqueries) {
    auto name = std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveGroupingAnalytics");
    auto base = prepare_base(access, std::move(catalog), std::move(settings));
    if (!aggregate_functions) throw std::invalid_argument("missing ResolveAggregateFunctions");
    return {std::move(name), std::move(base), {access.member(aggregate_functions), legacy_integer_grouping_id, access.member(subqueries)}};
}
bool ResolveGroupingAnalytics::has_grouping_function(const Expression::Ptr &expression) {
    return expression->exists([](const Expression::Ptr &e) {
        return bool(CurrentAccess::get().cast<const Grouping>(e)) || bool(CurrentAccess::get().cast<const GroupingID>(e));
    });
}
Expression::Ptr ResolveGroupingAnalytics::replace_grouping_func(const Expression::Ptr &expression,
    const Exprs &groups, const Expression::Ptr &gid) {
    return expression->transform_down([&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        if (const auto grouping = CurrentAccess::get().cast<const GroupingID>(e)) {
            const auto &args = grouping->group_by_exprs();
            bool matches = args.empty() || args.size() == groups.size();
            if (!args.empty() && matches) {
                for (size_t i = 0; i < args.size(); ++i) {
                    if (!args[i]->canonicalized()->fast_equals(*groups[i]->canonicalized())) { matches = false; break; }
                }
            }
            if (!matches) throw QueryCompilationErrors::grouping_id_mismatch_error(*grouping, groups);
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, gid, to_pretty_sql(e)); }();
        }
        if (const auto grouping = CurrentAccess::get().cast<const Grouping>(e)) {
            const auto found = std::find_if(groups.begin(), groups.end(), [&](const auto &g) { return g->semantic_equals(*grouping->child()); });
            if (found == groups.end()) {
                throw QueryCompilationErrors::grouping_col_invalid_error(*grouping->child(), groups);
            }
            auto access = CurrentAccess::get();
            const auto index = static_cast<size_t>(found - groups.begin());
            const auto shifted = NodeFactory<ShiftRight>::make(access, gid,
                NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(static_cast<int32_t>(groups.size() - 1 - index))));
            const auto masked = NodeFactory<BitwiseAnd>::make(access, shifted,
                NodeFactory<Literal>::make(access, duckdb::Value::BIGINT(1)));
            // Retain the native public Grouping BIGINT contract; Spark's
            // final ByteType cast is adapted to this node's owned result type.
            const auto result = NodeFactory<Cast>::make(access, masked, grouping->data_type());
            return NodeFactory<Alias>::make(access, result, to_pretty_sql(e));
        }
        return {};
    });
}
ResolveGroupingAnalytics::Aliases ResolveGroupingAnalytics::construct_group_by_alias(const Exprs &groups) {
    Aliases result;
    for (const auto &e : groups) {
        if (const auto named = CurrentAccess::get().cast<const NamedExpression>(e)) {
            result.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, e, named->name(), ExprId::new_expr_id(), named->qualifier()); }());
        } else {
            result.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, e, e->simple_string()); }());
        }
    }
    return result;
}
PlanningBorrow<const Expand> ResolveGroupingAnalytics::construct_expand(const BaseGroupingSets::Groups &selected,
    const Ptr &child, const Aliases &aliases, const AttributePtr &gid) {
    LogicalPlan::Attributes expanded;
    for (const auto &alias : aliases) {
        auto attribute = alias->to_attribute();
        if (std::any_of(selected.begin(), selected.end(), [&](const auto &group) {
            return std::none_of(group.begin(), group.end(), [&](const auto &e) { return e->fast_equals(*alias->child()); });
        })) attribute = attribute->with_nullability(true);
        expanded.push_back(attribute);
    }
    std::vector<LogicalPlan::Attributes> selected_attrs;
    for (const auto &group : selected) {
        LogicalPlan::Attributes attrs;
        for (const auto &e : group) {
            const auto alias = std::find_if(aliases.begin(), aliases.end(), [&](const auto &a) { return a->child()->semantic_equals(*e); });
            if (alias == aliases.end()) throw QueryCompilationErrors::select_expr_not_in_group_by_error(*e, aliases);
            const auto attribute = (*alias)->to_attribute();
            const auto found = std::find_if(expanded.begin(), expanded.end(), [&](const auto &a) { return a->semantic_equals(*attribute); });
            attrs.push_back(found == expanded.end() ? attribute : *found);
        }
        selected_attrs.push_back(std::move(attrs));
    }
    return Expand::from_grouping_sets(selected_attrs, aliases, expanded, gid, child);
}
Aggregate::AggregateList ResolveGroupingAnalytics::construct_aggregate_exprs(const Exprs &groups,
    const Aggregate::AggregateList &aggregations, const Aliases &aliases, const Exprs &attrs, const AttributePtr &gid) {
    std::function<Expression::Ptr(const Expression::Ptr &)> replace = [&](const Expression::Ptr &e) -> Expression::Ptr {
        // Aggregate arguments must keep reading the original, never NULL-expanded, input.
        if (CurrentAccess::get().cast<const AggregateExpression>(e)) return e;
        for (size_t i = 0; i < aliases.size(); ++i) if (aliases[i]->child()->semantic_equals(*e)) return attrs.at(i);
        return e->map_children(replace);
    };
    Aggregate::AggregateList result;
    for (const auto &e : aggregations) {
        auto named = CurrentAccess::get().cast<const NamedExpression>(replace(replace_grouping_func(e, groups, gid)));
        if (!named) throw std::logic_error("grouping rewrite lost NamedExpression");
        result.push_back(std::move(named));
    }
    return result;
}
PlanningBorrow<const Aggregate> ResolveGroupingAnalytics::construct_aggregate(const GroupingAnalytics::Result &groups,
    const Aggregate::AggregateList &aggregations, const Ptr &child) const {
    return expand_grouping_aggregate(groups, aggregations, child, integer_grouping_id());
}
PlanningBorrow<const Aggregate> ResolveGroupingAnalytics::expand_grouping_aggregate(const GroupingAnalytics::Result &groups,
    const Aggregate::AggregateList &aggregations, const Ptr &child, bool legacy_integer_grouping_id) {
    const size_t limit = legacy_integer_grouping_id ? 32 : 64;
    if (groups.group_by_exprs.size() > limit) throw QueryCompilationErrors::grouping_size_too_large_error(limit);
    const auto aliases = construct_group_by_alias(groups.group_by_exprs);
    auto gid = [&] { auto access = CurrentAccess::get(); return NodeFactory<AttributeReference>::make(access, VirtualColumn::grouping_id_name,
        GroupingID::grouping_id_type(legacy_integer_grouping_id), false); }();
    const auto expand = construct_expand(groups.selected_group_by_exprs, child, aliases, gid);
    const auto output = expand->output();
    Exprs attrs(output.begin() + child->output().size(), output.end());
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, attrs,
        construct_aggregate_exprs(groups.group_by_exprs, aggregations, aliases, attrs, gid), expand); }();
}
ResolveGroupingAnalytics::Exprs ResolveGroupingAnalytics::find_grouping_exprs(const Ptr &plan) {
    auto result = plan->collect_first<Exprs>([](const Ptr &node) -> std::optional<Exprs> {
        const auto aggregate = CurrentAccess::get().cast<const Aggregate>(node);
        if (!aggregate) return {};
        const auto &groups = aggregate->grouping_expressions();
        const auto gid = groups.empty() ? nullptr : CurrentAccess::get().cast<const AttributeReference>(groups.back());
        if (!gid || gid->name() != VirtualColumn::grouping_id_name) {
            throw QueryCompilationErrors::grouping_must_with_grouping_sets_or_cube_or_rollup_error();
        }
        return Exprs(groups.begin(), groups.end() - 1);
    });
    if (!result) throw QueryCompilationErrors::grouping_must_with_grouping_sets_or_cube_or_rollup_error();
    return *result;
}
LogicalPlan::Ptr ResolveGroupingAnalytics::try_resolve_having_condition(const PlanningBorrow<const UnresolvedHaving> &having,
    const PlanningBorrow<const Aggregate> &aggregate, const GroupingAnalytics::Result &groups) const {
    const auto resolving = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, groups.group_by_exprs,
        aggregate->aggregate_expressions(), aggregate->child(), aggregate->hint()); }();
    const auto col_resolved = having->map_expressions([&](const auto &e) {
        return resolve_expression_by_plan_output(resolve_col_with_agg(e, resolving), resolving, false, true);
    });
    auto condition = CurrentAccess::get().cast<const UnresolvedHaving>(col_resolved)->having_condition();
    if (SubqueryExpression<LogicalPlan>::has_subquery(*condition)) {
        if (!subqueries()) throw UnsupportedAnalysisPath("ResolveGroupingAnalytics HAVING ResolveSubquery is not configured");
        const auto fake = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList{[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, condition, "fake"); }()}, aggregate->child()); }();
        const auto resolved_project = CurrentAccess::get().cast<const Project>(subqueries()->apply(fake));
        if (!resolved_project || resolved_project->project_list().size() != 1) throw std::logic_error("ResolveSubquery changed fake Project shape");
        const auto resolved_alias = CurrentAccess::get().cast<const Alias>(resolved_project->project_list().front());
        if (!resolved_alias) throw std::logic_error("ResolveSubquery lost fake Project alias");
        condition = resolved_alias->child();
    }
    if (!condition->resolved()) return col_resolved;
    const auto resolved = aggregate_functions()->resolve_exprs_with_aggregate({condition}, resolving);
    const auto original_aggregates = aggregate->aggregate_expressions();
    Aggregate::AggregateList aggregates(original_aggregates.begin(), original_aggregates.end());
    aggregates.insert(aggregates.end(), resolved.first.begin(), resolved.first.end());
    const auto child = construct_aggregate(groups, aggregates, aggregate->child());
    auto old_output = resolving->output();
    for (const auto &e : resolved.first) old_output.push_back(e->to_attribute());
    const auto new_output = child->output();
    AttributeMap<AttributePtr>::Entries entries;
    for (size_t i = 0; i < std::min(old_output.size(), new_output.size()); ++i) entries.emplace_back(old_output[i], new_output[i]);
    const AttributeMap<AttributePtr> attr_map(std::move(entries));
    const auto new_condition = resolved.second.at(0)->transform_down([&](const auto &e) -> std::optional<Expression::Ptr> {
        if (const auto a = CurrentAccess::get().cast<const AttributeReference>(e)) return attr_map.get_or_else(*a, [&] { return a; });
        return {};
    });
    const auto filtered = [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, new_condition, child); }();
    if (resolved.first.empty()) return filtered;
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(new_output.begin(), new_output.end() - resolved.first.size()), filtered); }();
}
LogicalPlan::Ptr ResolveGroupingAnalytics::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null grouping analytics plan");
    return plan->resolve_operators_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::GROUPING_ANALYTICS);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto h = CurrentAccess::get().cast<const UnresolvedHaving>(node)) {
            if (const auto a = CurrentAccess::get().cast<const Aggregate>(h->child())) {
                const auto groups = GroupingAnalytics::unapply([&] { const auto view = a->grouping_expressions(); return Expression::Children(view.begin(), view.end()); }());
                if (groups && a->children_resolved() && [&] { const auto planning_range_0 = a->aggregate_expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
                    [](const auto &e) { return e->resolved(); }); }()) return try_resolve_having_condition(h, a, *groups);
            }
        }
        if (!node->children_resolved()) return {};
        if (const auto a = CurrentAccess::get().cast<const Aggregate>(node)) {
            const auto groups = GroupingAnalytics::unapply([&] { const auto view = a->grouping_expressions(); return Expression::Children(view.begin(), view.end()); }());
            if (groups && [&] { const auto planning_range_0 = a->aggregate_expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(),
                [](const auto &e) { return e->resolved(); }); }()) return construct_aggregate(*groups, a->aggregate_expressions(), a->child());
        }
        if (const auto f = CurrentAccess::get().cast<const Filter>(node); f && has_grouping_function(f->condition()) && f->condition()->resolved()) {
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, replace_grouping_func(f->condition(), find_grouping_exprs(f->child()), VirtualColumn::grouping_id_attribute()), f->child()); }();
        }
        if (const auto s = CurrentAccess::get().cast<const Sort>(node); s &&
            [&] { const auto planning_range_0 = s->order(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &e) { return has_grouping_function(e); }); }() &&
            [&] { const auto planning_range_0 = s->order(); return std::all_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &e) { return e->resolved(); }); }()) {
            const auto groups = find_grouping_exprs(s->child());
            SortOrder::Ordering order;
            for (const auto &e : s->order()) {
                const auto rewritten = CurrentAccess::get().cast<const SortOrder>(replace_grouping_func(e, groups, VirtualColumn::grouping_id_attribute()));
                if (rewritten == e) order.push_back(e);
                else order.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<SortOrder>::make(access, rewritten->child(), rewritten->direction(), rewritten->null_ordering(), rewritten->same_order_expressions()); }());
            }
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Sort>::make(access, std::move(order), s->global(), s->child(), s->hint()); }();
        }
        return {};
    });
}
} // namespace lemo::catalyst
