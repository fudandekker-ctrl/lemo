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
#include "cspark/catalyst/analysis/resolve_references_in_aggregate.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/object.hpp"
#include <limits>
namespace cspark::catalyst {
PlanningBorrow<const Aggregate> ResolveReferencesInAggregate::apply(const PlanningBorrow<const Aggregate> &a) const {
    if (!a) throw std::invalid_argument("null ResolveReferencesInAggregate input");
    const auto plan = dynamic_cast<const AppendColumns *>([&] { const auto planning_checked_borrow = a->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ? a->child() : a;
    Expressions grouping_basic, select_basic;
    for (const auto &e : a->grouping_expressions()) grouping_basic.push_back(resolve_expression_by_plan_children(e, plan));
    for (const auto &e : a->aggregate_expressions()) select_basic.push_back(resolve_expression_by_plan_children(e, plan));
    const auto with_lca = resolve_lateral_column_alias(select_basic);
    SelectList select;
    for (const auto &e : with_lca) {
        const auto named = CurrentAccess::get().cast<const NamedExpression>(resolve_cols_last_resort(e));
        if (!named) throw std::logic_error("Aggregate select expression must stay named");
        select.push_back(named);
    }
    Expressions grouping = grouping_basic;
    if (std::all_of(select.begin(), select.end(), [](const LogicalPlan::Named &e) { return e->resolved(); })) {
        grouping = resolve_group_by_all(select, resolve_group_by_alias(select, grouping_basic));
        for (auto &e : grouping) e = resolve_cols_last_resort(e);
        for (const auto &e : grouping) if (e->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE))
            throw AnalysisException("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GROUP_BY", "0A000", {}, a->origin(),
                "Lateral column alias in GROUP BY is unsupported");
    }
    for (auto &e : grouping) if (e->resolved()) e = trim_aliases(e);
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, std::move(grouping), std::move(select), a->child(), a->hint()); }();
}
ResolveReferencesInAggregate::Expressions ResolveReferencesInAggregate::resolve_group_by_alias(
        const SelectList &select, const Expressions &groups) const {
    if (!group_by_aliases()) return groups;
    Expressions result;
    for (const auto &e : groups) result.push_back(e->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::UNRESOLVED_ATTRIBUTE);
    }, unknown_rule_id, [&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        if (const auto u = CurrentAccess::get().cast<const UnresolvedAttribute>(node))
            for (const auto &candidate : select)
                if (column_resolution_settings().name_comparator(candidate->name(), u->name())) return candidate;
        return {};
    }));
    return result;
}
ResolveReferencesInAggregate::Expressions ResolveReferencesInAggregate::resolve_group_by_all(
        const SelectList &select, const Expressions &groups) const {
    if (!is_group_by_all(groups)) return groups;
    const auto expanded = expand_group_by_all(select);
    if (!expanded) return groups;
    Expressions result;
    for (size_t i = 0; i < expanded->size(); ++i) {
        const auto &e = expanded->at(i);
        if (IntegerLiteral::unapply(*trim_aliases(e))) {
            if (i >= static_cast<size_t>(std::numeric_limits<int32_t>::max())) throw std::overflow_error("GROUP BY ALL ordinal exceeds INTEGER domain");
            result.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(static_cast<int32_t>(i + 1))); }());
        } else result.push_back(e);
    }
    return result;
}
std::optional<ResolveReferencesInAggregate::Expressions> ResolveReferencesInAggregate::expand_group_by_all(const SelectList &select) {
    Expressions groups;
    for (const auto &e : select) if (!AggregateExpression::contains_aggregate(*e)) groups.push_back(e);
    if (groups.empty() && std::any_of(select.begin(), select.end(), [](const auto &e) { return contains_attribute(e); })) return {};
    return groups;
}
bool ResolveReferencesInAggregate::is_group_by_all(const Expressions &expressions) {
    if (expressions.size() != 1) return false;
    const auto u = CurrentAccess::get().cast<const UnresolvedAttribute>(expressions[0]);
    if (!u || u->name_parts().size() != 1) return false;
    const auto &name = u->name_parts()[0];
    return name.size() == 3 && (name[0] == 'A' || name[0] == 'a') &&
        (name[1] == 'L' || name[1] == 'l') && (name[2] == 'L' || name[2] == 'l');
}
bool ResolveReferencesInAggregate::contains_attribute(const Expression::Ptr &e) {
    if (dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return false;
    if (dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return true;
    return [&] { const auto planning_range_0 = e->children(); return std::any_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &child) { return contains_attribute(child); }); }();
}
void ResolveReferencesInAggregate::check_unresolved_group_by_all(const LogicalPlan::Ptr &plan) {
    if (!plan) throw std::invalid_argument("null GROUP BY ALL check plan");
    const auto a = CurrentAccess::get().cast<const Aggregate>(plan);
    if (a && [&] { const auto planning_range_0 = a->aggregate_expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &e) { return e->resolved(); }); }() &&
        is_group_by_all(a->grouping_expressions()) && !expand_group_by_all(a->aggregate_expressions()))
        throw AnalysisException("UNRESOLVED_ALL_IN_GROUP_BY", "42803", {}, a->origin(), "Cannot infer GROUP BY ALL grouping columns");
}
} // namespace cspark::catalyst
