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
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/recursive_cte_scope.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/planning/operation_patterns.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"

#include <algorithm>
#include <map>

namespace lemo::catalyst {
namespace {
using SubqueryScopes = std::map<const Expression *, LogicalPlan::Children>;

void collect_subquery_scopes(const LogicalPlan::Ptr &plan, LogicalPlan::Children &visible, SubqueryScopes &scopes) {
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::CTE)) return;
    if (const auto with = CurrentAccess::get().cast<const WithCTE>(plan)) {
        const auto outer_size = visible.size();
        for (const auto &definition : with->cte_defs()) {
            collect_subquery_scopes(definition->child(), visible, scopes);
            visible.push_back(definition);
        }
        collect_subquery_scopes(with->plan(), visible, scopes);
        visible.erase(visible.begin() + outer_size, visible.end());
        return;
    }
    for (const auto &child : plan->children()) collect_subquery_scopes(child, visible, scopes);
    for (const auto &expression : plan->expressions()) {
        expression->foreach([&](const Expression::Ptr &node) {
            const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(node);
            if (!subquery || !subquery->plan()->tree_pattern_bits().contains_pattern(TreePattern::CTE)) return;
            const auto [entry, inserted] = scopes.try_emplace(&*node, visible);
            if (!inserted) {
                auto &common = entry->second;
                common.erase(std::remove_if(common.begin(), common.end(), [&](const auto &definition) {
                    return std::find(visible.begin(), visible.end(), definition) == visible.end();
                }), common.end());
            }
        });
    }
}
} // namespace

Optimizer::OptimizeSubqueries::GCArgs Optimizer::OptimizeSubqueries::prepare(PlanningOwnerAccess &access, const Optimizer &owner) {
    return {"org.apache.spark.sql.catalyst.optimizer.Optimizer$OptimizeSubqueries", {access.member(owner.local_self<Optimizer>())}};
}
void Optimizer::OptimizeSubqueries::Trace(cppgc::Visitor *visitor) const { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
PlanningBorrow<const Optimizer> Optimizer::OptimizeSubqueries::owner() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }

LogicalPlan::Ptr Optimizer::OptimizeSubqueries::remove_top_level_sort(const Ptr &plan) {
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::SORT)) return plan;
    if (const auto sort = CurrentAccess::get().cast<const Sort>(plan)) return sort->child();
    if (const auto project = CurrentAccess::get().cast<const Project>(plan)) {
        auto options = project->projection_options();
        options.empty_to_null_ordering_compatible = false;
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, project->project_list().to_vector(), remove_top_level_sort(project->child()), options); }();
    }
    return plan;
}
LogicalPlan::Ptr Optimizer::OptimizeSubqueries::optimize_subquery(
    const SubqueryExpression<LogicalPlan> &subquery, const LogicalPlan::Children &visible_ctes) const {
    const auto input = Subquery::from_expression(subquery);
    if (!visible_ctes.empty()) input->set_tag_value(recursive_cte_scope, visible_ctes);
    const auto optimized = owner()->execute(input);
    const auto boundary = CurrentAccess::get().cast<const Subquery>(optimized);
    if (!boundary) throw CatalystInternalError("Optimizer did not retain the Subquery boundary", subquery.origin());
    return boundary->child();
}
LogicalPlan::Ptr Optimizer::OptimizeSubqueries::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeSubqueries plan");
    SubqueryScopes scopes;
    auto visible = plan->get_tag_value(recursive_cte_scope).value_or(LogicalPlan::Children{});
    collect_subquery_scopes(plan, visible, scopes);
    const LogicalPlan::Children empty_scope;
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
    }, rule_id(), [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        const auto sub = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(e);
        if (!sub) return {};
        const auto scope = scopes.find(&*e);
        const auto &visible_ctes = scope == scopes.end() ? empty_scope : scope->second;
        // DPP is copied from an already optimized build plan. Optimizing it
        // again can break broadcast/subquery reuse (Optimizer.scala:362-364).
        if (CurrentAccess::get().cast<const DynamicPruningSubquery>(e)) return e;
        const auto scalar = CurrentAccess::get().cast<const ScalarSubquery>(e);
        if (scalar && owner()->configuration().prevent_constant_folding_for_count_bug && scalar->may_have_count_bug().value_or(false)) {
            auto access = CurrentAccess::get();
            const auto operation = NodeFactory<PhysicalOperation>::make(access, owner()->configuration().subquery_collapse_project)->unapply(scalar->plan());
            const auto aggregate = operation ? CurrentAccess::get().cast<const Aggregate>(operation->child) : nullptr;
            if (aggregate) {
                const auto refs = aggregate->references();
                const auto attributes = refs.to_seq();
                const auto projected = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(attributes.begin(), attributes.end()), aggregate->child()); }();
                const auto replaced = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(scalar->with_new_plan(projected));
                const auto optimized_input = optimize_subquery(*replaced, visible_ctes);
                const auto expected = projected->output(), actual = optimized_input->output();
                if (actual.size() != expected.size()) throw CatalystInternalError("Subquery optimization changed aggregate input arity", scalar->origin());
                bool needs_project = false;
                for (size_t i = 0; i < expected.size(); ++i) if (expected[i]->expr_id() != actual[i]->expr_id()) needs_project = true;
                LogicalPlan::Ptr optimized_aggregate;
                if (needs_project) {
                    Project::ProjectList aliases;
                    for (size_t i = 0; i < expected.size(); ++i) aliases.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, actual[i], actual[i]->name(), expected[i]->expr_id()); }());
                    optimized_aggregate = aggregate->with_new_children({[&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(aliases), optimized_input); }()});
                } else if (const auto project = CurrentAccess::get().cast<const Project>(optimized_input);
                    project && [&] { const auto planning_range_0 = project->project_list(); return std::all_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &v) { return dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = v; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr; }); }()) {
                    optimized_aggregate = aggregate->with_new_children({project->child()});
                } else optimized_aggregate = aggregate->with_new_children({optimized_input});
                LogicalPlan::Ptr filtered = optimized_aggregate;
                if (!operation->filters.empty()) {
                    auto predicate = operation->filters.front();
                    for (size_t i = 1; i < operation->filters.size(); ++i) predicate = [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, predicate, operation->filters[i]); }();
                    filtered = [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, predicate, optimized_aggregate); }();
                }
                const auto top = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, operation->projects, filtered); }();
                const auto output = top->output(), agg_output = optimized_aggregate->output();
                bool needs_top = false;
                for (size_t i = 0; i < std::min(output.size(), agg_output.size()); ++i) if (output[i]->expr_id() != agg_output[i]->expr_id()) needs_top = true;
                return scalar->with_new_plan(needs_top ? LogicalPlan::Ptr(top) : top->child());
            }
        }
        return sub->with_new_plan(remove_top_level_sort(optimize_subquery(*sub, visible_ctes)));
    });
}
} // namespace lemo::catalyst
