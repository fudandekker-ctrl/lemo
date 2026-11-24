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
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/plans/logical/subquery.hpp"
#include "cspark/catalyst/planning/operation_patterns.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr Optimizer::OptimizeSubqueries::remove_top_level_sort(const Ptr &plan) {
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::SORT)) return plan;
    if (const auto sort = std::dynamic_pointer_cast<const Sort>(plan)) return sort->child();
    if (const auto project = std::dynamic_pointer_cast<const Project>(plan)) {
        auto options = project->projection_options();
        options.empty_to_null_ordering_compatible = false;
        return std::make_shared<Project>(project->project_list(), remove_top_level_sort(project->child()), options);
    }
    return plan;
}
LogicalPlan::Ptr Optimizer::OptimizeSubqueries::optimize_subquery(const SubqueryExpression<LogicalPlan> &subquery) const {
    const auto optimized = owner_.execute(Subquery::from_expression(subquery));
    const auto boundary = std::dynamic_pointer_cast<const Subquery>(optimized);
    if (!boundary) throw CatalystInternalError("Optimizer did not retain the Subquery boundary", subquery.origin());
    return boundary->child();
}
LogicalPlan::Ptr Optimizer::OptimizeSubqueries::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null OptimizeSubqueries plan");
    return plan->transform_all_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::PLAN_EXPRESSION);
    }, rule_id(), [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        const auto sub = std::dynamic_pointer_cast<const SubqueryExpression<LogicalPlan>>(e);
        if (!sub) return {};
        // DynamicPruningSubquery is not yet a defined C++ expression domain.
        // Its typed source skip must be installed when that descriptor is ported.
        const auto scalar = std::dynamic_pointer_cast<const ScalarSubquery>(e);
        if (scalar && owner_.configuration_.prevent_constant_folding_for_count_bug && scalar->may_have_count_bug().value_or(false)) {
            auto access = CurrentAccess::get();
            const auto operation = NodeFactory<PhysicalOperation>::make(access, owner_.configuration_.subquery_collapse_project)->unapply(scalar->plan());
            const auto aggregate = operation ? std::dynamic_pointer_cast<const Aggregate>(operation->child) : nullptr;
            if (aggregate) {
                const auto refs = aggregate->references();
                const auto attributes = refs.to_seq();
                const auto projected = std::make_shared<Project>(Project::ProjectList(attributes.begin(), attributes.end()), aggregate->child());
                const auto replaced = std::dynamic_pointer_cast<const SubqueryExpression<LogicalPlan>>(scalar->with_new_plan(projected));
                const auto optimized_input = optimize_subquery(*replaced);
                const auto expected = projected->output(), actual = optimized_input->output();
                if (actual.size() != expected.size()) throw CatalystInternalError("Subquery optimization changed aggregate input arity", scalar->origin());
                bool needs_project = false;
                for (size_t i = 0; i < expected.size(); ++i) if (expected[i]->expr_id() != actual[i]->expr_id()) needs_project = true;
                LogicalPlan::Ptr optimized_aggregate;
                if (needs_project) {
                    Project::ProjectList aliases;
                    for (size_t i = 0; i < expected.size(); ++i) aliases.push_back(std::make_shared<Alias>(actual[i], actual[i]->name(), expected[i]->expr_id()));
                    optimized_aggregate = aggregate->with_new_children({std::make_shared<Project>(std::move(aliases), optimized_input)});
                } else if (const auto project = std::dynamic_pointer_cast<const Project>(optimized_input);
                    project && std::all_of(project->project_list().begin(), project->project_list().end(), [](const auto &v) { return dynamic_cast<const Attribute *>(v.get()) != nullptr; })) {
                    optimized_aggregate = aggregate->with_new_children({project->child()});
                } else optimized_aggregate = aggregate->with_new_children({optimized_input});
                LogicalPlan::Ptr filtered = optimized_aggregate;
                if (!operation->filters.empty()) {
                    auto predicate = operation->filters.front();
                    for (size_t i = 1; i < operation->filters.size(); ++i) predicate = std::make_shared<And>(predicate, operation->filters[i]);
                    filtered = std::make_shared<Filter>(predicate, optimized_aggregate);
                }
                const auto top = std::make_shared<Project>(operation->projects, filtered);
                const auto output = top->output(), agg_output = optimized_aggregate->output();
                bool needs_top = false;
                for (size_t i = 0; i < std::min(output.size(), agg_output.size()); ++i) if (output[i]->expr_id() != agg_output[i]->expr_id()) needs_top = true;
                return scalar->with_new_plan(needs_top ? LogicalPlan::Ptr(top) : top->child());
            }
        }
        return sub->with_new_plan(remove_top_level_sort(optimize_subquery(*sub)));
    });
}
} // namespace cspark::catalyst
