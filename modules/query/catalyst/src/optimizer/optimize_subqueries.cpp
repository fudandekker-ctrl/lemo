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
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"

#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/plans/logical/data_source_relation.hpp"
#include "lemo/sql/internal/sql_conf.hpp"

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

// Only the native read profile validates fixed input tables on both sides
// of recursive optimization. Reject CTEs, nested plans, hints and ordering
// sensitive operations. Only scalar results require a global aggregate.
bool reusable_input(const LogicalPlan::Ptr &node, bool membership) {
    const auto *op = &*node;
    if (dynamic_cast<const DataSourceRelation *>(op)) return true;
    if (const auto *join = dynamic_cast<const Join *>(op)) {
        if (!join->hint().is_empty() || !dynamic_cast<const Inner *>(&*join->join_type())) return false;
        if (membership && join->condition() && !(*join->condition())->fast_equals(*Literal::true_literal()))
            return false;
    } else if (const auto *intersect = dynamic_cast<const Intersect *>(op)) {
        if (!membership || intersect->is_all()) return false;
    } else if (const auto *aggregate = dynamic_cast<const Aggregate *>(op)) {
        if (membership || aggregate->hint() || !aggregate->grouping_expressions().empty()) return false;
    } else if (!dynamic_cast<const Project *>(op) && (membership || !dynamic_cast<const Union *>(op)) &&
               !dynamic_cast<const Filter *>(op)) return false;
    for (const auto &expr : node->expressions()) {
        if (membership && dynamic_cast<const Project *>(op)) {
            // Ingress can also encode quantified comparisons as a Boolean
            // projection. Require actual column projections throughout.
            const auto alias = CurrentAccess::get().cast<const Alias>(expr);
            if (!CurrentAccess::get().cast<const AttributeReference>(alias ? alias->child() : expr)) return false;
        }
        if (expr->exists([op](const Expression::Ptr &part) {
            const auto *item = &*part;
            if (dynamic_cast<const OuterReference *>(item)) return true;
            if (const auto *call = dynamic_cast<const AggregateExpression *>(item)) {
                const auto function = CurrentAccess::get().cast<const NativeAggregateFunction>(call->aggregate_function());
                return !function || function->order_dependent();
            }
            if (const auto *literal = dynamic_cast<const Literal *>(item)) {
                const auto type = literal->data_type();
                using Id = duckdb::LogicalTypeId;
                return !type.IsIntegral() && type.id() != Id::BOOLEAN && type.id() != Id::DECIMAL && type.id() != Id::DATE;
            }
            if (dynamic_cast<const Filter *>(op)) return false;
            if (dynamic_cast<const And *>(item) || dynamic_cast<const Or *>(item) ||
                    dynamic_cast<const In *>(item) || dynamic_cast<const BinaryComparison *>(item)) {
                for (const auto &child : item->children()) if (child->throwable()) return true;
            }
            return false;
        })) return false;
    }
    for (const auto &child : node->children()) if (!reusable_input(child, membership)) return false;
    return true;
}

bool reusable_scalar(const ScalarSubquery &scalar) {
    if (scalar.is_correlated() || scalar.hint() || !scalar.join_cond().empty() ||
            scalar.may_have_count_bug().value_or(false) || !scalar.deterministic()) return false;
    const auto plan = scalar.plan();
    if (!plan->resolved() || plan->is_streaming() || plan->output().size() != 1 ||
            plan->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION)) return false;
    auto root = plan;
    while (const auto project = CurrentAccess::get().cast<const Project>(root)) root = project->child();
    return CurrentAccess::get().cast<const Aggregate>(root) && reusable_input(plan, false);
}

// A ListQuery carries the RHS only. The owning InSubquery retains its
// comparison binding, left operand and null/empty-set semantics. Restrict
// reuse to a single uncorrelated output with no remaining CTE references.
bool reusable_list(const ListQuery &list) {
    if (list.num_cols() != 1 || list.is_correlated() || list.hint() ||
            !list.join_cond().empty() || !list.resolved() || !list.deterministic()) return false;
    const auto input = list.plan();
    return input->output().size() == 1 && !input->is_streaming() &&
        !input->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION) &&
        reusable_input(input, true);
}

// Canonicalization can reorder a conjunction, even when a nested cast
// or arithmetic operation can fail. Preserve the original evaluation order
// by comparing the filter after changing only its input ExprIds.
bool same_filters(const LogicalPlan::Ptr &previous, const LogicalPlan::Ptr &input) {
    if (const auto *filter = dynamic_cast<const Filter *>(&*input)) {
        const auto *cached = dynamic_cast<const Filter *>(&*previous);
        if (!cached) return false;
        const auto before = cached->child()->output(), after = filter->child()->output();
        if (before.size() != after.size()) return false;
        AttributeMap<AttributePtr>::Entries mapping;
        for (size_t i = 0; i < before.size(); ++i) mapping.emplace_back(after[i], before[i]);
        const auto mapped = CurrentAccess::get().cast<const Filter>(
            input->rewrite_attrs(AttributeMap<AttributePtr>(std::move(mapping))));
        if (!mapped || !cached->condition()->fast_equals(*mapped->condition())) return false;
    }
    const auto left = previous->children(), right = input->children();
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!same_filters(left[i], right[i])) return false;
    return true;
}

LogicalPlan::Ptr bind_single_output(const LogicalPlan::Ptr &optimized, const AttributePtr &expected) {
    auto access = CurrentAccess::get();
    const auto output = optimized->output();
    if (output.size() != 1 || !output.front()->data_type().EqualsIncludingCollation(expected->data_type()) ||
            output.front()->nullable() != expected->nullable() ||
            !same_type_annotations(output.front()->type_annotations(), expected->type_annotations())) return {};
    const auto copy = optimized->clone();
    if (output.front()->fast_equals(*expected)) return copy;
    if (!access.cast<const Aggregate>(copy) && !access.cast<const Project>(copy)) return {};
    const auto rebound = copy->transform_expressions([&](const Expression::Ptr &expr) -> std::optional<Expression::Ptr> {
        const auto alias = access.cast<const Alias>(expr);
        if (!alias || alias->expr_id() != output.front()->expr_id()) return {};
        return NodeFactory<Alias>::make(access, alias->child(), expected->name(), expected->expr_id(),
            expected->qualifier(), alias->explicit_metadata(), alias->non_inheritable_metadata_keys());
    });
    if (!rebound->output().front()->fast_equals(*expected)) return {};
    return rebound;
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
    // Keep the memo inside one rule invocation. No plan or scope may
    // escape into another execution, recursive optimizer or retry.
    std::map<size_t, std::vector<std::pair<Ptr, Ptr>>> scalars, lists;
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
        if (scalar && owner()->prevent_constant_folding_for_count_bug() && scalar->may_have_count_bug().value_or(false)) {
            auto access = CurrentAccess::get();
            const auto operation = NodeFactory<PhysicalOperation>::make(access, owner()->subquery_collapse_project())->unapply(scalar->plan());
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
        const auto list = CurrentAccess::get().cast<const ListQuery>(e);
        if ((scalar || list) && visible.empty() && visible_ctes.empty() &&
                !plan->tree_pattern_bits().contains_pattern(TreePattern::CTE) && owner()->has_read_profile() &&
                sql::internal::SQLConf::get()->subquery_reuse_enabled() &&
                (scalar ? reusable_scalar(*scalar) : reusable_list(*list))) {
            const auto input = sub->plan();
            auto &bucket = (scalar ? scalars : lists)[input->semantic_hash()];
            for (const auto &[previous, optimized] : bucket) {
                if (!input->same_result(*previous) || !same_filters(previous, input)) continue;
                const auto rebound = bind_single_output(optimized, input->output().front());
                if (!rebound) break;
                // Mirror Optimizer::execute on every occurrence, including
                // its own input, output and exceptions. Only rule work is reused.
                const auto validate = owner()->read_plan_validator();
                const auto boundary = Subquery::from_expression(*sub);
                validate(boundary, OptimizerReadPhase::Before);
                validate(boundary->with_new_children({rebound}), OptimizerReadPhase::After);
                return sub->with_new_plan(rebound);
            }
            const auto optimized = optimize_subquery(*sub, visible_ctes);
            bucket.emplace_back(input, optimized);
            return sub->with_new_plan(remove_top_level_sort(optimized));
        }
        return sub->with_new_plan(remove_top_level_sort(optimize_subquery(*sub, visible_ctes)));
    });
}
} // namespace lemo::catalyst
