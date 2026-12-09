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
#include "lemo/catalyst/optimizer/replace_operators.hpp"
#include "lemo/catalyst/analysis/update_attribute_nullability.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/replicate_rows.hpp"
#include "lemo/catalyst/optimizer/combine_filters.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <unordered_map>
namespace lemo::catalyst {
namespace {
void require_set_inputs(const SetOperation &operation) {
    if (operation.left()->output().size() != operation.right()->output().size()) throw std::logic_error("set-operation input widths differ");
    if (!operation.resolved()) throw std::invalid_argument("set-operation lowering requires analyzed, type-aligned and deduplicated inputs");
}
std::optional<Expression::Ptr> join_condition(const SetOperation &operation, const SetOperationBackend &backend) {
    require_set_inputs(operation);
    const auto left = operation.left()->output(), right = operation.right()->output();
    std::optional<Expression::Ptr> result;
    for (size_t i = 0; i < left.size(); ++i) {
        Expression::Ptr equality = backend.comparison([&] { auto access = CurrentAccess::get(); return NodeFactory<EqualNullSafe>::make(access, left[i], right[i]); }());
        result = result ? Expression::Ptr([&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, *result, equality); }()) : equality;
    }
    return result;
}
auto bigint(int64_t value) { return [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::BIGINT(value)); }(); }
Project::ProjectList prepend(Project::ProjectList extra, const LogicalPlan::Attributes &output) {
    extra.insert(extra.end(), output.begin(), output.end()); return extra;
}
LogicalPlan::Ptr replicate(const AttributePtr &count, const LogicalPlan::Attributes &output, LogicalPlan::Ptr child) {
    Expression::Children arguments{count}; arguments.insert(arguments.end(), output.begin(), output.end());
    auto generated = [&] { auto access = CurrentAccess::get(); return NodeFactory<Generate>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<ReplicateRows>::make(access, std::move(arguments)); }(), std::vector<int32_t>{}, false,
        std::optional<std::string>{}, output, std::move(child)); }();
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, Project::ProjectList(output.begin(), output.end()), generated); }();
}
}
LogicalPlan::Ptr ReplaceExceptWithFilter::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EXCEPT filter replacement plan");
    if (!conf()->replace_except_with_filter()) return plan;
    auto access = CurrentAccess::get();
    const auto skip_project = [&](const Ptr &node) -> Ptr {
        const auto project = access.cast<const Project>(node);
        return project ? project->child() : node;
    };
    const auto non_filter_child = [&](Ptr node) {
        while (const auto filter = access.cast<const Filter>(node)) node = filter->child();
        return node;
    };
    const auto project_list = [&](const Ptr &node) {
        if (const auto project = access.cast<const Project>(node))
            return Project::ProjectList(project->project_list().begin(), project->project_list().end());
        const auto output = node->output();
        return Project::ProjectList(output.begin(), output.end());
    };
    const auto has_subquery = [](const Ptr &node) {
        return node->exists([](const Ptr &current) {
            for (const auto &expression : current->expressions())
                if (SubqueryExpression<LogicalPlan>::has_subquery(*expression)) return true;
            return false;
        });
    };
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::EXCEPT);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto except = access.cast<const Except>(node);
        if (!except || except->is_all()) return {};
        const auto left = except->left(), right = except->right();
        const auto right_filters = skip_project(right);
        if (!access.cast<const Filter>(right_filters)) return {};
        require_set_inputs(*except);
        std::unordered_map<std::string, AttributePtr> names;
        for (const auto &attribute : left->output())
            if (!names.emplace(attribute->name(), attribute).second) return {};
        if (has_subquery(left) || has_subquery(right)) return {};
        const auto left_origin = NodeFactory<Project>::make(access, project_list(left), non_filter_child(skip_project(left)));
        const auto right_origin = NodeFactory<Project>::make(access, project_list(right), non_filter_child(right_filters));
        if (!left_origin->same_result(*right_origin)) return {};
        const auto combine = NodeFactory<CombineFilters>::make(access);
        Ptr combined = right_filters;
        for (;;) {
            const auto next = combine->apply(combined);
            if (next->fast_equals(*combined)) break;
            combined = next;
        }
        const auto filter = access.cast<const Filter>(combined);
        if (!filter) throw std::logic_error("CombineFilters lost the EXCEPT right Filter");
        // Native throwable predicates can leave multiple Filters at convergence.
        // Reading only the outer condition would silently lose the inner one.
        if (access.cast<const Filter>(filter->child())) return {};
        const auto condition = filter->condition();
        if (!condition->deterministic()) return {};
        for (const auto &reference : condition->references().iterator())
            if (!names.count(reference->name())) return {};
        const auto rewritten = condition->transform([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            if (const auto attribute = access.cast<const AttributeReference>(expression))
                return names.at(attribute->name());
            return {};
        });
        const auto coalesced = NodeFactory<Coalesce>::make(access, Expression::Children{rewritten, Literal::false_literal()});
        return NodeFactory<Distinct>::make(access, NodeFactory<Filter>::make(access,
            NodeFactory<Not>::make(access, coalesced), left));
    });
}
LogicalPlan::Ptr ReplaceDeduplicateWithAggregate::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null deduplicate lowering plan");
    return plan->transform_up_with_new_output([&](const Ptr &p) -> std::optional<std::pair<Ptr, LogicalPlan::AttrMapping>> {
        const auto d = CurrentAccess::get().cast<const Deduplicate>(p);
        if (!d || d->child()->is_streaming()) return {};
        std::unordered_map<Expression::Ptr, PlanningBorrow<const Alias>, ExpressionHash, StructuralExpressionEquals> aliases;
        Aggregate::AggregateList outputs;
        const auto keys = d->keys();
        for (const auto &a : d->child()->output()) {
            const bool key = std::any_of(keys.begin(), keys.end(), [&](const auto &k) { return k->expr_id() == a->expr_id(); });
            if (key) outputs.push_back(a);
            else {
                auto found = aliases.find(a);
                if (found == aliases.end()) found = aliases.emplace(a, [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, backend()->first(a)->to_aggregate_expression(), a->name()); }()).first;
                outputs.push_back(found->second);
            }
        }
        Expression::Children groups(keys.begin(), keys.end());
        if (groups.empty()) groups.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value::INTEGER(1)); }());
        auto result = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, std::move(groups), std::move(outputs), d->child()); }();
        const auto old = d->output(), next = result->output(); LogicalPlan::AttrMapping mapping;
        for (size_t i = 0; i < old.size(); ++i) mapping.emplace_back(old[i], next[i]);
        return std::make_pair(result, std::move(mapping));
    });
}
LogicalPlan::Ptr ReplaceIntersectWithSemiJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null intersect lowering plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::INTERSECT); }, rule_id(),
        [&](const Ptr &p) -> std::optional<Ptr> {
            const auto s = CurrentAccess::get().cast<const Intersect>(p); if (!s || s->is_all()) return {};
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Distinct>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, s->left(), s->right(), [&] { auto access = CurrentAccess::get(); return NodeFactory<LeftSemi>::make(access); }(), join_condition(*s, *backend())); }()); }();
        });
}
LogicalPlan::Ptr ReplaceExceptWithAntiJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null except lowering plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::EXCEPT); }, rule_id(),
        [&](const Ptr &p) -> std::optional<Ptr> {
            const auto s = CurrentAccess::get().cast<const Except>(p); if (!s || s->is_all()) return {};
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Distinct>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, s->left(), s->right(), [&] { auto access = CurrentAccess::get(); return NodeFactory<LeftAnti>::make(access); }(), join_condition(*s, *backend())); }()); }();
        });
}
LogicalPlan::Ptr RewriteExceptAll::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EXCEPT ALL lowering plan");
    const auto result = plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::EXCEPT); }, rule_id(),
        [&](const Ptr &p) -> std::optional<Ptr> {
            const auto s = CurrentAccess::get().cast<const Except>(p); if (!s || !s->is_all()) return {};
            require_set_inputs(*s); const auto output = s->left()->output();
            backend()->validate_all_keys(output);
            auto left_marker = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, bigint(1), "vcol"); }(), right_marker = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, bigint(-1), "vcol"); }();
            auto united = [&] { auto access = CurrentAccess::get(); return NodeFactory<Union>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, prepend({left_marker}, output), s->left()); }(),
                [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, prepend({right_marker}, s->right()->output()), s->right()); }()); }();
            auto sum = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, backend()->sum(united->output()[0])->to_aggregate_expression(), "sum"); }();
            Aggregate::AggregateList aggregate_output(output.begin(), output.end()); aggregate_output.push_back(sum);
            auto grouped = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, Expression::Children(output.begin(), output.end()), std::move(aggregate_output), united); }();
            auto filtered = [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, backend()->comparison([&] { auto access = CurrentAccess::get(); return NodeFactory<GreaterThan>::make(access, sum->to_attribute(), bigint(0)); }()), grouped); }();
            auto access = CurrentAccess::get();
            // Convert only surviving positive counts before the row-local task boundary.
            auto count = NodeFactory<Alias>::make(access,
                backend()->checked_replication_count(sum->to_attribute()), "replication_count");
            auto projected = NodeFactory<Project>::make(access, prepend({count}, output), filtered);
            return replicate(count->to_attribute(), output, projected);
        });
    if (result == plan) return result;
    // Union widens nullability. Repair the complete rewritten plan, including
    // its ancestors and nested ALL operators, as required lowering metadata.
    // Correctness must not depend on an optional later nullability rule.
    auto access = CurrentAccess::get();
    return NodeFactory<UpdateAttributeNullability>::make(access)->apply(result);
}
LogicalPlan::Ptr RewriteIntersectAll::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null INTERSECT ALL lowering plan");
    const auto result = plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::INTERSECT); }, rule_id(),
        [&](const Ptr &p) -> std::optional<Ptr> {
            const auto s = CurrentAccess::get().cast<const Intersect>(p); if (!s || !s->is_all()) return {};
            require_set_inputs(*s); const auto output = s->left()->output();
            backend()->validate_all_keys(output);
            auto t1 = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, Literal::true_literal(), "vcol1"); }(), t2 = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, Literal::true_literal(), "vcol2"); }();
            auto n1 = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(duckdb::LogicalType::BOOLEAN)); }(), "vcol1"); }();
            auto n2 = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(duckdb::LogicalType::BOOLEAN)); }(), "vcol2"); }();
            auto united = [&] { auto access = CurrentAccess::get(); return NodeFactory<Union>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, prepend({t1, n2}, output), s->left()); }(),
                [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, prepend({n1, t2}, s->right()->output()), s->right()); }()); }();
            auto c1 = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, backend()->count(united->output()[0])->to_aggregate_expression(), "vcol1_count"); }();
            auto c2 = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, backend()->count(united->output()[1])->to_aggregate_expression(), "vcol2_count"); }();
            auto minimum = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<If>::make(access, backend()->comparison([&] { auto access = CurrentAccess::get(); return NodeFactory<GreaterThan>::make(access, c1->to_attribute(), c2->to_attribute()); }()), c2->to_attribute(), c1->to_attribute()); }(), "min_count"); }();
            auto grouped = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, Expression::Children(output.begin(), output.end()), prepend({c1, c2}, output), united); }();
            auto filtered = [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, backend()->comparison([&] { auto access = CurrentAccess::get(); return NodeFactory<GreaterThanOrEqual>::make(access, c1->to_attribute(), bigint(1)); }()),
                backend()->comparison([&] { auto access = CurrentAccess::get(); return NodeFactory<GreaterThanOrEqual>::make(access, c2->to_attribute(), bigint(1)); }())); }(), grouped); }();
            Project::ProjectList minimum_output(output.begin(), output.end());
            minimum_output.push_back(minimum);
            auto counted = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(minimum_output), filtered); }();
            return replicate(minimum->to_attribute(), output, counted);
        });
    if (result == plan) return result;
    // Union widens nullability. Repair the complete rewritten plan, including
    // its ancestors and nested ALL operators, as required lowering metadata.
    // Correctness must not depend on an optional later nullability rule.
    auto access = CurrentAccess::get();
    return NodeFactory<UpdateAttributeNullability>::make(access)->apply(result);
}
} // namespace lemo::catalyst
