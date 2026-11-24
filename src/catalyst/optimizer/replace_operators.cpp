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
#include "cspark/catalyst/optimizer/replace_operators.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/replicate_rows.hpp"
#include <unordered_map>
namespace cspark::catalyst {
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
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::EXCEPT); }, rule_id(),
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
            return replicate(sum->to_attribute(), output, filtered);
        });
}
LogicalPlan::Ptr RewriteIntersectAll::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null INTERSECT ALL lowering plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::INTERSECT); }, rule_id(),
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
}
} // namespace cspark::catalyst
