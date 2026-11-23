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
        Expression::Ptr equality = backend.comparison(std::make_shared<EqualNullSafe>(left[i], right[i]));
        result = result ? Expression::Ptr(std::make_shared<And>(*result, equality)) : equality;
    }
    return result;
}
auto bigint(int64_t value) { return std::make_shared<Literal>(duckdb::Value::BIGINT(value)); }
Project::ProjectList prepend(Project::ProjectList extra, const LogicalPlan::Attributes &output) {
    extra.insert(extra.end(), output.begin(), output.end()); return extra;
}
LogicalPlan::Ptr replicate(const AttributePtr &count, const LogicalPlan::Attributes &output, LogicalPlan::Ptr child) {
    Expression::Children arguments{count}; arguments.insert(arguments.end(), output.begin(), output.end());
    auto generated = std::make_shared<Generate>(std::make_shared<ReplicateRows>(std::move(arguments)), std::vector<int32_t>{}, false,
        std::optional<std::string>{}, output, std::move(child));
    return std::make_shared<Project>(Project::ProjectList(output.begin(), output.end()), generated);
}
}
LogicalPlan::Ptr ReplaceDeduplicateWithAggregate::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null deduplicate lowering plan");
    return plan->transform_up_with_new_output([&](const Ptr &p) -> std::optional<std::pair<Ptr, LogicalPlan::AttrMapping>> {
        const auto d = std::dynamic_pointer_cast<const Deduplicate>(p);
        if (!d || d->child()->is_streaming()) return {};
        std::unordered_map<Expression::Ptr, std::shared_ptr<const Alias>, ExpressionHash, StructuralExpressionEquals> aliases;
        Aggregate::AggregateList outputs;
        for (const auto &a : d->child()->output()) {
            const bool key = std::any_of(d->keys().begin(), d->keys().end(), [&](const auto &k) { return k->expr_id() == a->expr_id(); });
            if (key) outputs.push_back(a);
            else {
                auto found = aliases.find(a);
                if (found == aliases.end()) found = aliases.emplace(a, std::make_shared<Alias>(backend_->first(a)->to_aggregate_expression(), a->name())).first;
                outputs.push_back(found->second);
            }
        }
        Expression::Children groups(d->keys().begin(), d->keys().end());
        if (groups.empty()) groups.push_back(std::make_shared<Literal>(duckdb::Value::INTEGER(1)));
        auto result = std::make_shared<Aggregate>(std::move(groups), std::move(outputs), d->child());
        const auto old = d->output(), next = result->output(); LogicalPlan::AttrMapping mapping;
        for (size_t i = 0; i < old.size(); ++i) mapping.emplace_back(old[i], next[i]);
        return std::make_pair(result, std::move(mapping));
    });
}
LogicalPlan::Ptr ReplaceIntersectWithSemiJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null intersect lowering plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::INTERSECT); }, rule_id(),
        [&](const Ptr &p) -> std::optional<Ptr> {
            const auto s = std::dynamic_pointer_cast<const Intersect>(p); if (!s || s->is_all()) return {};
            return std::make_shared<Distinct>(std::make_shared<Join>(s->left(), s->right(), std::make_shared<LeftSemi>(), join_condition(*s, *backend_)));
        });
}
LogicalPlan::Ptr ReplaceExceptWithAntiJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null except lowering plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::EXCEPT); }, rule_id(),
        [&](const Ptr &p) -> std::optional<Ptr> {
            const auto s = std::dynamic_pointer_cast<const Except>(p); if (!s || s->is_all()) return {};
            return std::make_shared<Distinct>(std::make_shared<Join>(s->left(), s->right(), std::make_shared<LeftAnti>(), join_condition(*s, *backend_)));
        });
}
LogicalPlan::Ptr RewriteExceptAll::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EXCEPT ALL lowering plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::EXCEPT); }, rule_id(),
        [&](const Ptr &p) -> std::optional<Ptr> {
            const auto s = std::dynamic_pointer_cast<const Except>(p); if (!s || !s->is_all()) return {};
            require_set_inputs(*s); const auto output = s->left()->output();
            backend_->validate_all_keys(output);
            auto left_marker = std::make_shared<Alias>(bigint(1), "vcol"), right_marker = std::make_shared<Alias>(bigint(-1), "vcol");
            auto united = std::make_shared<Union>(std::make_shared<Project>(prepend({left_marker}, output), s->left()),
                std::make_shared<Project>(prepend({right_marker}, s->right()->output()), s->right()));
            auto sum = std::make_shared<Alias>(backend_->sum(united->output()[0])->to_aggregate_expression(), "sum");
            Aggregate::AggregateList aggregate_output(output.begin(), output.end()); aggregate_output.push_back(sum);
            auto grouped = std::make_shared<Aggregate>(Expression::Children(output.begin(), output.end()), std::move(aggregate_output), united);
            auto filtered = std::make_shared<Filter>(backend_->comparison(std::make_shared<GreaterThan>(sum->to_attribute(), bigint(0))), grouped);
            return replicate(sum->to_attribute(), output, filtered);
        });
}
LogicalPlan::Ptr RewriteIntersectAll::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null INTERSECT ALL lowering plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::INTERSECT); }, rule_id(),
        [&](const Ptr &p) -> std::optional<Ptr> {
            const auto s = std::dynamic_pointer_cast<const Intersect>(p); if (!s || !s->is_all()) return {};
            require_set_inputs(*s); const auto output = s->left()->output();
            backend_->validate_all_keys(output);
            auto t1 = std::make_shared<Alias>(Literal::true_literal(), "vcol1"), t2 = std::make_shared<Alias>(Literal::true_literal(), "vcol2");
            auto n1 = std::make_shared<Alias>(std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN)), "vcol1");
            auto n2 = std::make_shared<Alias>(std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN)), "vcol2");
            auto united = std::make_shared<Union>(std::make_shared<Project>(prepend({t1, n2}, output), s->left()),
                std::make_shared<Project>(prepend({n1, t2}, s->right()->output()), s->right()));
            auto c1 = std::make_shared<Alias>(backend_->count(united->output()[0])->to_aggregate_expression(), "vcol1_count");
            auto c2 = std::make_shared<Alias>(backend_->count(united->output()[1])->to_aggregate_expression(), "vcol2_count");
            auto minimum = std::make_shared<Alias>(std::make_shared<If>(backend_->comparison(std::make_shared<GreaterThan>(c1->to_attribute(), c2->to_attribute())), c2->to_attribute(), c1->to_attribute()), "min_count");
            auto grouped = std::make_shared<Aggregate>(Expression::Children(output.begin(), output.end()), prepend({c1, c2}, output), united);
            auto filtered = std::make_shared<Filter>(std::make_shared<And>(backend_->comparison(std::make_shared<GreaterThanOrEqual>(c1->to_attribute(), bigint(1))),
                backend_->comparison(std::make_shared<GreaterThanOrEqual>(c2->to_attribute(), bigint(1)))), grouped);
            Project::ProjectList minimum_output(output.begin(), output.end());
            minimum_output.push_back(minimum);
            auto counted = std::make_shared<Project>(std::move(minimum_output), filtered);
            return replicate(minimum->to_attribute(), output, counted);
        });
}
} // namespace cspark::catalyst
