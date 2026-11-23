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
#include "cspark/catalyst/optimizer/eliminate_outer_join.hpp"
#include "cspark/catalyst/optimizer/eliminate_distinct.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
#include <algorithm>

namespace cspark::catalyst {
EliminateOuterJoin::EliminateOuterJoin(EliminateOuterJoinOptions options)
    : Rule("org.apache.spark.sql.catalyst.optimizer.EliminateOuterJoin"), options_(std::move(options)) {
    if (!options_.evaluate) throw std::invalid_argument("EliminateOuterJoin requires native constant evaluation");
}
bool EliminateOuterJoin::can_filter_out_null(const Expression::Ptr &expression) const {
    if (!expression->deterministic() || SubqueryExpression<LogicalPlan>::has_correlated_subquery(*expression)) return false;
    const auto bound = BindReferences::bind_reference(expression, AttributeSeq(expression->references().to_seq()));
    if (bound->exists([](const auto &node) {
            return dynamic_cast<const detail::UnevaluableMarker *>(node.get()) != nullptr;
        })) return false;
    // Replace only this input row, after binding and the source Unevaluable guard.
    // Evaluation, native type semantics and recoverable error classification stay
    // in the existing DuckDB service; the optimizer never evaluates row values.
    const auto null_input = bound->transform([](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        const auto reference = std::dynamic_pointer_cast<const BoundReference>(node);
        if (!reference) return {};
        if (!reference->nullable())
            throw std::logic_error("unsupported nonnullable all-null input qualification in EliminateOuterJoin");
        return std::make_shared<Literal>(duckdb::Value(reference->data_type()), reference->type_annotations());
    });
    const auto result = options_.evaluate(null_input);
    if (result.error() || !result.value()) return false;
    const auto &value = *result.value();
    if (value.type() != duckdb::LogicalType::BOOLEAN)
        throw std::logic_error("outer join predicate evaluation must return BOOLEAN");
    return value.IsNull() || !value.GetValue<bool>();
}
JoinType::Ptr EliminateOuterJoin::build_new_join_type(const Filter &filter, const Join &join) const {
    auto conditions = split_conjunctive_predicates(filter.condition());
    const auto constraints = filter.constraints(options_.constraints);
    for (const auto &constraint : constraints.iterator()) conditions.push_back(constraint);
    Expression::Children left_conditions, right_conditions;
    for (const auto &condition : conditions) {
        if (condition->references().subset_of(join.left()->output_set())) left_conditions.push_back(condition);
        if (condition->references().subset_of(join.right()->output_set())) right_conditions.push_back(condition);
    }
    std::optional<bool> left_result, right_result;
    const auto left = [&] {
        if (!left_result) left_result = std::any_of(left_conditions.begin(), left_conditions.end(),
            [&](const auto &condition) { return can_filter_out_null(condition); });
        return *left_result;
    };
    const auto right = [&] {
        if (!right_result) right_result = std::any_of(right_conditions.begin(), right_conditions.end(),
            [&](const auto &condition) { return can_filter_out_null(condition); });
        return *right_result;
    };
    const auto &type = join.join_type();
    if (dynamic_cast<const RightOuter *>(type.get()) && left()) return std::make_shared<Inner>();
    if (dynamic_cast<const LeftOuter *>(type.get()) && right()) return std::make_shared<Inner>();
    if (dynamic_cast<const FullOuter *>(type.get())) {
        if (left() && right()) return std::make_shared<Inner>();
        if (left()) return std::make_shared<LeftOuter>();
        if (right()) return std::make_shared<RightOuter>();
    }
    return type;
}
bool EliminateOuterJoin::all_duplicate_agnostic(const Aggregate &aggregate) {
    if (aggregate.group_only()) return true;
    std::vector<std::shared_ptr<const AggregateExpression>> calls;
    for (const auto &expression : aggregate.aggregate_expressions()) expression->foreach([&](const auto &node) {
        if (const auto call = std::dynamic_pointer_cast<const AggregateExpression>(node)) calls.push_back(call);
    });
    return std::all_of(calls.begin(), calls.end(), [](const auto &call) {
        return call->is_distinct() || EliminateDistinct::is_duplicate_agnostic(*call->aggregate_function());
    });
}
LogicalPlan::Ptr EliminateOuterJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null EliminateOuterJoin plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::OUTER_JOIN);
    }, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto filter = std::dynamic_pointer_cast<const Filter>(node)) {
            const auto join = std::dynamic_pointer_cast<const Join>(filter->child());
            if (join && (dynamic_cast<const LeftOuter *>(join->join_type().get()) ||
                    dynamic_cast<const RightOuter *>(join->join_type().get()) ||
                    dynamic_cast<const FullOuter *>(join->join_type().get()))) {
                const auto type = build_new_join_type(*filter, *join);
                if (type == join->join_type()) return node;
                auto replacement = CurrentOrigin::with_origin(join->origin(), [&] {
                    return std::make_shared<Join>(join->left(), join->right(), type, join->condition(), join->hint());
                });
                replacement->copy_tags_from(*join);
                return filter->with_new_children({replacement});
            }
        }
        if (const auto aggregate = std::dynamic_pointer_cast<const Aggregate>(node)) {
            const auto project = std::dynamic_pointer_cast<const Project>(aggregate->child());
            const auto join = std::dynamic_pointer_cast<const Join>(project ? project->child() : aggregate->child());
            if (join) {
                Ptr retained;
                if (dynamic_cast<const LeftOuter *>(join->join_type().get())) retained = join->left();
                else if (dynamic_cast<const RightOuter *>(join->join_type().get())) retained = join->right();
                if (retained) {
                    if (project) {
                        if (std::all_of(project->project_list().begin(), project->project_list().end(),
                                [](const auto &expression) { return expression->deterministic(); }) &&
                                project->references().subset_of(retained->output_set()) && all_duplicate_agnostic(*aggregate))
                            return aggregate->with_new_children({project->with_new_children({retained})});
                    } else if (aggregate->references().subset_of(retained->output_set()) && all_duplicate_agnostic(*aggregate)) {
                        return aggregate->with_new_children({retained});
                    }
                }
            }
        }
        if (const auto project = std::dynamic_pointer_cast<const Project>(node)) {
            const auto join = std::dynamic_pointer_cast<const Join>(project->child());
            if (!join) return {};
            const auto keys = ExtractEquiJoinKeys::unapply(*join, options_.distinct_keys.default_literal);
            if (!keys) return {};
            Ptr retained, unique_side;
            Expression::Children unique_keys;
            if (dynamic_cast<const LeftOuter *>(keys->join_type.get())) {
                retained = keys->left; unique_side = keys->right; unique_keys = keys->right_keys;
            } else if (dynamic_cast<const RightOuter *>(keys->join_type.get())) {
                retained = keys->right; unique_side = keys->left; unique_keys = keys->left_keys;
            }
            if (retained) {
                const ExpressionSet key_set(std::move(unique_keys));
                const auto distinct = unique_side->distinct_keys(options_.distinct_keys);
                const bool unique = std::any_of(distinct.begin(), distinct.end(), [&](const auto &key) {
                    const auto parts = key.iterator();
                    return std::all_of(parts.begin(), parts.end(), [&](const auto &part) { return key_set.contains(part); });
                });
                if (unique && project->references().subset_of(retained->output_set()))
                    return project->with_new_children({retained});
            }
        }
        return {};
    });
}
} // namespace cspark::catalyst
