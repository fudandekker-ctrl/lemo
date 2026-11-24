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
#include "cspark/catalyst/analysis/resolve_natural_and_using_join.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/metadata_attribute.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <unordered_map>
namespace cspark::catalyst {
using Attributes = LogicalPlan::Attributes;
LogicalPlan::Ptr ResolveNaturalAndUsingJoin::common_natural_join_processing(
        const Ptr &left, const Ptr &right, const JoinType::Ptr &type, const std::vector<std::string> &names,
        std::optional<Expression::Ptr> condition, const JoinHint &hint) const {
    const auto left_output = left->output(), right_output = right->output();
    const auto keys = [&](const Attributes &output, const std::string &side) {
        Attributes result;
        for (const auto &name : names) {
            auto found = std::find_if(output.begin(), output.end(), [&](const auto &attribute) { return resolver_value()(attribute->name(), name); });
            if (found == output.end()) {
                std::vector<std::string> suggestions;
                for (const auto &attribute : output) suggestions.push_back(attribute->name());
                std::sort(suggestions.begin(), suggestions.end());
                throw QueryCompilationErrors::unresolved_using_col_for_join_error(name, suggestions, side);
            }
            result.push_back(*found);
        }
        return result;
    };
    // Resolve the complete left key sequence before the complete right sequence.
    const auto left_keys = keys(left_output, "left"), right_keys = keys(right_output, "right");
    for (size_t i = 0; i < left_keys.size(); ++i) {
        Expression::Ptr equality = [&] { auto access = CurrentAccess::get(); return NodeFactory<EqualTo>::make(access, left_keys[i], right_keys[i]); }();
        condition = condition ? [&] { auto access = CurrentAccess::get(); return NodeFactory<And>::make(access, *condition, equality); }() : equality;
    }
    const auto unique = [](const Attributes &output, const Attributes &keys) {
        Attributes result;
        for (const auto &attribute : output) {
            if (std::none_of(keys.begin(), keys.end(), [&](const auto &key) { return key->fast_equals(*attribute); })) result.push_back(attribute);
        }
        return result;
    };
    const auto nullable = [](Attributes attributes) {
        for (auto &attribute : attributes) attribute = attribute->with_nullability(true);
        return attributes;
    };
    const auto append = [](auto &target, const auto &items) { target.insert(target.end(), items.begin(), items.end()); };
    const auto left_unique = unique(left_output, left_keys), right_unique = unique(right_output, right_keys);
    Project::ProjectList projected;
    Attributes hidden;
    if (CurrentAccess::get().cast<const LeftOuter>(type)) {
        append(projected, left_keys); append(projected, left_unique); append(projected, nullable(right_unique)); hidden = nullable(right_keys);
    } else if (LeftExistence::unapply(type)) {
        append(projected, left_keys); append(projected, left_unique);
    } else if (CurrentAccess::get().cast<const RightOuter>(type)) {
        append(projected, right_keys); append(projected, nullable(left_unique)); append(projected, right_unique); hidden = nullable(left_keys);
    } else if (CurrentAccess::get().cast<const FullOuter>(type)) {
        for (size_t i = 0; i < left_keys.size(); ++i) {
            projected.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, [&] { auto access = CurrentAccess::get(); return NodeFactory<Coalesce>::make(access, Expression::Children{
                left_keys[i]->with_nullability(true), right_keys[i]->with_nullability(true)}); }(), left_keys[i]->name()); }());
        }
        append(projected, nullable(left_unique)); append(projected, nullable(right_unique));
        hidden = nullable(left_keys); append(hidden, nullable(right_keys));
    } else if (CurrentAccess::get().cast<const InnerLike>(type)) {
        append(projected, left_keys); append(projected, left_unique); append(projected, right_unique); hidden = right_keys;
    } else {
        // QueryExecutionErrors.unsupportedNaturalJoinTypeError is an internal-error guard.
        throw CatalystInternalError("Unsupported natural join type " + type->to_string(), CurrentOrigin::get());
    }
    auto join = [&] { auto access = CurrentAccess::get(); return NodeFactory<Join>::make(access, left, right, type, condition, hint); }();
    auto project = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, projected, join); }();
    for (auto &attribute : hidden) attribute = MetadataColumnHelper(attribute).mark_as_qualified_access_only();
    for (const auto &attribute : join->metadata_output()) {
        if (MetadataColumnHelper(attribute).qualified_access_only()) hidden.push_back(attribute);
    }
    project->set_tag_value(Project::hidden_output_tag, hidden);
    return project;
}
LogicalPlan::Ptr ResolveNaturalAndUsingJoin::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null natural/using join plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::NATURAL_LIKE_JOIN); },
        rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
            const auto join = CurrentAccess::get().cast<const Join>(node);
            if (!join) return {};
            Ptr project;
            if (const auto using_join = CurrentAccess::get().cast<const UsingJoin>(join->join_type())) {
                if (!join->left()->resolved() || !join->right()->resolved() || !join->duplicate_resolved()) return {};
                project = common_natural_join_processing(join->left(), join->right(), using_join->type(), using_join->using_columns(), {}, join->hint());
            } else if (const auto natural = CurrentAccess::get().cast<const NaturalJoin>(join->join_type())) {
                if (!join->resolved_except_natural()) return {};
                // Scala Seq.intersect uses exact names, left order and minimum duplicate counts.
                std::unordered_map<std::string, size_t> counts;
                for (const auto &attribute : join->right()->output()) ++counts[attribute->name()];
                std::vector<std::string> names;
                for (const auto &attribute : join->left()->output()) {
                    auto found = counts.find(attribute->name());
                    if (found != counts.end() && found->second) { names.push_back(attribute->name()); --found->second; }
                }
                project = common_natural_join_processing(join->left(), join->right(), natural->type(), names, join->condition(), join->hint());
            } else return {};
            if (const auto id = join->get_tag_value(LogicalPlan::plan_id_tag)) project->set_tag_value(LogicalPlan::plan_id_tag, *id);
            return project;
        });
}
} // namespace cspark::catalyst
