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
#include "cspark/catalyst/optimizer/remove_redundant_aliases.hpp"
#include "cspark/catalyst/plans/logical/subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"

namespace cspark::catalyst {
RemoveRedundantAliases::Mapping::Entries RemoveRedundantAliases::create_attribute_mapping(
    const Ptr &current, const Ptr &next) {
    Mapping::Entries result;
    const auto before = current->output(), after = next->output();
    for (size_t i = 0; i < std::min(before.size(), after.size()); ++i)
        if (!before[i]->semantic_equals(*after[i])) result.emplace_back(before[i], after[i]);
    return result;
}
Expression::Ptr RemoveRedundantAliases::remove_redundant_alias(
    const Expression::Ptr &expression, const AttributeSet &excluded) {
    const auto alias = CurrentAccess::get().cast<const Alias>(expression);
    if (!alias) return expression;
    const auto attribute = CurrentAccess::get().cast<const Attribute>(alias->child());
    if (attribute && (alias->metadata() == Metadata{} || alias->metadata() == attribute->metadata()) &&
        alias->name() == attribute->name() && !excluded.contains(*attribute) && !excluded.contains(*alias))
        return attribute;
    return expression;
}
LogicalPlan::Ptr RemoveRedundantAliases::remove_redundant_aliases(const Ptr &plan, const AttributeSet &excluded) const {
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::ALIAS)) return plan;
    if (const auto subquery = CurrentAccess::get().cast<const Subquery>(plan))
        return plan->map_children([&](const Ptr &child) {
            return remove_redundant_aliases(child, excluded.united(subquery->child()->output_set()));
        });
    if (const auto join = CurrentAccess::get().cast<const Join>(plan)) {
        // Deliberately sequential: right-side exclusion depends on the new left.
        auto left = remove_redundant_aliases(join->left(), excluded.united(join->right()->output_set()));
        auto right = remove_redundant_aliases(join->right(), excluded.united(left->output_set()));
        auto entries = create_attribute_mapping(join->left(), left);
        auto right_entries = create_attribute_mapping(join->right(), right);
        entries.insert(entries.end(), right_entries.begin(), right_entries.end());
        const Mapping mapping(std::move(entries));
        auto node = plan->with_new_children({left, right});
        return node->transform_expressions([&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            if (const auto attribute = CurrentAccess::get().cast<const Attribute>(expression)) return mapping.get(*attribute);
            return {};
        });
    }
    if (const auto set = CurrentAccess::get().cast<const Union>(plan)) {
        bool first = true;
        return plan->map_children([&](const Ptr &child) {
            if (first) {
                first = false;
                return remove_redundant_aliases(child, excluded.united(child->output_set()));
            }
            return remove_redundant_aliases(child, excluded.difference(set->children().front()->output_set()));
        });
    }
    AttributeSet subquery_attributes;
    if (exclude_subquery_refs_value()) for (const auto &expression : plan->expressions())
        expression->foreach([&](const Expression::Ptr &node) {
            if (const auto subquery = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(node))
                subquery_attributes = subquery_attributes.united(subquery->references());
        });
    Mapping::Entries entries;
    auto node = plan->map_children([&](const Ptr &child) {
        auto rewritten = remove_redundant_aliases(child, excluded.united(subquery_attributes));
        auto changes = create_attribute_mapping(child, rewritten);
        entries.insert(entries.end(), changes.begin(), changes.end());
        return rewritten;
    });
    const Mapping mapping(std::move(entries));
    const bool clean = CurrentAccess::get().cast<const Project>(plan) || CurrentAccess::get().cast<const Aggregate>(plan) ||
        CurrentAccess::get().cast<const Window>(plan);
    return node->map_expressions([&](const Expression::Ptr &expression) {
        auto rewritten = expression->transform([&](const Expression::Ptr &part) -> std::optional<Expression::Ptr> {
            if (const auto attribute = CurrentAccess::get().cast<const Attribute>(part))
                if (auto replacement = mapping.get(*attribute)) return (*replacement)->with_name(attribute->name());
            return {};
        });
        return clean ? remove_redundant_alias(rewritten, excluded) : rewritten;
    });
}
LogicalPlan::Ptr RemoveRedundantAliases::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("RemoveRedundantAliases: null plan");
    return remove_redundant_aliases(plan, {});
}
} // namespace cspark::catalyst
