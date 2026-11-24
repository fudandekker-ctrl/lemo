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
#include "cspark/catalyst/expressions/alias_helper.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"

namespace cspark::catalyst {
AliasHelper::AliasMap AliasHelper::get_alias_map(const std::vector<NamedPtr> &expressions) {
    AliasMap::Entries aliases;
    for (const auto &expression : expressions) {
        if (auto alias = execution::CurrentAccess::get().cast<const Alias>(expression)) aliases.emplace_back(alias->to_attribute(), alias);
    }
    return AliasMap(std::move(aliases));
}
Expression::Ptr AliasHelper::replace_alias(const Expression::Ptr &expression, const AliasMap &aliases) {
    if (!expression) throw std::invalid_argument("null alias replacement expression");
    return trim_aliases(expression->transform_up([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        if (const auto *attribute = dynamic_cast<const Attribute *>(node.operator->()))
            if (const auto alias = aliases.get(*attribute)) return *alias;
        return {};
    }));
}
AliasHelper::NamedPtr AliasHelper::replace_alias_but_keep_name(const NamedPtr &expression, const AliasMap &aliases) {
    if (auto attribute = execution::CurrentAccess::get().cast<const Attribute>(expression)) {
        if (auto alias = aliases.get(*attribute)) return (*alias)->with_name(attribute->name());
        return attribute;
    }
    // Replacements are not traversed again: a definition may legitimately
    // refer to an attribute with the same ExprId as the alias output.
    auto result = expression->map_children([&](const Expression::Ptr &child) {
        return child->transform_up([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
            if (auto attribute = execution::CurrentAccess::get().cast<const Attribute>(node)) {
                if (auto alias = aliases.get(*attribute)) return (*alias)->child();
            }
            return {};
        });
    });
    auto named = execution::CurrentAccess::get().cast<const NamedExpression>(result);
    if (!named) throw std::logic_error("AliasHelper replacement lost NamedExpression shape");
    return named;
}
Expression::Ptr AliasHelper::trim_aliases(const Expression::Ptr &expression) {
    if (!expression) throw std::invalid_argument("null alias trimming expression");
    if (auto alias = execution::CurrentAccess::get().cast<const Alias>(expression)) return trim_aliases(alias->child());
    if (auto alias = execution::CurrentAccess::get().cast<const MultiAlias>(expression)) return trim_aliases(alias->child());
    if (dynamic_cast<const CreateNamedStruct *>(expression.operator->())) {
        return expression->map_children([](const Expression::Ptr &child) {
            if (auto alias = execution::CurrentAccess::get().cast<const Alias>(child); alias && !alias->metadata().empty())
                return child;
            return trim_aliases(child);
        });
    }
    return expression->map_children([](const Expression::Ptr &child) { return trim_aliases(child); });
}
Expression::Ptr AliasHelper::trim_non_top_level_aliases(const Expression::Ptr &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression) throw std::invalid_argument("null top-level alias trimming expression");
    if (auto alias = execution::CurrentAccess::get().cast<const Alias>(expression)) {
        const auto metadata = alias->metadata();
        auto result = NodeFactory<Alias>::make(access, trim_aliases(alias->child()), alias->name(), alias->expr_id(),
            alias->qualifier(), metadata, alias->non_inheritable_metadata_keys());
        result->copy_tags_from(*alias); return result;
    }
    if (auto alias = execution::CurrentAccess::get().cast<const MultiAlias>(expression))
        return alias->with_new_children({trim_aliases(alias->child())});
    return trim_aliases(expression);
}
} // namespace cspark::catalyst
