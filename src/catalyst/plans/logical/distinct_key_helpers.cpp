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
#include "cspark/catalyst/plans/logical/detail/distinct_key_helpers.hpp"
#include <unordered_map>

namespace cspark::catalyst::detail {
namespace {
bool subset_of(const ExpressionSet &left, const ExpressionSet &right) {
    for (const auto &expression : left.iterator()) if (!right.contains(expression)) return false;
    return true;
}
}
DistinctKeys add_distinct_key(const DistinctKeys &keys, ExpressionSet new_expression_set) {
    for (const auto &key : keys) if (subset_of(key, new_expression_set)) return keys;
    DistinctKeys result;
    for (const auto &key : keys) if (!subset_of(new_expression_set, key)) result.insert(key);
    result.insert(std::move(new_expression_set));
    return result;
}
DistinctKeys project_distinct_keys(const DistinctKeys &keys,
        const std::vector<std::shared_ptr<const NamedExpression>> &project_list) {
    std::vector<Expression::Ptr> output;
    std::unordered_map<Expression::Ptr, std::shared_ptr<const Alias>, ExpressionHash, StructuralExpressionEquals> aliases;
    for (const auto &expression : project_list) {
        output.push_back(expression->to_attribute());
        if (auto alias = std::dynamic_pointer_cast<const Alias>(expression); alias && alias->child()->deterministic()) {
            aliases.insert_or_assign(alias->child()->canonicalized(), std::move(alias));
        }
    }
    const ExpressionSet output_set(std::move(output));
    DistinctKeys result;
    if (!aliases.empty()) {
        for (const auto &key : keys) {
            auto rewritten = key.map([&](const Expression::Ptr &expression) {
                return expression->transform([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
                    const auto found = aliases.find(node->canonicalized());
                    if (found == aliases.end()) return {};
                    return found->second->to_attribute();
                });
            });
            if (subset_of(rewritten, output_set)) result.insert(std::move(rewritten));
        }
    }
    for (const auto &key : keys) if (subset_of(key, output_set)) result.insert(key);
    return result;
}
} // namespace cspark::catalyst::detail
