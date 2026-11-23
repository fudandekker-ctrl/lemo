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
#pragma once
#include "cspark/catalyst/analysis/resolver/resolves_expression_children.hpp"
#include "cspark/catalyst/analysis/resolver/expression_resolver_tags.hpp"
namespace cspark::catalyst {
class ProducesUnresolvedSubtree : public ResolvesExpressionChildren {
protected:
    template<class F, class Body>
    Expression::Ptr with_resolved_subtree(const Expression::Ptr &expression,
                                          F &&expression_resolver, Body &&body) const {
        if (!expression) throw std::invalid_argument("null subtree source expression");
        for (const auto &child : expression->children()) {
            child->set_tag_value(expression_resolver_tags::SINGLE_PASS_SUBTREE_BOUNDARY,
                                 std::monostate{});
        }
        // Like the source, do not resolve the replacement root or roll tags
        // back on failure. A failing one-shot resolver must be discarded.
        Expression::Ptr result = std::forward<Body>(body)();
        return with_resolved_children(result, std::forward<F>(expression_resolver));
    }
};
} // namespace cspark::catalyst
