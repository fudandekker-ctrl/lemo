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
#include "cspark/catalyst/analysis/resolve_expressions_with_name_placeholders.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr ResolveExpressionsWithNamePlaceholders::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null name placeholder resolution plan");
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::ARRAYS_ZIP) || bits.contains_pattern(TreePattern::CREATE_NAMED_STRUCT);
    }, rule_id(), [](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
        // The permanent ArraysZip node and native binding have not been ported.
        if (expression->has_own_pattern(TreePattern::ARRAYS_ZIP))
            throw UnsupportedAnalysisPath("ResolveExpressionsWithNamePlaceholders ArraysZip descriptor unavailable");
        const auto structure = CurrentAccess::get().cast<const CreateNamedStruct>(expression);
        if (!structure || structure->resolved()) return {};
        const auto children_view = structure->children();
        Expression::Children children(children_view.begin(), children_view.end());
        for (size_t i = 0; i + 1 < children.size(); i += 2) {
            const auto value = CurrentAccess::get().cast<const NamedExpression>(children[i + 1]);
            if (CurrentAccess::get().cast<const NamePlaceholder>(children[i]) && value && value->resolved())
                children[i] = [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(value->name())); }();
        }
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<CreateNamedStruct>::make(access, std::move(children)); }();
    });
}
} // namespace cspark::catalyst
