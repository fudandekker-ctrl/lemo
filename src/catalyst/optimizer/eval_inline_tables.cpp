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
#include "cspark/catalyst/optimizer/eval_inline_tables.hpp"
namespace cspark::catalyst {
std::shared_ptr<const LocalRelation> EvalInlineTables::eval(const ResolvedInlineTable &table) const {
    return evaluator_->eval(table);
}
LogicalPlan::Ptr EvalInlineTables::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null inline table plan");
    return plan->transform_down_with_subqueries_and_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::INLINE_TABLE_EVAL);
    }, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto table = std::dynamic_pointer_cast<const ResolvedInlineTable>(node)) return eval(*table);
        return {};
    });
}
} // namespace cspark::catalyst
