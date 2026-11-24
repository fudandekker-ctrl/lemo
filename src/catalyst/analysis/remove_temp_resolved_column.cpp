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
#include "cspark/catalyst/analysis/remove_temp_resolved_column.hpp"
#include "cspark/catalyst/analysis/temp_resolved_column.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr RemoveTempResolvedColumn::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null temporary-column cleanup plan");
    return plan->resolve_expressions_with_pruning([](const TreePatternBits &bits){return bits.contains_pattern(TreePattern::TEMP_RESOLVED_COLUMN);},unknown_rule_id,
        [](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
            if(const auto temp=CurrentAccess::get().cast<const TempResolvedColumn>(e)) {
                if(temp->has_tried())return [&] { auto access = CurrentAccess::get(); return NodeFactory<UnresolvedAttribute>::make(access, temp->name_parts()); }();
                return temp->child();
            }
            return {};
        });
}
} // namespace cspark::catalyst
