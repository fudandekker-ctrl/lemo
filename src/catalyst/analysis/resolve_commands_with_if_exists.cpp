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
#include "cspark/catalyst/analysis/resolve_commands_with_if_exists.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"
#include "cspark/catalyst/plans/logical/v2_resolution_plans.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr ResolveCommandsWithIfExists::apply(const Ptr &plan) const {
    if(!plan)throw std::invalid_argument("null ResolveCommandsWithIfExists plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::COMMAND);
    },unknown_rule_id,[](const Ptr &node)->std::optional<Ptr> {
        if(const auto *uncache=dynamic_cast<const UncacheTable *>(node.get());uncache&&uncache->if_exists()) {
            if(const auto *relation=dynamic_cast<const UnresolvedRelation *>(uncache->table().get()))
                return std::make_shared<NoopCommand>("UNCACHE TABLE",relation->multipart_identifier());
        }
        if(const auto *drop=dynamic_cast<const DropFunction *>(node.get());drop&&drop->if_exists()) {
            if(const auto *function=dynamic_cast<const UnresolvedFunctionName *>(drop->child().get()))
                return std::make_shared<NoopCommand>("DROP FUNCTION",function->multipart_identifier());
        }
        return {};
    });
}
} // namespace cspark::catalyst
