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
#include "cspark/catalyst/analysis/resolver/metadata_resolver.hpp"
#include "cspark/catalyst/plans/logical/analysis_helper.hpp"
#include "cspark/catalyst/expressions/plan_expression.hpp"
#include <variant>
namespace cspark::catalyst {
MetadataResolver::GCArgs MetadataResolver::prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,PlanningBorrow<const RelationResolution> resolution,std::vector<PlanningBorrow<const ResolverExtension>> extensions,LookupCatalogSettings settings){
    auto base=prepare_base(access,catalog,resolution,std::move(settings));
    StoredExtensions stored;stored.reserve(extensions.size());for(const auto &extension:extensions){if(!extension)throw std::invalid_argument("null metadata extension");stored.push_back(access.member(extension));}
    auto prohibited=NodeFactory<ProhibitedResolver>::make(access);return {std::move(base),{std::move(stored),access.member(prohibited)}};
}
void MetadataResolver::resolve(const LogicalPlan::Ptr &root) const {
    if (!root) throw std::invalid_argument("null metadata traversal root");
    using Node = std::variant<LogicalPlan::Ptr, Expression::Ptr>;
    std::vector<Node> stack{Node{root}};
    while (!stack.empty()) {
        auto node = std::move(stack.back()); stack.pop_back();
        if (auto *plan = std::get_if<LogicalPlan::Ptr>(&node)) {
            if (auto relation = CurrentAccess::get().cast<const UnresolvedRelation>(*plan)) {
                auto id = relation_id_from_unresolved_relation(relation);
                if (!has_metadata(id)) {
                    auto metadata = AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] {
                        return relation_resolution()->resolve_relation(relation);
                    });
                    if (!metadata) metadata = try_delegate_resolution_to_extension(relation, *prohibited_resolver());
                    if (metadata) store_metadata(std::move(id), *metadata);
                }
            }
            for (const auto &child : (*plan)->children()) stack.emplace_back(child);
            for (const auto &child : (*plan)->inner_children())
                if (auto logical = CurrentAccess::get().cast<const LogicalPlan>(child)) stack.emplace_back(logical);
            for (const auto &expression : (*plan)->expressions()) stack.emplace_back(expression);
        } else {
            const auto &expression = std::get<Expression::Ptr>(node);
            for (const auto &child : expression->children()) stack.emplace_back(child);
            if (const auto plan_expression=CurrentAccess::get().cast<const PlanExpressionNode>(expression))
                if (auto logical = CurrentAccess::get().cast<const LogicalPlan>(plan_expression->plan_node())) stack.emplace_back(logical);
        }
    }
}
} // namespace cspark::catalyst
