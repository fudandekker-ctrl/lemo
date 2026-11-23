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
#include "cspark/catalyst/analysis/resolver/relation_metadata_provider.hpp"
#include "cspark/catalyst/analysis/resolver/bridged_relation_metadata_provider.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
namespace cspark::catalyst {
RelationMetadataProvider::RelationMetadataProvider(std::shared_ptr<CatalogManager> catalog,
    RelationResolution &resolution, LookupCatalogSettings settings)
    : LookupCatalog(std::move(settings)), catalog_manager_(std::move(catalog)), relation_resolution_(resolution) {
    if (!catalog_manager_) throw std::invalid_argument("null metadata provider catalog");
}
RelationId RelationMetadataProvider::relation_id_from_unresolved_relation(
    const std::shared_ptr<const UnresolvedRelation> &relation) const {
    if (!relation) throw std::invalid_argument("null relation identity input");
    auto resolved = catalog_and_identifier(relation_resolution_.expand_identifier(relation->multipart_identifier()));
    if (!resolved) throw AnalysisException("TABLE_OR_VIEW_NOT_FOUND", "42P01",
        {{"relationName", quote_resolution_name(relation->multipart_identifier())}}, relation->origin(), "Table or view not found");
    auto parts = resolved->second->name_space();
    parts.insert(parts.begin(), resolved->first->name()); parts.push_back(resolved->second->name());
    return {std::move(parts), relation->options(), relation->is_streaming()};
}
std::optional<LogicalPlan::Ptr> RelationMetadataProvider::get_relation_with_resolved_metadata(
    const std::shared_ptr<const UnresolvedRelation> &relation) const {
    auto found = relations_with_resolved_metadata_.find(relation_id_from_unresolved_relation(relation));
    if (found == relations_with_resolved_metadata_.end() || !found->second) return {};
    return found->second;
}
BridgedRelationMetadataProvider::BridgedRelationMetadataProvider(std::shared_ptr<CatalogManager> catalog,
    RelationResolution &resolution, std::shared_ptr<AnalyzerBridgeState> bridge, LookupCatalogSettings settings)
    : RelationMetadataProvider(std::move(catalog), resolution, std::move(settings)), analyzer_bridge_state_(std::move(bridge)) {
    if (!analyzer_bridge_state_) throw std::invalid_argument("null AnalyzerBridgeState");
    update_relations_with_resolved_metadata();
}
void BridgedRelationMetadataProvider::resolve(const LogicalPlan::Ptr &) { update_relations_with_resolved_metadata(); }
void BridgedRelationMetadataProvider::update_relations_with_resolved_metadata() {
    for (const auto &entry : analyzer_bridge_state_->relations_with_resolved_metadata)
        relations_with_resolved_metadata_.insert_or_assign(relation_id_from_unresolved_relation(entry.first), entry.second);
}
} // namespace cspark::catalyst
