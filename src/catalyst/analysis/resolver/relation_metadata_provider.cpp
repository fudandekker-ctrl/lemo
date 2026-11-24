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
RelationMetadataProvider::ProviderGCArgs RelationMetadataProvider::prepare_base(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,PlanningBorrow<const RelationResolution> resolution,LookupCatalogSettings settings){
    auto lookup=prepare_lookup_base(access,std::move(settings));
    if(!catalog)throw std::invalid_argument("null metadata provider catalog");
    if(!resolution)throw std::invalid_argument("null metadata provider relation resolution");
    return {std::move(lookup),{access.member(catalog),access.member(resolution),Entries{}}};
}
RelationId RelationMetadataProvider::prepare_relation_id(PlanningBorrow<const CatalogManager> catalog,PlanningBorrow<const RelationResolution> resolution,const LookupCatalogSettings &settings,const PlanningBorrow<const UnresolvedRelation> &relation){
    if(!relation)throw std::invalid_argument("null relation identity input");
    auto resolved=LookupCatalog::catalog_and_identifier(catalog,settings,resolution->expand_identifier(relation->multipart_identifier()));
    if(!resolved)throw AnalysisException("TABLE_OR_VIEW_NOT_FOUND","42P01",{{"relationName",quote_resolution_name(relation->multipart_identifier())}},relation->origin(),"Table or view not found");
    auto parts=resolved->second->name_space();parts.insert(parts.begin(),resolved->first->name());parts.push_back(resolved->second->name());
    return {std::move(parts),relation->options(),relation->is_streaming()};
}
RelationId RelationMetadataProvider::relation_id_from_unresolved_relation(const PlanningBorrow<const UnresolvedRelation> &relation)const{return prepare_relation_id(catalog_manager(),relation_resolution(),lookup_catalog_settings(),relation);}
std::optional<LogicalPlan::Ptr> RelationMetadataProvider::get_relation_with_resolved_metadata(const PlanningBorrow<const UnresolvedRelation> &relation)const{
    auto access=CurrentAccess::get();const auto found=fields_.get<2>().find(qualify_native(relation_id_from_unresolved_relation(relation)));
    if(found==fields_.get<2>().end())return {};auto value=access.local(found->second);return value?std::optional<LogicalPlan::Ptr>(value):std::nullopt;
}
BridgedRelationMetadataProvider::GCArgs BridgedRelationMetadataProvider::prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,PlanningBorrow<const RelationResolution> resolution,PlanningBorrow<const AnalyzerBridgeState> bridge,LookupCatalogSettings settings){
    auto base=prepare_base(access,catalog,resolution,settings);
    if(!bridge)throw std::invalid_argument("null AnalyzerBridgeState");
    for(const auto &entry:bridge->relations_with_resolved_metadata())std::get<2>(base.fields).insert_or_assign(qualify_native(prepare_relation_id(catalog,resolution,settings,entry.first)),access.member(entry.second));
    return {std::move(base),{access.member(bridge)}};
}
void BridgedRelationMetadataProvider::resolve(const LogicalPlan::Ptr &)const{update_relations_with_resolved_metadata();}
void BridgedRelationMetadataProvider::update_relations_with_resolved_metadata()const{
    auto access=CurrentAccess::get();for(const auto &entry:access.local(fields_.get<0>())->relations_with_resolved_metadata())store_metadata(relation_id_from_unresolved_relation(entry.first),entry.second);
}
} // namespace cspark::catalyst
