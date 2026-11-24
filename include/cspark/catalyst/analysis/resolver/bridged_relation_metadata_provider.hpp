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
#include "cspark/catalyst/analysis/resolver/relation_metadata_provider.hpp"
#include "cspark/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
namespace cspark::catalyst {
class BridgedRelationMetadataProvider final : public RelationMetadataProvider {
    struct GCArgs{ProviderGCArgs base;std::tuple<cppgc::Member<const AnalyzerBridgeState>> fields;};friend struct NodeFactory<BridgedRelationMetadataProvider>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const CatalogManager>,PlanningBorrow<const RelationResolution>,PlanningBorrow<const AnalyzerBridgeState>,LookupCatalogSettings = {});
public:
    BridgedRelationMetadataProvider(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RelationMetadataProvider(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RelationMetadataProvider::Trace(v);fields_.Trace(v);}
    void resolve(const LogicalPlan::Ptr &)const override;
private:
    void update_relations_with_resolved_metadata()const;
    PlanningFields<cppgc::Member<const AnalyzerBridgeState>> fields_;
};
} // namespace cspark::catalyst
