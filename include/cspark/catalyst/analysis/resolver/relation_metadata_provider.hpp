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
#include "cspark/catalyst/analysis/relation_resolution.hpp"
#include "cspark/catalyst/analysis/resolver/relation_id.hpp"
#include <unordered_map>
namespace cspark::catalyst {
class RelationMetadataProvider : public execution::PlanningHeapObject,public LookupCatalog {
public:
    using RelationsWithResolvedMetadata=std::unordered_map<RelationId,LogicalPlan::Ptr,RelationIdHash>;
    virtual void resolve(const LogicalPlan::Ptr &)const=0;
    std::optional<LogicalPlan::Ptr> get_relation_with_resolved_metadata(const PlanningBorrow<const UnresolvedRelation> &)const;
    RelationId relation_id_from_unresolved_relation(const PlanningBorrow<const UnresolvedRelation> &)const;
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);LookupCatalog::Trace(v);fields_.Trace(v);}
protected:
    using Entries=std::unordered_map<QualifiedNative<RelationId>,cppgc::Member<const LogicalPlan>,StoredRelationIdHash,StoredRelationIdEquals>;
    struct ProviderGCArgs{LookupBaseGCArgs lookup;std::tuple<cppgc::Member<const CatalogManager>,cppgc::Member<const RelationResolution>,Entries> fields;};
    static ProviderGCArgs prepare_base(PlanningOwnerAccess &,PlanningBorrow<const CatalogManager>,PlanningBorrow<const RelationResolution>,LookupCatalogSettings = {});
    static RelationId prepare_relation_id(PlanningBorrow<const CatalogManager>,PlanningBorrow<const RelationResolution>,const LookupCatalogSettings &,const PlanningBorrow<const UnresolvedRelation> &);
    RelationMetadataProvider(PlanningOwnerAccess &access,ProviderGCArgs &&args)noexcept:PlanningHeapObject(access),LookupCatalog(access,std::move(args.lookup)),fields_(std::move(args.fields)){}
    PlanningBorrow<const CatalogManager> catalog_manager()const override{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    PlanningBorrow<const RelationResolution> relation_resolution()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    bool has_metadata(const RelationId &id)const{return fields_.get<2>().count(qualify_native(id));}
    void store_metadata(RelationId id,LogicalPlan::Ptr plan)const{auto access=CurrentAccess::get();fields_.get<2>().insert_or_assign(qualify_native(std::move(id)),access.member(plan));}
private:mutable PlanningFields<cppgc::Member<const CatalogManager>,cppgc::Member<const RelationResolution>,Entries> fields_;
};
} // namespace cspark::catalyst
