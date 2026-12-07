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
#include "lemo/catalyst/catalog/lookup_catalog.hpp"
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/analysis/time_travel_spec.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
namespace lemo::catalyst {
class TemporaryViewRelation;
struct RelationResolutionSettings {
    std::string timestamp_key = "timestampAsOf";
    std::string version_key = "versionAsOf";
    std::string session_time_zone = "UTC";
    using ParseTimestamp = PlanningClosure<std::optional<int64_t>(const std::string &, const std::string &)>;
    ParseTimestamp parse_timestamp;
    using LookupPersistentView = PlanningClosure<std::optional<CatalogTable>(const TableIdentifier &)>;
    LookupPersistentView lookup_persistent_view;
    // The SQL ingress supplies the parsed query. Catalyst applies the saved output schema.
    using BuildPersistentViewBody = PlanningClosure<LogicalPlan::Ptr(const CatalogTable &)>;
    BuildPersistentViewBody build_persistent_view_body;
};
class RelationResolutionSettingsStored {
    friend struct FieldCodec<RelationResolutionSettings>;friend struct FieldRead<RelationResolutionSettingsStored>;
    using TimestampParserField = FieldCodec<RelationResolutionSettings::ParseTimestamp>::Stored;
    using ViewLookupField = FieldCodec<RelationResolutionSettings::LookupPersistentView>::Stored;
    using ViewBodyField = FieldCodec<RelationResolutionSettings::BuildPersistentViewBody>::Stored;
    explicit RelationResolutionSettingsStored(std::tuple<std::string,std::string,std::string,TimestampParserField,ViewLookupField,ViewBodyField> &&v) noexcept:fields_(std::move(v)) {}
public:
    RelationResolutionSettingsStored(RelationResolutionSettingsStored &&) noexcept=default;
    RelationResolutionSettingsStored(const RelationResolutionSettingsStored &)=default;
    void Trace(cppgc::Visitor *v) const { fields_.Trace(v); }
private:PlanningFields<std::string,std::string,std::string,TimestampParserField,ViewLookupField,ViewBodyField> fields_;
};
template<> struct PlanningFieldTraits<RelationResolutionSettingsStored> {
    static constexpr bool allowed=true;
    static void trace(cppgc::Visitor *v,const RelationResolutionSettingsStored &x){x.Trace(v);}
    static void pin_into(PlanningOwnerAccess &access,const RelationResolutionSettingsStored &){(void)access.frame_stamp();}
};
template<> struct FieldCodec<RelationResolutionSettings> {
    using Stored=RelationResolutionSettingsStored;
    static Stored store(PlanningOwnerAccess &access, RelationResolutionSettings x) {
        return Stored({std::move(x.timestamp_key), std::move(x.version_key), std::move(x.session_time_zone),
            FieldCodec<RelationResolutionSettings::ParseTimestamp>::store(access, x.parse_timestamp),
            FieldCodec<RelationResolutionSettings::LookupPersistentView>::store(access, x.lookup_persistent_view),
            FieldCodec<RelationResolutionSettings::BuildPersistentViewBody>::store(access, x.build_persistent_view_body)});
    }
};
template<> struct FieldRead<RelationResolutionSettingsStored> {
    using Local=RelationResolutionSettings;
    static Local read(PlanningOwnerAccess &access,const RelationResolutionSettingsStored &x){(void)access.frame_stamp();return {x.fields_.get<0>(),x.fields_.get<1>(),x.fields_.get<2>(), FieldRead<RelationResolutionSettingsStored::TimestampParserField>::read(access, x.fields_.get<3>()),
        FieldRead<RelationResolutionSettingsStored::ViewLookupField>::read(access, x.fields_.get<4>()),
        FieldRead<RelationResolutionSettingsStored::ViewBodyField>::read(access, x.fields_.get<5>())};}
};
class RelationResolution : public execution::PlanningHeapObject,public LookupCatalog {
public:
    using NameComparator=PlanningClosure<bool(const std::string &,const std::string &)>;
protected:
    using StoredComparator=FieldCodec<NameComparator>::Stored;
    struct BaseGCArgs { LookupBaseGCArgs lookup;std::tuple<cppgc::Member<const CatalogManager>,StoredComparator,RelationResolutionSettingsStored,cppgc::Member<const SessionCatalog>> fields; };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &,PlanningBorrow<const CatalogManager>,NameComparator,LookupCatalogSettings = {},RelationResolutionSettings = {});
    RelationResolution(PlanningOwnerAccess &access,BaseGCArgs &&args) noexcept
        : PlanningHeapObject(access),LookupCatalog(access,std::move(args.lookup)),fields_(std::move(args.fields)) {}
private:
    struct GCArgs { BaseGCArgs base; };
    friend struct NodeFactory<RelationResolution>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,NameComparator comparator,
        LookupCatalogSettings settings = {},RelationResolutionSettings relation_settings = {}) {
        return {prepare_base(access,catalog,std::move(comparator),std::move(settings),std::move(relation_settings))};
    }
public:
    RelationResolution(PlanningOwnerAccess &access,GCArgs &&args) noexcept : RelationResolution(access,std::move(args.base)) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor);LookupCatalog::Trace(visitor);fields_.Trace(visitor); }
    virtual std::vector<std::string> expand_identifier(const std::vector<std::string> &) const;
    virtual std::optional<LogicalPlan::Ptr> resolve_relation(const PlanningBorrow<const UnresolvedRelation> &,std::optional<TimeTravelSpec> = {}) const;
    virtual std::optional<PlanningBorrow<const TemporaryViewRelation>> lookup_temp_view(const std::vector<std::string> &) const;
    std::optional<CatalogTable> lookup_persistent_view(const TableIdentifier &) const;
    PlanningBorrow<const SessionCatalog> v1_session_catalog() const {auto access=CurrentAccess::get();return access.local(fields_.get<3>());}
protected:
    PlanningBorrow<const CatalogManager> catalog_manager() const override {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
private:
    NameComparator name_comparator() const {auto access=CurrentAccess::get();return FieldRead<StoredComparator>::read(access,fields_.get<1>());}
    RelationResolutionSettings settings() const {auto access=CurrentAccess::get();return FieldRead<RelationResolutionSettingsStored>::read(access,fields_.get<2>());}
    bool is_referred_temp_view_name(const std::vector<std::string> &) const;
    PlanningFields<cppgc::Member<const CatalogManager>,StoredComparator,RelationResolutionSettingsStored,cppgc::Member<const SessionCatalog>> fields_;
};
} // namespace lemo::catalyst
