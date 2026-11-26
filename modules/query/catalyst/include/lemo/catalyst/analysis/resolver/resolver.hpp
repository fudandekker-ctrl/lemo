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
#include "lemo/catalyst/analysis/resolver/name_scope.hpp"
#include "lemo/catalyst/analysis/resolver/cte_scope.hpp"
#include "lemo/catalyst/analysis/resolver/delegates_resolution_to_extensions.hpp"
#include "lemo/catalyst/analysis/resolver/resolves_operator_children.hpp"
#include "lemo/catalyst/analysis/resolver/plan_logger.hpp"
#include "lemo/catalyst/analysis/resolver/union_resolver.hpp"
#include "lemo/catalyst/catalog/lookup_catalog.hpp"
#include "lemo/catalyst/analysis/resolve_inline_tables.hpp"
#include "lemo/catalyst/expressions/constant_evaluation.hpp"
#include "lemo/catalyst/analysis/resolver/expression_type_settings.hpp"
namespace lemo::catalyst {
class CatalogManager;
class RelationResolution;
class RelationMetadataProvider;
class UnresolvedRelation;
class FunctionResolution;
class ExpressionResolver;
class ExpressionIdAssigner;
class UnresolvedWith;
class ExpressionIdAssigner;
class ProjectResolver;
class ViewResolver;
class AnalyzerBridgeState;
class UnresolvedSubqueryColumnAliases;
struct ResolverSettings {
    NameScopeSettings name_scope;
    PlanLoggerSettings plan_logger;
    LookupCatalogSettings lookup_catalog;
    UnionResolver::FindWiderTypeForTwo union_wider_type;
    CastSupport::CastFactory union_cast;
    bool union_ansi_enabled = true;
    ConstantEvaluator limit_evaluator;
    PlanningBorrow<const EvaluateUnresolvedInlineTable> inline_tables;
    ExpressionTypeSettings expression_types;
};
class ResolverSettingsStored {
    friend struct FieldCodec<ResolverSettings>;
    friend struct FieldRead<ResolverSettingsStored>;
    using S0 = typename FieldCodec<decltype(ResolverSettings::name_scope)>::Stored;
    using S1 = typename FieldCodec<decltype(ResolverSettings::plan_logger)>::Stored;
    using S2 = typename FieldCodec<decltype(ResolverSettings::lookup_catalog)>::Stored;
    using S3 = typename FieldCodec<decltype(ResolverSettings::union_wider_type)>::Stored;
    using S4 = typename FieldCodec<decltype(ResolverSettings::union_cast)>::Stored;
    using S5 = typename FieldCodec<decltype(ResolverSettings::union_ansi_enabled)>::Stored;
    using S6 = typename FieldCodec<decltype(ResolverSettings::limit_evaluator)>::Stored;
    using S7 = typename FieldCodec<decltype(ResolverSettings::inline_tables)>::Stored;
    using S8 = typename FieldCodec<decltype(ResolverSettings::expression_types)>::Stored;
    using Fields = PlanningFields<S0, S1, S2, S3, S4, S5, S6, S7, S8>;
    explicit ResolverSettingsStored(std::tuple<S0, S1, S2, S3, S4, S5, S6, S7, S8> &&values) noexcept : fields_(std::move(values)) {}
public:
    ResolverSettingsStored(ResolverSettingsStored &&) noexcept = default;
    ResolverSettingsStored(const ResolverSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<ResolverSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const ResolverSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const ResolverSettingsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<ResolverSettings> {
    using Stored = ResolverSettingsStored;
    static Stored store(PlanningOwnerAccess &access, ResolverSettings value) {
        return Stored({FieldCodec<decltype(ResolverSettings::name_scope)>::store(access, std::move(value.name_scope)),
            FieldCodec<decltype(ResolverSettings::plan_logger)>::store(access, std::move(value.plan_logger)),
            FieldCodec<decltype(ResolverSettings::lookup_catalog)>::store(access, std::move(value.lookup_catalog)),
            FieldCodec<decltype(ResolverSettings::union_wider_type)>::store(access, std::move(value.union_wider_type)),
            FieldCodec<decltype(ResolverSettings::union_cast)>::store(access, std::move(value.union_cast)),
            FieldCodec<decltype(ResolverSettings::union_ansi_enabled)>::store(access, value.union_ansi_enabled),
            FieldCodec<decltype(ResolverSettings::limit_evaluator)>::store(access, std::move(value.limit_evaluator)),
            FieldCodec<decltype(ResolverSettings::inline_tables)>::store(access, std::move(value.inline_tables)),
            FieldCodec<decltype(ResolverSettings::expression_types)>::store(access, std::move(value.expression_types))});
    }
};
template<> struct FieldRead<ResolverSettingsStored> {
    using Local = ResolverSettings;
    static Local read(PlanningOwnerAccess &access, const ResolverSettingsStored &value) {
        value.pin_into(access);
        return {FieldRead<typename FieldCodec<decltype(ResolverSettings::name_scope)>::Stored>::read(access, value.fields_.get<0>()),
            FieldRead<typename FieldCodec<decltype(ResolverSettings::plan_logger)>::Stored>::read(access, value.fields_.get<1>()),
            FieldRead<typename FieldCodec<decltype(ResolverSettings::lookup_catalog)>::Stored>::read(access, value.fields_.get<2>()),
            FieldRead<typename FieldCodec<decltype(ResolverSettings::union_wider_type)>::Stored>::read(access, value.fields_.get<3>()),
            FieldRead<typename FieldCodec<decltype(ResolverSettings::union_cast)>::Stored>::read(access, value.fields_.get<4>()),
            FieldRead<typename FieldCodec<decltype(ResolverSettings::union_ansi_enabled)>::Stored>::read(access, value.fields_.get<5>()),
            FieldRead<typename FieldCodec<decltype(ResolverSettings::limit_evaluator)>::Stored>::read(access, value.fields_.get<6>()),
            FieldRead<typename FieldCodec<decltype(ResolverSettings::inline_tables)>::Stored>::read(access, value.fields_.get<7>()),
            FieldRead<typename FieldCodec<decltype(ResolverSettings::expression_types)>::Stored>::read(access, value.fields_.get<8>())};
    }
};

// One-shot source analyzer. Metadata providers run before bottom-up analysis;
// production catalog binding and full relation families remain unported.
class Resolver : public execution::PlanningHeapObject,public LogicalPlanResolver,public ResolvesOperatorChildren,public DelegatesResolutionToExtensions {
public:using Extensions=std::vector<PlanningBorrow<const ResolverExtension>>;
protected:
    using StoredExtensions=std::vector<cppgc::Member<const ResolverExtension>>;
    struct BaseGCArgs{std::tuple<cppgc::Member<const CatalogManager>,StoredExtensions,StoredExtensions,ResolverSettingsStored,cppgc::Member<const NameScopeStack>,cppgc::Member<const CteRegistry>,cppgc::Member<const PlanLogger>,cppgc::Member<const RelationResolution>,cppgc::Member<const FunctionResolution>,cppgc::Member<const ExpressionResolver>,cppgc::Member<const ProjectResolver>,cppgc::Member<const RelationMetadataProvider>,cppgc::Member<const ViewResolver>,cppgc::Member<const UnionResolver>> fields;};
    static BaseGCArgs prepare_base(PlanningOwnerAccess &,PlanningBorrow<const CatalogManager>,Extensions = {},Extensions = {},ResolverSettings = {});
    Resolver(PlanningOwnerAccess &access,BaseGCArgs &&args) noexcept
        : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
private:
    struct GCArgs { BaseGCArgs base; };
    friend struct NodeFactory<Resolver>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,
        Extensions extensions = {},Extensions metadata_extensions = {},ResolverSettings settings = {}) {
        return {prepare_base(access,catalog,std::move(extensions),std::move(metadata_extensions),std::move(settings))};
    }
public:
    Resolver(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Resolver(access,std::move(args.base)) {}
    void Trace(cppgc::Visitor *)const override;
    virtual LogicalPlan::Ptr lookup_metadata_and_resolve(const LogicalPlan::Ptr &,PlanningBorrow<const AnalyzerBridgeState> = {})const;
    LogicalPlan::Ptr resolve(const LogicalPlan::Ptr &)const override;
    Extensions extensions()const override{auto access=CurrentAccess::get();return FieldRead<StoredExtensions>::read(access,fields_.get<1>());}
    ResolverSettings settings()const{auto access=CurrentAccess::get();return FieldRead<ResolverSettingsStored>::read(access,fields_.get<3>());}
    PlanningBorrow<const NameScopeStack> get_name_scopes()const{auto access=CurrentAccess::get();return access.local(fields_.get<4>());}
    PlanningBorrow<const CteRegistry> get_cte_registry()const{auto access=CurrentAccess::get();return access.local(fields_.get<5>());}
    PlanningBorrow<const ExpressionResolver> get_expression_resolver()const;
    PlanningBorrow<const ViewResolver> get_view_resolver()const;
    PlanningBorrow<const UnionResolver> get_union_resolver()const;
private:
    LogicalPlan::Ptr resolve_subquery_column_aliases(const PlanningBorrow<const UnresolvedSubqueryColumnAliases> &)const;
    LogicalPlan::Ptr resolve_inline_table(const PlanningBorrow<const UnresolvedInlineTable> &)const;
    [[noreturn]] void handle_unmatched_operator(const LogicalPlan::Ptr &)const;
    LogicalPlan::Ptr resolve_with(const PlanningBorrow<const UnresolvedWith> &)const;
    LogicalPlan::Ptr resolve_relation(const PlanningBorrow<const UnresolvedRelation> &)const;
    LogicalPlan::Ptr handle_leaf_operator(const LogicalPlan::Ptr &)const;
    std::optional<LogicalPlan::Ptr> try_delegate_resolution_to_extension(const LogicalPlan::Ptr &)const;
    void throw_missing_attributes_error(const LogicalPlan::Ptr &)const;
    PlanningBorrow<const CatalogManager> catalog_manager()const;
    PlanningBorrow<const PlanLogger> plan_logger()const;
    PlanningBorrow<const RelationResolution> relation_resolution()const;
    PlanningBorrow<const ProjectResolver> project_resolver()const;
    PlanningBorrow<const RelationMetadataProvider> relation_metadata_provider()const;
    PlanningBorrow<const ExpressionIdAssigner> expression_id_assigner()const;
    mutable PlanningFields<cppgc::Member<const CatalogManager>,StoredExtensions,StoredExtensions,ResolverSettingsStored,cppgc::Member<const NameScopeStack>,cppgc::Member<const CteRegistry>,cppgc::Member<const PlanLogger>,cppgc::Member<const RelationResolution>,cppgc::Member<const FunctionResolution>,cppgc::Member<const ExpressionResolver>,cppgc::Member<const ProjectResolver>,cppgc::Member<const RelationMetadataProvider>,cppgc::Member<const ViewResolver>,cppgc::Member<const UnionResolver>> fields_;
};
} // namespace lemo::catalyst
