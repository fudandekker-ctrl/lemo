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
#include "cspark/catalyst/analysis/resolver/name_scope.hpp"
#include "cspark/catalyst/analysis/resolver/cte_scope.hpp"
#include "cspark/catalyst/analysis/resolver/delegates_resolution_to_extensions.hpp"
#include "cspark/catalyst/analysis/resolver/resolves_operator_children.hpp"
#include "cspark/catalyst/analysis/resolver/plan_logger.hpp"
#include "cspark/catalyst/catalog/lookup_catalog.hpp"
namespace cspark::catalyst {
class CatalogManager;
class RelationResolution;
class RelationMetadataProvider;
class UnresolvedRelation;
class FunctionResolution;
class ExpressionResolver;
class ExpressionIdAssigner;
class ProjectResolver;
class AnalyzerBridgeState;
struct ResolverSettings {
    NameScopeSettings name_scope;
    PlanLoggerSettings plan_logger;
    LookupCatalogSettings lookup_catalog;
};
// One-shot source analyzer. Metadata providers run before bottom-up analysis;
// production catalog binding and full relation families remain unported.
class Resolver : public LogicalPlanResolver, public ResolvesOperatorChildren,
                 public DelegatesResolutionToExtensions {
public:
    using Extensions = std::vector<std::shared_ptr<const ResolverExtension>>;
    explicit Resolver(std::shared_ptr<CatalogManager> catalog_manager,
                      Extensions extensions = {}, Extensions metadata_resolver_extensions = {},
                      ResolverSettings settings = {});
    ~Resolver();
    Resolver(const Resolver &) = delete;
    Resolver &operator=(const Resolver &) = delete;
    virtual LogicalPlan::Ptr lookup_metadata_and_resolve(const LogicalPlan::Ptr &,
        std::shared_ptr<AnalyzerBridgeState> analyzer_bridge_state = {});
    LogicalPlan::Ptr resolve(const LogicalPlan::Ptr &) override;
    const Extensions &extensions() const override { return extensions_; }
    const ResolverSettings &settings() const { return settings_; }
    NameScopeStack &get_name_scopes() { return scopes_; }
    CteRegistry &get_cte_registry() { return cte_registry_; }
private:
    LogicalPlan::Ptr resolve_with(const std::shared_ptr<const UnresolvedWith> &);
    LogicalPlan::Ptr resolve_relation(const std::shared_ptr<const UnresolvedRelation> &);
    LogicalPlan::Ptr handle_leaf_operator(const LogicalPlan::Ptr &);
    std::optional<LogicalPlan::Ptr> try_delegate_resolution_to_extension(const LogicalPlan::Ptr &);
    void throw_missing_attributes_error(const LogicalPlan::Ptr &);
    const std::shared_ptr<CatalogManager> catalog_manager_;
    const Extensions extensions_, metadata_resolver_extensions_;
    const ResolverSettings settings_;
    NameScopeStack scopes_;
    CteRegistry cte_registry_;
    PlanLogger plan_logger_;
    std::unique_ptr<RelationResolution> relation_resolution_;
    std::shared_ptr<FunctionResolution> function_resolution_;
    std::unique_ptr<ExpressionResolver> expression_resolver_;
    ExpressionIdAssigner &expression_id_assigner_;
    std::unique_ptr<ProjectResolver> project_resolver_;
    std::unique_ptr<RelationMetadataProvider> relation_metadata_provider_;
};
} // namespace cspark::catalyst
