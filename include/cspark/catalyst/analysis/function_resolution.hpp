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
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/analysis/function_registry.hpp"
namespace cspark::catalyst {
// Source name routing and expression validation; builders own native binding.
class FunctionResolution : public execution::PlanningHeapObject,public LookupCatalog {
private:
    struct GCArgs { LookupBaseGCArgs lookup;std::tuple<cppgc::Member<const CatalogManager>,cppgc::Member<const RelationResolution>,cppgc::Member<const SessionCatalog>,cppgc::Member<const FunctionRegistry>> fields; };
    friend struct NodeFactory<FunctionResolution>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const CatalogManager>,PlanningBorrow<const RelationResolution>,PlanningBorrow<const FunctionRegistry> = {},LookupCatalogSettings = {});
public:
    FunctionResolution(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),LookupCatalog(access,std::move(args.lookup)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override {PlanningHeapObject::Trace(visitor);LookupCatalog::Trace(visitor);fields_.Trace(visitor);}
    virtual Expression::Ptr resolve_function(const PlanningBorrow<const UnresolvedFunction> &) const;
    virtual Expression::Ptr resolve_builtin_or_temp_function(const std::vector<std::string> &, const Expression::Children &,
        const PlanningBorrow<const UnresolvedFunction> &) const;
    virtual LogicalPlan::Ptr resolve_builtin_or_temp_table_function(const std::vector<std::string> &, const Expression::Children &) const;
    static bool has_lambda_and_resolved_arguments(const Expression::Children &);
    virtual FunctionRegistry::Info lookup_builtin_or_temp_function(const std::vector<std::string> &,
        PlanningBorrow<const UnresolvedFunction> unresolved = {}) const;
    virtual FunctionRegistry::Info lookup_builtin_or_temp_table_function(const std::vector<std::string> &) const;
protected:
    PlanningBorrow<const CatalogManager> catalog_manager() const override {auto access=CurrentAccess::get();return access.local(fields_.get<0>()); }
private:
    Expression::Ptr validate_function(Expression::Ptr, size_t num_args, const UnresolvedFunction &) const;
    Expression::Ptr resolve_v1_function(const Identifier &, const Expression::Children &, const UnresolvedFunction &) const;
    Expression::Ptr resolve_v2_function(const PlanningBorrow<const CatalogPlugin> &, const Identifier &,
        const Expression::Children &, const UnresolvedFunction &) const;
    PlanningBorrow<const RelationResolution> relation_resolution() const {auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    PlanningBorrow<const SessionCatalog> v1_session_catalog() const {auto access=CurrentAccess::get();return access.local(fields_.get<2>());}
    PlanningBorrow<const FunctionRegistry> internal_registry() const {auto access=CurrentAccess::get();return access.local(fields_.get<3>());}
    PlanningFields<cppgc::Member<const CatalogManager>,cppgc::Member<const RelationResolution>,cppgc::Member<const SessionCatalog>,cppgc::Member<const FunctionRegistry>> fields_;
};
} // namespace cspark::catalyst
