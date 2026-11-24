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
#include "cspark/catalyst/analysis/function_resolution.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::catalyst {
// Analyzer.LookupFunctions: existence precheck, never binding or calculation.
class LookupFunctions final : public Rule<LogicalPlan>, public LookupCatalog {
    struct GCArgs { std::string name;LookupBaseGCArgs lookup;std::tuple<cppgc::Member<const CatalogManager>,cppgc::Member<const RelationResolution>,cppgc::Member<const FunctionResolution>,bool> fields; };
    friend struct NodeFactory<LookupFunctions>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const CatalogManager>,PlanningBorrow<const RelationResolution>,PlanningBorrow<const FunctionResolution>,bool = false,LookupCatalogSettings = {});
public:
    LookupFunctions(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Rule(access,std::move(args.name)),LookupCatalog(access,std::move(args.lookup)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Rule::Trace(v);LookupCatalog::Trace(v);fields_.Trace(v); }
    Ptr apply(const Ptr &) const override;
    std::vector<std::string> normalize_func_name(const std::vector<std::string> &) const;
protected:
    PlanningBorrow<const CatalogManager> catalog_manager() const override {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
private:
    PlanningBorrow<const RelationResolution> relation_resolution() const {auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    PlanningBorrow<const FunctionResolution> function_resolution() const {auto access=CurrentAccess::get();return access.local(fields_.get<2>());}
    PlanningFields<cppgc::Member<const CatalogManager>,cppgc::Member<const RelationResolution>,cppgc::Member<const FunctionResolution>,bool> fields_;
};
} // namespace cspark::catalyst
