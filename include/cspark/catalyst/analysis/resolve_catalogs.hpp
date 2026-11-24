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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/catalog/lookup_catalog.hpp"
namespace cspark::catalyst {
class ResolveCatalogs final : public Rule<LogicalPlan>, public LookupCatalog {
    struct GCArgs { std::string name;LookupBaseGCArgs lookup;std::tuple<cppgc::Member<const CatalogManager>> fields; };
    friend struct NodeFactory<ResolveCatalogs>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const CatalogManager>,LookupCatalogSettings = {});
public:
    ResolveCatalogs(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Rule(access,std::move(args.name)),LookupCatalog(access,std::move(args.lookup)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Rule::Trace(v);LookupCatalog::Trace(v);fields_.Trace(v); }
    Ptr apply(const Ptr &) const override;
protected:
    PlanningBorrow<const CatalogManager> catalog_manager() const override {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
private:
    PlanningFields<cppgc::Member<const CatalogManager>> fields_;
};
} // namespace cspark::catalyst
