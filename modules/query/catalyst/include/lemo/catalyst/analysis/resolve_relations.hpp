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
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/catalyst/analysis/view_resolution.hpp"
namespace lemo::catalyst {
// Analyzer.scala's nested ResolveRelations. Default Analyzer batch assembly is separate.
class ResolveRelations final : public Rule<LogicalPlan> {
public:
    using EvaluateTimestamp = PlanningClosure<int64_t(Expression::Ptr)>;
private:
    using StoredResolve = FieldCodec<ViewResolution::ResolveChild>::Stored;
    using StoredCheck = FieldCodec<ViewResolution::CheckChild>::Stored;
    using StoredTimestamp = FieldCodec<EvaluateTimestamp>::Stored;
    struct GCArgs {
        std::string name;
        std::tuple<cppgc::Member<const RelationResolution>, StoredResolve, StoredCheck, StoredTimestamp> fields;
    };
    friend struct NodeFactory<ResolveRelations>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const RelationResolution>,
        ViewResolution::ResolveChild = {}, ViewResolution::CheckChild = {}, EvaluateTimestamp = {});
public:
    ResolveRelations(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Rule(access,std::move(args.name)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Rule::Trace(v);fields_.Trace(v); }
    Ptr apply(const Ptr &) const override;
    std::optional<Ptr> resolve_relation(const PlanningBorrow<const UnresolvedRelation> &,
                                      std::optional<TimeTravelSpec> = {}) const;
private:
    Ptr resolve_views(const Ptr &) const;
    ViewResolution::ResolveChild resolve_child() const { auto access = CurrentAccess::get(); return FieldRead<StoredResolve>::read(access, fields_.get<1>()); }
    ViewResolution::CheckChild check_child() const { auto access = CurrentAccess::get(); return FieldRead<StoredCheck>::read(access, fields_.get<2>()); }
    PlanningBorrow<const RelationResolution> relation_resolution() const {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    EvaluateTimestamp evaluate_timestamp() const {
        auto access = CurrentAccess::get();
        return FieldRead<StoredTimestamp>::read(access, fields_.get<3>());
    }
    PlanningFields<cppgc::Member<const RelationResolution>, StoredResolve, StoredCheck, StoredTimestamp> fields_;
};
} // namespace lemo::catalyst
