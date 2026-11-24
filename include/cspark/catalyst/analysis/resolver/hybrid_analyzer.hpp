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
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/resolver/resolver_guard.hpp"
#include "cspark/catalyst/analysis/resolver/resolver_runner.hpp"
namespace cspark::catalyst {
class Analyzer;
struct HybridAnalyzerSettings {
    bool dual_run_enabled = false;
    bool single_pass_resolver_enabled = false;
    // SQLConf defaults both entries to Utils.isTesting. Reuse the runner's
    // testing fact when the caller has not supplied an explicit override.
    std::optional<bool> return_single_pass_result;
    std::optional<bool> relation_bridging_enabled;
    ResolverRunnerSettings resolver_runner;
};
class HybridAnalyzerSettingsStored {
    friend struct FieldCodec<HybridAnalyzerSettings>;friend struct FieldRead<HybridAnalyzerSettingsStored>;
    explicit HybridAnalyzerSettingsStored(std::tuple<bool,bool,std::optional<bool>,std::optional<bool>,ResolverRunnerSettingsStored> &&v)noexcept:fields_(std::move(v)){}
public:
    HybridAnalyzerSettingsStored(HybridAnalyzerSettingsStored &&)noexcept=default;HybridAnalyzerSettingsStored(const HybridAnalyzerSettingsStored &)=default;
    void Trace(cppgc::Visitor *v)const{fields_.Trace(v);}void pin_into(PlanningOwnerAccess &a)const{PlanningFieldTraits<decltype(fields_)>::pin_into(a,fields_);}
private:PlanningFields<bool,bool,std::optional<bool>,std::optional<bool>,ResolverRunnerSettingsStored> fields_;
};
template<>struct PlanningFieldTraits<HybridAnalyzerSettingsStored>{static constexpr bool allowed=true;static void trace(cppgc::Visitor *v,const HybridAnalyzerSettingsStored &x){x.Trace(v);}static void pin_into(PlanningOwnerAccess &a,const HybridAnalyzerSettingsStored &x){x.pin_into(a);}};
template<>struct FieldCodec<HybridAnalyzerSettings>{using Stored=HybridAnalyzerSettingsStored;static Stored store(PlanningOwnerAccess &a,HybridAnalyzerSettings x){return Stored({x.dual_run_enabled,x.single_pass_resolver_enabled,x.return_single_pass_result,x.relation_bridging_enabled,FieldCodec<ResolverRunnerSettings>::store(a,std::move(x.resolver_runner))});}};
template<>struct FieldRead<HybridAnalyzerSettingsStored>{using Local=HybridAnalyzerSettings;static Local read(PlanningOwnerAccess &a,const HybridAnalyzerSettingsStored &x){return {x.fields_.get<0>(),x.fields_.get<1>(),x.fields_.get<2>(),x.fields_.get<3>(),FieldRead<ResolverRunnerSettingsStored>::read(a,x.fields_.get<4>())};}};
class HybridAnalyzer : public execution::PlanningHeapObject {
    struct GCArgs{std::tuple<cppgc::Member<const Analyzer>,cppgc::Member<const ResolverGuard>,bool,HybridAnalyzerSettingsStored,cppgc::Member<const ResolverRunner>,std::optional<int64_t>,std::optional<int64_t>> fields;};friend struct NodeFactory<HybridAnalyzer>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const Analyzer>,PlanningBorrow<const ResolverGuard>,PlanningBorrow<const Resolver>,std::vector<CheckAnalysis::ExtendedCheck> = {},bool = true,HybridAnalyzerSettings = {});
public:
    HybridAnalyzer(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *)const override;
    LogicalPlan::Ptr apply(const LogicalPlan::Ptr &,const QueryPlanningTracker &)const;
    std::optional<int64_t> get_single_pass_resolution_duration()const{return fields_.get<5>();}
    std::optional<int64_t> get_fixed_point_resolution_duration()const{return fields_.get<6>();}
private:
    LogicalPlan::Ptr resolve_in_dual_run(const LogicalPlan::Ptr &,const QueryPlanningTracker &)const;
    LogicalPlan::Ptr resolve_in_single_pass(const LogicalPlan::Ptr &)const;
    LogicalPlan::Ptr resolve_in_fixed_point(const LogicalPlan::Ptr &,const QueryPlanningTracker &)const;
    static void validate_logical_plans(const LogicalPlan::Ptr &,const LogicalPlan::Ptr &);
    HybridAnalyzerSettings settings()const{auto a=CurrentAccess::get();return FieldRead<HybridAnalyzerSettingsStored>::read(a,fields_.get<3>());}
    bool check_supported_single_pass_features()const{return fields_.get<2>();}
    mutable PlanningFields<cppgc::Member<const Analyzer>,cppgc::Member<const ResolverGuard>,bool,HybridAnalyzerSettingsStored,cppgc::Member<const ResolverRunner>,std::optional<int64_t>,std::optional<int64_t>> fields_;
};
} // namespace cspark::catalyst
