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
#include "cspark/catalyst/analysis/resolver/resolver.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/rules/planning_rules_settings.hpp"
namespace cspark::catalyst {
struct ResolverRunnerSettings {
    bool validation_enabled = true; // ANALYZER_SINGLE_PASS_RESOLVER_VALIDATION_ENABLED
    PlanningRuleExecutorSettings rule_executor;
};
class ResolverRunnerSettingsStored {
    friend struct FieldCodec<ResolverRunnerSettings>;friend struct FieldRead<ResolverRunnerSettingsStored>;
    explicit ResolverRunnerSettingsStored(std::tuple<bool,PlanningRuleExecutorSettings::Stored> &&v)noexcept:fields_(std::move(v)){}
public:
    ResolverRunnerSettingsStored(ResolverRunnerSettingsStored &&)noexcept=default;ResolverRunnerSettingsStored(const ResolverRunnerSettingsStored &)=default;
    void Trace(cppgc::Visitor *v)const{fields_.Trace(v);}void pin_into(PlanningOwnerAccess &a)const{PlanningFieldTraits<decltype(fields_)>::pin_into(a,fields_);}
private:PlanningFields<bool,PlanningRuleExecutorSettings::Stored> fields_;
};
template<>struct PlanningFieldTraits<ResolverRunnerSettingsStored>{static constexpr bool allowed=true;static void trace(cppgc::Visitor *v,const ResolverRunnerSettingsStored &x){x.Trace(v);}static void pin_into(PlanningOwnerAccess &a,const ResolverRunnerSettingsStored &x){x.pin_into(a);}};
template<>struct FieldCodec<ResolverRunnerSettings>{using Stored=ResolverRunnerSettingsStored;static Stored store(PlanningOwnerAccess &a,ResolverRunnerSettings x){return Stored({x.validation_enabled,FieldCodec<PlanningRuleExecutorSettings>::store(a,std::move(x.rule_executor))});}};
template<>struct FieldRead<ResolverRunnerSettingsStored>{using Local=ResolverRunnerSettings;static Local read(PlanningOwnerAccess &a,const ResolverRunnerSettingsStored &x){return {x.fields_.get<0>(),FieldRead<PlanningRuleExecutorSettings::Stored>::read(a,x.fields_.get<1>())};}};
class ResolverRunner : public execution::PlanningHeapObject {
public:using ExtendedCheck=CheckAnalysis::ExtendedCheck;
private:
    class PostProcessing;
    using StoredChecks=FieldCodec<std::vector<ExtendedCheck>>::Stored;
    struct GCArgs{std::tuple<cppgc::Member<const Resolver>,StoredChecks,ResolverRunnerSettingsStored,cppgc::Member<const PostProcessing>> fields;};friend struct NodeFactory<ResolverRunner>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const Resolver>,std::vector<ExtendedCheck> = {},ResolverRunnerSettings = {});
public:
    ResolverRunner(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *)const override;
    LogicalPlan::Ptr resolve(const LogicalPlan::Ptr &,PlanningBorrow<const AnalyzerBridgeState> bridge={})const;
private:
    LogicalPlan::Ptr finish_resolution(const LogicalPlan::Ptr &)const;
    ResolverRunnerSettings settings()const{auto a=CurrentAccess::get();return FieldRead<ResolverRunnerSettingsStored>::read(a,fields_.get<2>());}
    PlanningFields<cppgc::Member<const Resolver>,StoredChecks,ResolverRunnerSettingsStored,cppgc::Member<const PostProcessing>> fields_;
};
} // namespace cspark::catalyst
