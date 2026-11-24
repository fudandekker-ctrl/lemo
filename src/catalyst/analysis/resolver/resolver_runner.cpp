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
#include "cspark/catalyst/analysis/resolver/resolver_runner.hpp"
#include "cspark/catalyst/analysis/resolver/resolution_validator.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/cleanup_aliases.hpp"
namespace cspark::catalyst {
class ResolverRunner::PostProcessing final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<PlanningRuleExecutorSettings::Stored> fields;};friend struct NodeFactory<PostProcessing>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningRuleExecutorSettings settings){return {{settings.store(access)}};}
public:
    PostProcessing(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor<LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{RuleExecutor<LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:
    std::string name() const override { return "org.apache.spark.sql.catalyst.analysis.resolver.ResolverRunner"; }
    std::vector<Batch> batches() const override {
        return {{"Post-process", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<CleanupAliases>::make(access); }()}}};
    }
    RuleExecutorSettings settings() const override {auto access=CurrentAccess::get();return PlanningRuleExecutorSettings::read(access,fields_.get<0>());}
private:
    PlanningFields<PlanningRuleExecutorSettings::Stored> fields_;
};
ResolverRunner::GCArgs ResolverRunner::prepare(PlanningOwnerAccess &access,PlanningBorrow<const Resolver> resolver,std::vector<ExtendedCheck> checks,ResolverRunnerSettings settings){
    auto post=NodeFactory<PostProcessing>::make(access,settings.rule_executor);
    if(!resolver)throw std::invalid_argument("ResolverRunner requires a Resolver");
    for(const auto &check:checks)if(!check)throw std::invalid_argument("null extended resolution check");
    return {{access.member(resolver),FieldCodec<std::vector<ExtendedCheck>>::store(access,std::move(checks)),FieldCodec<ResolverRunnerSettings>::store(access,std::move(settings)),access.member(post)}};
}
void ResolverRunner::Trace(cppgc::Visitor *v)const{PlanningHeapObject::Trace(v);fields_.Trace(v);}
LogicalPlan::Ptr ResolverRunner::resolve(const LogicalPlan::Ptr &plan, PlanningBorrow<const AnalyzerBridgeState> bridge) const {
    return AnalysisContext::with_new_analysis_context([&] {
        auto resolved = CurrentAccess::get().local(fields_.get<0>())->lookup_metadata_and_resolve(plan, std::move(bridge));
        if (settings().validation_enabled) {
            auto access=CurrentAccess::get();auto validator=NodeFactory<ResolutionValidator>::make(access);
            validator->validate_plan(resolved);
        }
        return finish_resolution(resolved);
    });
}
LogicalPlan::Ptr ResolverRunner::finish_resolution(const LogicalPlan::Ptr &plan) const {
    auto access=CurrentAccess::get();auto processed=access.local(fields_.get<3>())->execute(plan);
    for (const auto &check : FieldRead<StoredChecks>::read(access,fields_.get<1>())) check(processed);
    return processed;
}
} // namespace cspark::catalyst
