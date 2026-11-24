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
#include "cspark/catalyst/analysis/resolver/hybrid_analyzer.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "cspark/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/plans/normalize_plan.hpp"
#include "cspark/common/cancelled.hpp"
#include <chrono>
#include <new>
namespace cspark::catalyst {
namespace {
// Scala NonFatal excludes VM failures, interruption and control flow. Native
// allocation failure/cancellation escape immediately; unknown non-std throws do
// too. Only ordinary C++ exceptions are captured for source dual-run arbitration.
template<class F> LogicalPlan::Ptr record_resolution(F &&body, std::optional<int64_t> &duration,
                                                    PlanningFailure::Ptr &failure) {
    try {
        const auto start = std::chrono::steady_clock::now();
        auto result = body();
        duration = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
        return result;
    } catch (const std::bad_alloc &) { throw; }
    catch (const cspark::Cancelled &) { throw; }
    catch (const std::exception &) { auto access = CurrentAccess::get(); failure = PlanningFailure::capture_current(access); return {}; }
}
} // namespace
HybridAnalyzer::GCArgs HybridAnalyzer::prepare(PlanningOwnerAccess &access,PlanningBorrow<const Analyzer> legacy,PlanningBorrow<const ResolverGuard> guard,PlanningBorrow<const Resolver> resolver,std::vector<CheckAnalysis::ExtendedCheck> checks,bool check_supported,HybridAnalyzerSettings settings){
    auto runner=NodeFactory<ResolverRunner>::make(access,resolver,std::move(checks),settings.resolver_runner);
    if(!guard || !legacy)throw std::invalid_argument("null HybridAnalyzer dependency");
    return {{access.member(legacy),access.member(guard),check_supported,FieldCodec<HybridAnalyzerSettings>::store(access,std::move(settings)),access.member(runner),std::nullopt,std::nullopt}};
}
void HybridAnalyzer::Trace(cppgc::Visitor *v)const{PlanningHeapObject::Trace(v);fields_.Trace(v);}
LogicalPlan::Ptr HybridAnalyzer::apply(const LogicalPlan::Ptr &plan, const QueryPlanningTracker &tracker) const {
    const bool dual_run = settings().dual_run_enabled &&
        (!check_supported_single_pass_features() || CurrentAccess::get().local(fields_.get<1>())->apply(plan));
    const auto previous = AnalysisContext::get()->get_single_pass_resolver_bridge_state();
    const bool bridge = dual_run && settings().relation_bridging_enabled.value_or(settings().resolver_runner.rule_executor.testing);
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(bridge ? [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<AnalyzerBridgeState>::make(planning_access); }() : PlanningBorrow<const AnalyzerBridgeState>{});
    bool restored=false;
    const auto restore=[&]{if(!restored){restored=true;AnalysisContext::get()->set_single_pass_resolver_bridge_state(previous);}};
    try{
        LogicalPlan::Ptr result;
        if(dual_run)result=resolve_in_dual_run(plan,tracker);
        else if(settings().single_pass_resolver_enabled)result=resolve_in_single_pass(plan);
        else result=resolve_in_fixed_point(plan,tracker);
        restore();return result;
    }catch(...){restore();throw;}

}
LogicalPlan::Ptr HybridAnalyzer::resolve_in_dual_run(const LogicalPlan::Ptr &plan, const QueryPlanningTracker &tracker) const {
    auto access = CurrentAccess::get();
    PlanningFailure::Ptr fixed_error, single_error;
    const auto fixed = record_resolution([&] { return resolve_in_fixed_point(plan, tracker); },
                                         fields_.get<6>(), fixed_error);
    const auto single = record_resolution([&] { return resolve_in_single_pass(plan); },
                                          fields_.get<5>(), single_error);
    if (fixed_error) {
        if (single_error) PlanningFailure::rethrow(access, fixed_error);
        PlanningFailure::rethrow(access, QueryCompilationErrors::fixed_point_failed_single_pass_succeeded(access, single, fixed_error));
    }
    if (single_error) {
        try { PlanningFailure::rethrow(access, single_error); }
        catch (const ExplicitlyUnsupportedResolverFeature &) {
            if (check_supported_single_pass_features()) return fixed;
            throw;
        }
    }
    validate_logical_plans(fixed, single);
    return settings().return_single_pass_result.value_or(settings().resolver_runner.rule_executor.testing) ? single : fixed;
}
LogicalPlan::Ptr HybridAnalyzer::resolve_in_single_pass(const LogicalPlan::Ptr &plan) const {
    return CurrentAccess::get().local(fields_.get<4>())->resolve(plan, AnalysisContext::get()->get_single_pass_resolver_bridge_state());
}
LogicalPlan::Ptr HybridAnalyzer::resolve_in_fixed_point(const LogicalPlan::Ptr &plan, const QueryPlanningTracker &tracker) const {
    const auto result = CurrentAccess::get().local(fields_.get<0>())->execute_and_track(plan, tracker);
    QueryPlanningTracker::with_tracker(tracker, [&] { CurrentAccess::get().local(fields_.get<0>())->check_analysis(result); });
    return result;
}
void HybridAnalyzer::validate_logical_plans(const LogicalPlan::Ptr &fixed, const LogicalPlan::Ptr &single) {
    if (fixed->schema().fields != single->schema().fields)
        throw QueryCompilationErrors::hybrid_analyzer_output_schema_comparison_mismatch(fixed->schema(), single->schema());
    const auto normalized = AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] {
        return std::make_pair(NormalizePlan::apply(fixed), NormalizePlan::apply(single));
    });
    if (!normalized.first->fast_equals(*normalized.second))
        throw QueryCompilationErrors::hybrid_analyzer_logical_plan_comparison_mismatch(fixed, single);
}
} // namespace cspark::catalyst
