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
HybridAnalyzer::HybridAnalyzer(const Analyzer &legacy, std::shared_ptr<ResolverGuard> guard,
    std::shared_ptr<Resolver> resolver, std::vector<CheckAnalysis::ExtendedCheck> checks,
    bool check_supported, HybridAnalyzerSettings settings)
    : legacy_analyzer_(legacy), resolver_guard_(std::move(guard)),
      check_supported_single_pass_features_(check_supported), settings_(std::move(settings)),
      resolver_runner_(std::move(resolver), std::move(checks), settings_.resolver_runner) {
    if (!resolver_guard_) throw std::invalid_argument("null HybridAnalyzer dependency");
}
LogicalPlan::Ptr HybridAnalyzer::apply(const LogicalPlan::Ptr &plan, const QueryPlanningTracker &tracker) {
    const bool dual_run = settings_.dual_run_enabled &&
        (!check_supported_single_pass_features_ || resolver_guard_->apply(plan));
    const auto previous = AnalysisContext::get()->get_single_pass_resolver_bridge_state();
    struct RestoreBridge {
        std::shared_ptr<AnalyzerBridgeState> previous;
        ~RestoreBridge() { AnalysisContext::get()->set_single_pass_resolver_bridge_state(std::move(previous)); }
    } restore{previous};
    const bool bridge = dual_run && settings_.relation_bridging_enabled.value_or(settings_.resolver_runner.rule_executor.testing);
    AnalysisContext::get()->set_single_pass_resolver_bridge_state(bridge ? std::make_shared<AnalyzerBridgeState>() : nullptr);
    if (dual_run) return resolve_in_dual_run(plan, tracker);
    if (settings_.single_pass_resolver_enabled) return resolve_in_single_pass(plan);
    return resolve_in_fixed_point(plan, tracker);
}
LogicalPlan::Ptr HybridAnalyzer::resolve_in_dual_run(const LogicalPlan::Ptr &plan, const QueryPlanningTracker &tracker) {
    auto access = CurrentAccess::get();
    PlanningFailure::Ptr fixed_error, single_error;
    const auto fixed = record_resolution([&] { return resolve_in_fixed_point(plan, tracker); },
                                         fixed_point_resolution_duration_, fixed_error);
    const auto single = record_resolution([&] { return resolve_in_single_pass(plan); },
                                          single_pass_resolution_duration_, single_error);
    if (fixed_error) {
        if (single_error) PlanningFailure::rethrow(access, fixed_error);
        PlanningFailure::rethrow(access, QueryCompilationErrors::fixed_point_failed_single_pass_succeeded(access, single, fixed_error));
    }
    if (single_error) {
        try { PlanningFailure::rethrow(access, single_error); }
        catch (const ExplicitlyUnsupportedResolverFeature &) {
            if (check_supported_single_pass_features_) return fixed;
            throw;
        }
    }
    validate_logical_plans(fixed, single);
    return settings_.return_single_pass_result.value_or(settings_.resolver_runner.rule_executor.testing) ? single : fixed;
}
LogicalPlan::Ptr HybridAnalyzer::resolve_in_single_pass(const LogicalPlan::Ptr &plan) {
    return resolver_runner_.resolve(plan, AnalysisContext::get()->get_single_pass_resolver_bridge_state());
}
LogicalPlan::Ptr HybridAnalyzer::resolve_in_fixed_point(const LogicalPlan::Ptr &plan, const QueryPlanningTracker &tracker) {
    const auto result = legacy_analyzer_.execute_and_track(plan, tracker);
    QueryPlanningTracker::with_tracker(tracker, [&] { legacy_analyzer_.check_analysis(result); });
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
