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
class HybridAnalyzer {
public:
    HybridAnalyzer(const Analyzer &legacy_analyzer, std::shared_ptr<ResolverGuard>,
        std::shared_ptr<Resolver>, std::vector<CheckAnalysis::ExtendedCheck> extended_checks = {},
        bool check_supported_single_pass_features = true, HybridAnalyzerSettings settings = {});
    LogicalPlan::Ptr apply(const LogicalPlan::Ptr &, const QueryPlanningTracker &);
    std::optional<int64_t> get_single_pass_resolution_duration() const { return single_pass_resolution_duration_; }
    std::optional<int64_t> get_fixed_point_resolution_duration() const { return fixed_point_resolution_duration_; }
private:
    LogicalPlan::Ptr resolve_in_dual_run(const LogicalPlan::Ptr &, const QueryPlanningTracker &);
    LogicalPlan::Ptr resolve_in_single_pass(const LogicalPlan::Ptr &);
    LogicalPlan::Ptr resolve_in_fixed_point(const LogicalPlan::Ptr &, const QueryPlanningTracker &);
    static void validate_logical_plans(const LogicalPlan::Ptr &, const LogicalPlan::Ptr &);
    const Analyzer &legacy_analyzer_;
    const std::shared_ptr<ResolverGuard> resolver_guard_;
    const bool check_supported_single_pass_features_;
    const HybridAnalyzerSettings settings_;
    ResolverRunner resolver_runner_;
    std::optional<int64_t> single_pass_resolution_duration_, fixed_point_resolution_duration_;
};
} // namespace cspark::catalyst
