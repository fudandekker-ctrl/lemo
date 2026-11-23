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
#include "cspark/catalyst/rules/rule_executor.hpp"
namespace cspark::catalyst {
struct ResolverRunnerSettings {
    bool validation_enabled = true; // ANALYZER_SINGLE_PASS_RESOLVER_VALIDATION_ENABLED
    RuleExecutorSettings rule_executor;
};
class ResolverRunner {
public:
    using ExtendedCheck = CheckAnalysis::ExtendedCheck;
    explicit ResolverRunner(std::shared_ptr<Resolver>, std::vector<ExtendedCheck> extended_checks = {},
                            ResolverRunnerSettings settings = {});
    ~ResolverRunner();
    ResolverRunner(const ResolverRunner &) = delete;
    ResolverRunner &operator=(const ResolverRunner &) = delete;
    LogicalPlan::Ptr resolve(const LogicalPlan::Ptr &, std::shared_ptr<AnalyzerBridgeState> bridge = {});
private:
    class PostProcessing;
    LogicalPlan::Ptr finish_resolution(const LogicalPlan::Ptr &);
    const std::shared_ptr<Resolver> resolver_;
    const std::vector<ExtendedCheck> extended_resolution_checks_;
    const ResolverRunnerSettings settings_;
    const std::unique_ptr<PostProcessing> post_processing_;
};
} // namespace cspark::catalyst
