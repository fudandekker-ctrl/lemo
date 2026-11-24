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
public:
    explicit PostProcessing(RuleExecutorSettings settings) : settings_(std::move(settings)) {}
protected:
    std::string name() const override { return "org.apache.spark.sql.catalyst.analysis.resolver.ResolverRunner"; }
    std::vector<Batch> batches() const override {
        return {{"Post-process", once, {[&] { auto access = CurrentAccess::get(); return NodeFactory<CleanupAliases>::make(access); }()}}};
    }
    RuleExecutorSettings settings() const override { return settings_; }
private:
    const RuleExecutorSettings settings_;
};
ResolverRunner::ResolverRunner(std::shared_ptr<Resolver> resolver, std::vector<ExtendedCheck> checks,
                               ResolverRunnerSettings settings)
    : resolver_(std::move(resolver)), extended_resolution_checks_(std::move(checks)),
      settings_(std::move(settings)), post_processing_(std::make_unique<PostProcessing>(settings_.rule_executor)) {
    if (!resolver_) throw std::invalid_argument("ResolverRunner requires a Resolver");
    for (const auto &check : extended_resolution_checks_)
        if (!check) throw std::invalid_argument("null extended resolution check");
}
ResolverRunner::~ResolverRunner() = default;
LogicalPlan::Ptr ResolverRunner::resolve(const LogicalPlan::Ptr &plan, std::shared_ptr<AnalyzerBridgeState> bridge) {
    return AnalysisContext::with_new_analysis_context([&] {
        auto resolved = resolver_->lookup_metadata_and_resolve(plan, std::move(bridge));
        if (settings_.validation_enabled) {
            ResolutionValidator validator;
            validator.validate_plan(resolved);
        }
        return finish_resolution(resolved);
    });
}
LogicalPlan::Ptr ResolverRunner::finish_resolution(const LogicalPlan::Ptr &plan) {
    auto processed = post_processing_->execute(plan);
    for (const auto &check : extended_resolution_checks_) check(processed);
    return processed;
}
} // namespace cspark::catalyst
