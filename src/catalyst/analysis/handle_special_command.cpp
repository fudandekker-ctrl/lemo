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
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/plans/logical/command.hpp"
#include "cspark/catalyst/plans/logical/v2_commands.hpp"

namespace cspark::catalyst {
// Source Analyzer owns this rule and its CheckAnalysis authority. It is private
// and assembled only for that Analyzer's synchronous RuleExecutor batch; the
// owner edge is a traced Member, not a public detached-rule/checker interface.
class Analyzer::HandleSpecialCommand final : public Rule<LogicalPlan> {
private:
    struct GCArgs { std::string name; std::tuple<cppgc::Member<const Analyzer>> fields; };
    friend struct NodeFactory<HandleSpecialCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const Analyzer> owner) {
        auto name = std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$HandleSpecialCommand");
        if (!owner) throw std::invalid_argument("null HandleSpecialCommand owner");
        return {std::move(name), {access.member(owner)}};
    }
public:
    HandleSpecialCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &plan) const override {
        if (!plan) throw std::invalid_argument("null HandleSpecialCommand plan");
        return plan->resolve_operators_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_pattern(TreePattern::COMMAND);
        },unknown_rule_id,[&](const Ptr &node) -> std::optional<Ptr> {
            if (const auto command=CurrentAccess::get().cast<const AnalysisOnlyCommand>(node);command && command->resolved()) {
                owner()->check_analysis(node);
                return command->mark_as_analyzed(*AnalysisContext::get());
            }
            if (const auto *command=dynamic_cast<const KeepAnalyzedQuery *>(&*node);command && CurrentAccess::get().cast<const Command>(node) && node->resolved())
                return command->store_analyzed_query();
            return {};
        });
    }
private:
    PlanningBorrow<const Analyzer> owner() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningFields<cppgc::Member<const Analyzer>> fields_;
};
Analyzer::Batch Analyzer::handle_special_command_batch() const {
    auto access = CurrentAccess::get();
    return {"HandleSpecialCommand",once,{NodeFactory<HandleSpecialCommand>::make(access, local_self<Analyzer>())}};
}
} // namespace cspark::catalyst
