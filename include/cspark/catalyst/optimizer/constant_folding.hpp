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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/constant_evaluation.hpp"

namespace cspark::catalyst {
class ConstantFolding final : public Rule<LogicalPlan> {
public:
    using Evaluator = ConstantEvaluator;
    inline static const TreeNodeTag<std::monostate> FAILED_TO_EVALUATE{"FAILED_TO_EVALUATE"};
private:
    struct GCArgs { std::string rule_name; std::tuple<typename FieldCodec<Evaluator>::Stored, bool> fields; };
    friend struct NodeFactory<ConstantFolding>;
    static GCArgs prepare(PlanningOwnerAccess &access, Evaluator evaluator, bool prevent_count_bug_folding = true) {
        auto rule_name = std::string("org.apache.spark.sql.catalyst.optimizer.ConstantFolding");
        return {std::move(rule_name), {FieldCodec<Evaluator>::store(access, evaluator), prevent_count_bug_folding}};
    }
public:
    ConstantFolding(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.rule_name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    static bool has_no_side_effect(const Expression::Ptr &);
    Expression::Ptr try_fold(const Expression::Ptr &, bool conditional) const;
    Expression::Ptr constant_folding(const Expression::Ptr &, bool conditional = false) const;

private:
    Evaluator evaluator_value() const { auto access = CurrentAccess::get(); return FieldRead<typename FieldCodec<Evaluator>::Stored>::read(access, fields_.get<0>()); }
    bool prevent_count_bug_folding_value() const { return fields_.get<1>(); }
    PlanningFields<typename FieldCodec<Evaluator>::Stored, bool> fields_;
};
} // namespace cspark::catalyst
