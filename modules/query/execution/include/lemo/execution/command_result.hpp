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
// Spark 4.0.1 sql/core/.../catalyst/plans/logical/CommandResult.scala.
// Fixed commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Like upstream,
// this LP/PP bridge belongs to execution, not the lower Catalyst plans library.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/collected_plan_result.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"

namespace lemo::catalyst {
class CommandResult final : public LeafNode {
    using StoredOutput = typename FieldCodec<Attributes>::Stored;
    using Stored = std::tuple<StoredOutput, cppgc::Member<const LogicalPlan>,
        cppgc::Member<const execution::SparkPlan>, cppgc::Member<const execution::CollectedPlanResult>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Stored fields; };
    friend struct NodeFactory<CommandResult>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes, LogicalPlan::Ptr,
        execution::SparkPlan::Ptr, execution::CollectedPlanResult::Ptr);
public:
    CommandResult(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Attributes output() const override {
        auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<0>());
    }
    LogicalPlan::Ptr command_logical_plan() const { return CurrentAccess::get().local(fields_.get<1>()); }
    execution::SparkPlan::Ptr command_physical_plan() const { return CurrentAccess::get().local(fields_.get<2>()); }
    execution::CollectedPlanResult::Ptr rows() const { return CurrentAccess::get().local(fields_.get<3>()); }
    std::vector<AnyPtr> inner_children() const override { return {command_logical_plan()}; }
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "CommandResult"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"rows", std::to_string(rows()->row_count())}}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<StoredOutput, cppgc::Member<const LogicalPlan>, cppgc::Member<const execution::SparkPlan>,
        cppgc::Member<const execution::CollectedPlanResult>> fields_;
};
} // namespace lemo::catalyst
