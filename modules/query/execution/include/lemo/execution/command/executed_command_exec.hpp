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
// Spark 4.0.1 commands.scala ExecutedCommandExec, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/command/runnable_command.hpp"
namespace lemo::execution::command {
class ExecutedCommandExec final : public LeafExecNode {
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const catalyst::Command>, cppgc::Member<const QueryExecutionSession>> fields; };
    friend struct catalyst::NodeFactory<ExecutedCommandExec>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const catalyst::Command>, QueryExecutionSession::Ptr);
public:
    ExecutedCommandExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::Command> cmd() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    QueryExecutionSession::Ptr session() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    Attributes output() const override { return cmd()->output(); }
    std::vector<AnyPtr> inner_children() const override { return {cmd()}; }
    std::string node_name() const override { return "Execute " + cmd()->node_name(); }
    std::string arg_string(int32_t fields) const override { return cmd()->simple_string(fields); }
    std::string code_arguments() const override { return cmd()->as_code(); }
    JsonFields json_fields() const override { return {}; }
    metric::SQLMetricMap metrics() const override;
    CollectedPlanResult::Ptr execute_collect() const override;
    bool has_completed_result(CollectedPlanResult::Ptr) const;
    CollectedPlanResult::Ptr execute_take(int32_t) const override;
    CollectedPlanResult::Ptr execute_tail(int32_t) const override;
    CollectedPlanResult::IteratorPtr execute_to_iterator() const override;
    void Trace(cppgc::Visitor *visitor) const override {
        LeafExecNode::Trace(visitor); fields_.Trace(visitor); visitor->Trace(result_);
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    const RunnableCommandRole &runnable() const;
    CollectedPlanResult::Ptr side_effect_result() const;
    catalyst::PlanningFields<cppgc::Member<const catalyst::Command>, cppgc::Member<const QueryExecutionSession>> fields_;
    mutable cppgc::Member<const CollectedPlanResult> result_;
    mutable std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>> metrics_;
    mutable std::recursive_mutex result_mutex_, metrics_mutex_;
};
} // namespace lemo::execution::command
