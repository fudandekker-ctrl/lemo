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
// Spark 4.0.1 CommandResultExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
namespace lemo::execution {
class CommandResultExec final : public LeafExecNode {
    using StoredOutput = typename catalyst::FieldCodec<Attributes>::Stored;
    using Stored = std::tuple<StoredOutput, cppgc::Member<const SparkPlan>,
        cppgc::Member<const CollectedPlanResult>, cppgc::Member<const QueryExecutionSession>>;
    struct GCArgs { GCBase base; Stored fields; };
    friend struct catalyst::NodeFactory<CommandResultExec>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes, SparkPlan::Ptr,
        CollectedPlanResult::Ptr, QueryExecutionSession::Ptr);
public:
    CommandResultExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<0>());
    }
    SparkPlan::Ptr command_physical_plan() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    CollectedPlanResult::Ptr rows() const { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    std::vector<AnyPtr> inner_children() const override { return {command_physical_plan()}; }
    metric::SQLMetricMap metrics() const override;
    metric::SQLMetric::Ptr num_output_rows_metric() const { return metrics().at("numOutputRows"); }
    CollectedPlanResult::Ptr execute_collect() const override;
    CollectedPlanResult::IteratorPtr execute_to_iterator() const override;
    CollectedPlanResult::Ptr execute_take(int32_t) const override;
    CollectedPlanResult::Ptr execute_tail(int32_t) const override;
    std::string node_name() const override { return "CommandResult"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"rows", std::to_string(rows()->row_count())}}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); visitor->Trace(rdd_); }
protected:
    Expressions expression_arguments() const override { auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    QueryExecutionSession::Ptr session() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    void send_driver_metrics() const;
    catalyst::PlanningFields<StoredOutput, cppgc::Member<const SparkPlan>,
        cppgc::Member<const CollectedPlanResult>, cppgc::Member<const QueryExecutionSession>> fields_;
    mutable std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>> metrics_;
    mutable cppgc::Member<const PlanningRDD> rdd_;
};
} // namespace lemo::execution
