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
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/input_rdd_codegen.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/stream_source_aware_spark_plan.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <optional>
namespace lemo::execution {
class LocalTableScanExec final : public InputRDDCodegenNode<LeafExecNode>, public StreamSourceAwareSparkPlan {
    using Shape = InputRDDCodegenNode<LeafExecNode>;
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Stored = std::tuple<std::optional<int32_t>, StoredAttributes,
        cppgc::Member<const catalyst::LocalRelationData>, cppgc::Member<const catalyst::SparkDataStream>>;
    struct GCArgs { GCBase base; Stored fields; cppgc::Member<const QueryExecutionSession> session; };
    friend struct catalyst::NodeFactory<LocalTableScanExec>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes, PlanningBorrow<const catalyst::LocalRelationData> = {},
        PlanningBorrow<const catalyst::SparkDataStream> = {}, std::optional<int32_t> = {});
public:
    LocalTableScanExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    std::optional<int32_t> leaf_node_default_parallelism() const { return std::get<0>(fields_.get<0>()); }
    Attributes output() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAttributes>::read(access, std::get<1>(fields_.get<0>())); }
    PlanningBorrow<const catalyst::LocalRelationData> rows() const { return catalyst::CurrentAccess::get().local(std::get<2>(fields_.get<0>())); }
    PlanningBorrow<const catalyst::SparkDataStream> get_stream() const override { return catalyst::CurrentAccess::get().local(std::get<3>(fields_.get<0>())); }
    uint64_t row_count() const { auto data = rows(); return data ? data->row_count() : 0; }
    std::string node_name() const override { return "LocalTableScan"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"rowCount", std::to_string(row_count())}}; }
    void Trace(cppgc::Visitor *v) const override { Shape::Trace(v); fields_.Trace(v); metrics_.Trace(v); input_rdd_.Trace(v); }
    PlanningRDD::Ptr input_rdd() const override;
    metric::SQLMetricMap metrics() const override;
    CollectedPlanResult::Ptr execute_collect() const override;
    CollectedPlanResult::Ptr execute_take(int32_t) const override;
    CollectedPlanResult::Ptr execute_tail(int32_t) const override;
protected:
    bool create_unsafe_projection() const override { return false; }
    QueryExecutionSession::Ptr copy_context_session() const override {
        return catalyst::CurrentAccess::get().local(metrics_.get<0>());
    }
    Expressions expression_arguments() const override { auto values = output(); return {values.begin(), values.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    CollectedPlanResult::Ptr direct_result() const;
    CollectedPlanResult::Ptr record_driver_result(CollectedPlanResult::Ptr) const;
    catalyst::PlanningFields<Stored> fields_;
    mutable catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>,
        std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
    mutable catalyst::PlanningStageState<PlanningRDD> input_rdd_;
};
} // namespace lemo::execution
