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

// Spark 4.0.1 SampleExec, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/codegen_support.hpp"
#include "lemo/execution/query_execution.hpp"
namespace lemo::execution {
class SampleExec final : public CodegenSupportNode<UnaryExecNode> {
    using Shape = CodegenSupportNode<UnaryExecNode>;
    using Fields = catalyst::PlanningFields<double, double, bool, int64_t, cppgc::Member<const QueryExecutionSession>>;
    struct GCArgs { GCBase base; Fields fields; };
    struct CopySession { QueryExecutionSession::Ptr session; };
    friend struct catalyst::NodeFactory<SampleExec>;
    static GCArgs prepare(PlanningOwnerAccess &, double, double, bool, int64_t, Ptr);
    static GCArgs prepare(PlanningOwnerAccess &, double, double, bool, int64_t, Ptr, CopySession);
public:
    SampleExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)),
          metrics_(std::make_tuple(std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
    double lower_bound() const { return fields_.get<0>(); }
    double upper_bound() const { return fields_.get<1>(); }
    void validate_native_parameters(uint32_t partitions) const;
    bool with_replacement() const { return fields_.get<2>(); }
    int64_t seed() const { return fields_.get<3>(); }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::AttributeSet used_inputs() const override { return {}; }
    InputRDDs input_rdds() const override;
    bool need_copy_result() const override;
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override;
    metric::SQLMetricMap metrics() const override;
    std::string node_name() const override { return "Sample"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25) + "," + child()->as_code(); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); }
protected:
    QueryExecutionSession::Ptr copy_context_session() const override { return metric_session(); }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
    std::string do_produce(Context &) const override;
private:
    CodegenSupport::Ptr child_codegen() const;
    QueryExecutionSession::Ptr metric_session() const { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }

    Fields fields_;
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};
} // namespace lemo::execution
