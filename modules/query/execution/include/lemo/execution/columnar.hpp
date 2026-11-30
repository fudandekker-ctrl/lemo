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
// Apache Spark 4.0.1 Columnar.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/codegen_support.hpp"
#include "lemo/execution/query_execution.hpp"

namespace lemo::execution {
// Columnar.scala:58. The transition marker itself does not add CodegenSupport.
class ColumnarToRowTransition : public UnaryExecNode {
protected:
    using UnaryExecNode::UnaryExecNode;
};
class ColumnarToRowExec final : public CodegenSupportNode<ColumnarToRowTransition> {
    using Shape = CodegenSupportNode<ColumnarToRowTransition>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>>;
    struct GCArgs { GCBase base; Fields fields; };
    struct CopySession { QueryExecutionSession::Ptr session; };
    friend struct catalyst::NodeFactory<ColumnarToRowExec>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr);
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, CopySession);
public:
    ColumnarToRowExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)),
          metrics_(std::make_tuple(std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>{})) {}
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    metric::SQLMetricMap metrics() const override;
    InputRDDs input_rdds() const override;
    // Source override exposes doExecute publicly.
    PlanningRDD::Ptr do_execute() const override;
    std::string node_name() const override { return "ColumnarToRow"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    QueryExecutionSession::Ptr copy_context_session() const override { return metric_session(); }
    bool can_check_limit_not_reached() const override { return true; }
    std::string do_produce(Context &) const override;
private:
    ExprCode gen_code_column_vector(Context &, const std::string &, const std::string &, const duckdb::LogicalType &, bool) const;
    QueryExecutionSession::Ptr metric_session() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }

    Fields fields_;
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};

// A source marker trait, not an implementation or a columnar capability flag.
class RowToColumnarTransition : public UnaryExecNode {
protected:
    using UnaryExecNode::UnaryExecNode;
};

class RowToColumnarExec final : public RowToColumnarTransition {
    struct GCArgs { GCBase base; };
    friend struct catalyst::NodeFactory<RowToColumnarExec>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        return {prepare_base(access, child)};
    }
public:
    RowToColumnarExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RowToColumnarTransition(access, std::move(args.base)) {}
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    bool supports_columnar() const override { return true; }
    metric::SQLMetricMap metrics() const override;
    std::string node_name() const override { return "RowToColumnar"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    PlanningRDD::Ptr do_execute() const override;
    PlanningRDD::Ptr do_execute_columnar() const override;
    std::any do_execute_broadcast() const override;
private:
    // Source lazy metrics value. Context registration remains mocked along
    // with execution; no unregistered or null metrics are fabricated.
    mutable std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>> metrics_;
};
} // namespace lemo::execution
