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
// Apache Spark 4.0.1 debug/package.scala:232-305, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/codegen_support.hpp"
#include "lemo/execution/debug/debug_column_metrics.hpp"
namespace lemo::execution::debug {
class DebugExec final : public CodegenSupportNode<UnaryExecNode> {
    using Shape = CodegenSupportNode<UnaryExecNode>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const detail::ColumnMetricsScope>,
        catalyst::QualifiedNative<TupleCountLease>, int32_t, cppgc::Member<const DebugColumnStatsArray>>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<DebugExec>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr);
public:
    using ColumnMetrics = DebugColumnMetrics;
    using ColumnStatsArray = DebugColumnStatsArray;
    DebugExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    std::shared_ptr<util::LongAccumulator> tuple_count() const { return fields_.get<1>().get().get(); }
    int32_t num_columns() const { return fields_.get<2>(); }
    ColumnStatsArray::Ptr column_stats() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    // C++ spelling of new debugInstance.ColumnMetrics(): same implicit outer,
    // no source case parameters, fresh eager metric initialization each time.
    ColumnMetrics::Ptr make_column_metrics() const;
    void dump_stats() const;
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    bool supports_columnar() const override { return child()->supports_columnar(); }
    InputRDDs input_rdds() const override;
    std::string do_produce(Context &) const override;
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override;
    std::any do_execute_broadcast() const override;
    PlanningRDD::Ptr do_execute_columnar() const override;
    std::string node_name() const override { return "Debug"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    QueryExecutionSession::Ptr copy_context_session() const override { return scope()->captured_session(); }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    PlanningRDD::Ptr do_execute() const override;
private:
    detail::ColumnMetricsScope::Ptr scope() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    CodegenSupport::Ptr child_codegen() const;
    Fields fields_;
};
} // namespace lemo::execution::debug
