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
#include "lemo/execution/blocking_operator_with_codegen.hpp"
#include "lemo/execution/query_execution.hpp"
namespace lemo::execution {
class SortExec final : public BlockingOperatorWithCodegenNode<UnaryExecNode> {
    using Shape = BlockingOperatorWithCodegenNode<UnaryExecNode>;
    using StoredOrder = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    struct GCArgs { GCBase base; std::tuple<StoredOrder, bool, int32_t, bool, cppgc::Member<const QueryExecutionSession>> fields; };
    struct Prepared { GCArgs args; };
    struct CopySession { QueryExecutionSession::Ptr session; };
    friend struct catalyst::NodeFactory<SortExec>;
    static Prepared prepare(PlanningOwnerAccess &, catalyst::SortOrder::Ordering, bool, Ptr, int32_t = 0);
    static Prepared prepare(PlanningOwnerAccess &, catalyst::SortOrder::Ordering, bool, Ptr, int32_t, CopySession);
public:
    SortExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    catalyst::SortOrder::Ordering sort_order() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOrder>::read(access, fields_.get<0>());
    }
    bool global() const { return fields_.get<1>(); }
    int32_t test_spill_frequency() const { return fields_.get<2>(); }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return sort_order(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override;
    catalyst::AttributeSet used_inputs() const override { return {}; }
    InputRDDs input_rdds() const override;
    metric::SQLMetricMap metrics() const override;
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override;
    std::string node_name() const override { return "Sort"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    QueryExecutionSession::Ptr copy_context_session() const override { return metric_session(); }
    Expressions expression_arguments() const override {
        const auto order = sort_order();
        return {order.begin(), order.end()};
    }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
    std::string do_produce(Context &) const override;
private:
    QueryExecutionSession::Ptr metric_session() const { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }

    // Source private eager val, outside the case-class key.
    bool enable_radix_sort() const { return fields_.get<3>(); }
    catalyst::PlanningFields<StoredOrder, bool, int32_t, bool, cppgc::Member<const QueryExecutionSession>> fields_;
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};
} // namespace lemo::execution
