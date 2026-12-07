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
// Apache Spark 4.0.1 MergeRowsExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/catalyst/plans/logical/merge_rows.hpp"
namespace lemo::execution::datasources::v2 {
class MergeRowsExec final : public UnaryExecNode {
public:
    using Instructions = catalyst::MergeRows::Instructions;
private:
    using StoredInstructions = std::vector<cppgc::Member<const catalyst::MergeRows::Instruction>>;
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Stored = std::tuple<cppgc::Member<const catalyst::Expression>, cppgc::Member<const catalyst::Expression>,
        StoredInstructions, StoredInstructions, StoredInstructions, bool, StoredOutput>;
    struct SessionCapture { QueryExecutionSession::Ptr session; };
    struct GCArgs { GCBase base; Stored fields; cppgc::Member<const QueryExecutionSession> session; };
    friend struct catalyst::NodeFactory<MergeRowsExec>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::Expression::Ptr, catalyst::Expression::Ptr,
        Instructions, Instructions, Instructions, bool, Attributes, Ptr);
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::Expression::Ptr, catalyst::Expression::Ptr,
        Instructions, Instructions, Instructions, bool, Attributes, Ptr, SessionCapture);
public:
    MergeRowsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))), session_(args.session) {}
    catalyst::Expression::Ptr is_source_row_present() const { return catalyst::CurrentAccess::get().local(std::get<0>(fields_.get<0>())); }
    catalyst::Expression::Ptr is_target_row_present() const { return catalyst::CurrentAccess::get().local(std::get<1>(fields_.get<0>())); }
    Instructions matched_instructions() const;
    Instructions not_matched_instructions() const;
    Instructions not_matched_by_source_instructions() const;
    bool check_cardinality() const { return std::get<5>(fields_.get<0>()); }
    Attributes output() const override;
    catalyst::AttributePtr row_id_attribute() const;
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override;
    catalyst::AttributeSet produced_attributes() const override;
    catalyst::AttributeSet references() const override;
    std::string node_name() const override { return "MergeRows"; }
    std::string simple_string(int32_t max_fields = 25) const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override {
        UnaryExecNode::Trace(visitor); fields_.Trace(visitor); cache_.Trace(visitor); visitor->Trace(session_);
    }
protected:
    PlanningBorrow<const QueryExecutionSession> copy_context_session() const override {
        return catalyst::CurrentAccess::get().local(session_);
    }
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<Stored> fields_;
    cppgc::Member<const QueryExecutionSession> session_;
    mutable catalyst::PlanningFields<std::optional<catalyst::AttributeSetStored>, std::optional<catalyst::AttributeSetStored>> cache_{
        std::tuple<std::optional<catalyst::AttributeSetStored>, std::optional<catalyst::AttributeSetStored>>{}};
};
} // namespace lemo::execution::datasources::v2
