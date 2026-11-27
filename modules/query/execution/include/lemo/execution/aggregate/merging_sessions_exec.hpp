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
#include "lemo/execution/aggregate/base_aggregate_exec.hpp"
#include "lemo/execution/query_execution.hpp"
namespace lemo::execution::aggregate {
class MergingSessionsExec final : public BaseAggregateExec<> {
public:
    using Base = BaseAggregateExec<>;
private:
    using StoredExpressions = std::vector<cppgc::Member<const catalyst::Expression>>;
    using StoredNamed = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    using StoredAggregates = std::vector<cppgc::Member<const catalyst::AggregateExpression>>;
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Stored = std::tuple<std::optional<StoredExpressions>, bool, std::optional<int32_t>,
        StoredNamed, cppgc::Member<const catalyst::NamedExpression>, StoredAggregates, StoredAttributes, int32_t, StoredNamed, bool>;
    struct GCArgs { GCBase base; Stored fields; StoredNamed keys; cppgc::Member<const QueryExecutionSession> session; };
    struct SessionCapture { QueryExecutionSession::Ptr session; };
    friend struct catalyst::NodeFactory<MergingSessionsExec>;
    static GCArgs prepare(PlanningOwnerAccess &, std::optional<Expressions>, bool, std::optional<int32_t>, NamedList, PlanningBorrow<const catalyst::NamedExpression>, AggregateList, Attributes, int32_t, NamedList, Ptr, catalyst::AliasProjectionOptions = {}, bool = false);
    static GCArgs prepare(PlanningOwnerAccess &, std::optional<Expressions>, bool, std::optional<int32_t>, NamedList, PlanningBorrow<const catalyst::NamedExpression>, AggregateList, Attributes, int32_t, NamedList, Ptr, catalyst::AliasProjectionOptions, bool, SessionCapture);
public:
    MergingSessionsExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); keys_.Trace(visitor); visitor->Trace(session_); metrics_.Trace(visitor); }
    std::optional<Expressions> required_child_distribution_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<std::optional<StoredExpressions>>::read(access, std::get<0>(fields_.get<0>()));
    }
    bool is_streaming() const override { return std::get<1>(fields_.get<0>()); }
    bool require_all_cluster_keys_for_distribution() const override { return std::get<9>(fields_.get<0>()); }
    std::optional<int32_t> num_shuffle_partitions() const override { return std::get<2>(fields_.get<0>()); }
    NamedList grouping_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredNamed>::read(access, std::get<3>(fields_.get<0>()));
    }
    PlanningBorrow<const catalyst::NamedExpression> session_expression() const { return catalyst::CurrentAccess::get().local(std::get<4>(fields_.get<0>())); }
    AggregateList aggregate_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredAggregates>::read(access, std::get<5>(fields_.get<0>()));
    }
    Attributes aggregate_attributes() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredAttributes>::read(access, std::get<6>(fields_.get<0>()));
    }
    int32_t initial_input_buffer_offset() const override { return std::get<7>(fields_.get<0>()); }
    NamedList result_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredNamed>::read(access, std::get<8>(fields_.get<0>()));
    }
    Attributes output() const override { return child()->output(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override;
    metric::SQLMetricMap metrics() const override;
    std::string node_name() const override { return "MergingSessions"; }
    std::string arg_string(size_t max_fields) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    SessionCapture session_for_copy() const {
        auto original = catalyst::CurrentAccess::get().local(session_);
        return {original ? original : QueryExecutionSession::active_session()};
    }
    catalyst::PlanningFields<Stored> fields_;
    catalyst::PlanningFields<StoredNamed> keys_;
    cppgc::Member<const QueryExecutionSession> session_;
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_{
        std::tuple<std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>>{}};

};
} // namespace lemo::execution::aggregate
