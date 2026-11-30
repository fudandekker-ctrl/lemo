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
namespace lemo::execution::window {
enum class WindowGroupLimitMode { Partial, Final };
class WindowGroupLimitExec final : public UnaryExecNode {
    using StoredExpressions = std::vector<cppgc::Member<const catalyst::Expression>>;
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using Stored = std::tuple<StoredExpressions, StoredOrdering, cppgc::Member<const catalyst::Expression>, int32_t, WindowGroupLimitMode, bool>;
    struct GCArgs { GCBase base; Stored fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<WindowGroupLimitExec>;
    static Prepared prepare(PlanningOwnerAccess &, Expressions, catalyst::SortOrder::Ordering, catalyst::Expression::Ptr, int32_t, WindowGroupLimitMode, Ptr, bool = false);
public:
    WindowGroupLimitExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { UnaryExecNode::Trace(visitor); fields_.Trace(visitor); }
    Expressions partition_spec() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredExpressions>::read(access, std::get<0>(fields_.get<0>()));
    }
    catalyst::SortOrder::Ordering order_spec() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOrdering>::read(access, std::get<1>(fields_.get<0>()));
    }
    catalyst::Expression::Ptr rank_like_function() const { return catalyst::CurrentAccess::get().local(std::get<2>(fields_.get<0>())); }
    int32_t limit() const { return std::get<3>(fields_.get<0>()); }
    WindowGroupLimitMode mode() const { return std::get<4>(fields_.get<0>()); }
    bool require_all_cluster_keys_for_distribution() const { return std::get<5>(fields_.get<0>()); }
    Attributes output() const override { return child()->output(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override;
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override;
    std::string node_name() const override { return "WindowGroupLimit"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25) + "," + child()->as_code(); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<Stored> fields_;
};
} // namespace lemo::execution::window
