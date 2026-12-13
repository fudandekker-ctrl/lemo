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
#include "lemo/execution/window/window_exec_base.hpp"
namespace lemo::execution::window {
class WindowExec final : public WindowExecBase {
    using StoredExpressions = std::vector<cppgc::Member<const catalyst::Expression>>;
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using StoredNamed = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    using Stored = std::tuple<StoredNamed, StoredExpressions, StoredOrdering, bool, bool>;
    struct GCArgs { GCBase base; Stored fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<WindowExec>;
    static Prepared prepare(PlanningOwnerAccess &, NamedList, Expressions, catalyst::SortOrder::Ordering, Ptr,
        bool = false, bool = false);
public:
    WindowExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { WindowExecBase::Trace(visitor); fields_.Trace(visitor); }
    NamedList window_expressions() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredNamed>::read(access, std::get<0>(fields_.get<0>()));
    }
    Expressions partition_spec() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredExpressions>::read(access, std::get<1>(fields_.get<0>()));
    }
    catalyst::SortOrder::Ordering order_spec() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOrdering>::read(access, std::get<2>(fields_.get<0>()));
    }
    bool require_all_cluster_keys_for_distribution() const override { return std::get<3>(fields_.get<0>()); }
    bool uses_global_ntile_phases() const { return std::get<4>(fields_.get<0>()); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override;
    catalyst::SortOrder::Ordering output_ordering() const override;
    catalyst::PartitioningPtr output_partitioning() const override;
    std::string node_name() const override { return "Window"; }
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
