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
#include "lemo/execution/joins/hash_join.hpp"
#include "lemo/execution/joins/hashed_relation_broadcast_mode.hpp"
namespace lemo::execution::joins {
struct BroadcastHashJoinOptions { int32_t output_partitioning_expand_limit = 8; };
class BroadcastHashJoinExec final : public HashJoin<> {
    using StoredExpressions = std::vector<cppgc::Member<const catalyst::Expression>>;
    using StoredCondition = std::optional<cppgc::Member<const catalyst::Expression>>;
    using Stored = std::tuple<StoredExpressions, StoredExpressions, cppgc::Member<const catalyst::JoinType>, StoredCondition, catalyst::QualifiedNative<catalyst::BuildSide>, bool, int32_t>;
    struct GCArgs { GCBase base; Stored fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<BroadcastHashJoinExec>;
    static Prepared prepare(PlanningOwnerAccess &, Expressions, Expressions, catalyst::JoinType::Ptr, catalyst::BuildSide, std::optional<catalyst::Expression::Ptr>, Ptr, Ptr, bool = false, BroadcastHashJoinOptions = {});
public:
    BroadcastHashJoinExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { HashJoin<>::Trace(visitor); fields_.Trace(visitor); visitor->Trace(partitioning_); }
    Expressions left_keys() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredExpressions>::read(access, std::get<0>(fields_.get<0>()));
    }
    Expressions right_keys() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredExpressions>::read(access, std::get<1>(fields_.get<0>()));
    }
    catalyst::JoinType::Ptr join_type() const override { return catalyst::CurrentAccess::get().local(std::get<2>(fields_.get<0>())); }
    std::optional<catalyst::Expression::Ptr> condition() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredCondition>::read(access, std::get<3>(fields_.get<0>()));
    }
    catalyst::BuildSide build_side() const override { return std::get<4>(fields_.get<0>()).get(); }
    bool is_null_aware_anti_join() const { return std::get<5>(fields_.get<0>()); }
    BroadcastHashJoinOptions options() const { return {std::get<6>(fields_.get<0>())}; }
    catalyst::PartitioningPtr output_partitioning() const override;
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override;
    std::string node_name() const override { return "BroadcastHashJoin"; }
    std::string arg_string(int32_t max_fields = 25) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PartitioningPtr expand(const catalyst::PartitioningPtr &) const;
    catalyst::PlanningFields<Stored> fields_;
    mutable cppgc::Member<const catalyst::Partitioning> partitioning_;
};
} // namespace lemo::execution::joins
