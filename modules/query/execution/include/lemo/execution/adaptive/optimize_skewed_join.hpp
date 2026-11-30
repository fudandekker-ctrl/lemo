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
// C++ adaptation of Spark 4.0.1 OptimizeSkewedJoin.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/catalyst/plans/join_types.hpp"
namespace lemo::execution::adaptive {
// Source planning-only LeafExecNode. The protected plan is a non-child field
// so EnsureRequirements cannot descend into an already split join input.
class SkewJoinChildWrapper final : public LeafExecNode {
    struct GCArgs { GCBase base; cppgc::Member<const SparkPlan> plan; };
    friend struct catalyst::NodeFactory<SkewJoinChildWrapper>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr);
public:
    SkewJoinChildWrapper(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), plan_(args.plan) {}
    Ptr plan() const { return catalyst::CurrentAccess::get().local(plan_); }
    Attributes output() const override { return plan()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return plan()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return plan()->output_ordering(); }
    std::string node_name() const override { return "SkewJoinChildWrapper"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return plan()->as_code(); }
    JsonFields json_fields() const override { return {{"plan", plan()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); v->Trace(plan_); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return plan()->hash_code(); }
    PlanningRDD::Ptr do_execute() const override;
private:
    cppgc::Member<const SparkPlan> plan_;
};
class OptimizeSkewedJoin final : public catalyst::Rule<SparkPlan> {
    struct GCArgs { cppgc::Member<const exchange::EnsureRequirements> requirements; };
    friend struct catalyst::NodeFactory<OptimizeSkewedJoin>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const exchange::EnsureRequirements>);
public:
    OptimizeSkewedJoin(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.adaptive.OptimizeSkewedJoin"), requirements_(args.requirements) {}
    int64_t get_skew_threshold(int64_t median_size) const;
    Ptr optimize_skew_join(const Ptr &) const;
    Ptr apply(const Ptr &) const override;
    void Trace(cppgc::Visitor *v) const override { Rule<SparkPlan>::Trace(v); v->Trace(requirements_); }
private:
    static PlanningBorrow<const ShuffleQueryStageExec> shuffle_stage(const Ptr &);
    static int64_t median_size(const std::vector<int64_t> &);
    int64_t target_size(const std::vector<int64_t> &, int64_t) const;
    std::optional<std::pair<Ptr, Ptr>> try_optimize_join_children(
        PlanningBorrow<const ShuffleQueryStageExec>, PlanningBorrow<const ShuffleQueryStageExec>, catalyst::JoinType::Ptr) const;
    cppgc::Member<const exchange::EnsureRequirements> requirements_;
};
} // namespace lemo::execution::adaptive
