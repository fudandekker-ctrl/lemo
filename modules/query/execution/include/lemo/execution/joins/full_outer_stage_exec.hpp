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
namespace lemo::execution::joins {
// Internal phases of fixed Spark BNLJ.defaultJoin. No generic window or
// distinct capability is introduced by these complete-input descriptions.
enum class FullOuterStage { NumberBuild = 1, MatchedBuildIds = 2 };
class FullOuterStageExec final : public UnaryExecNode {
    using Output = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs { GCBase base; std::tuple<FullOuterStage,Output> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<FullOuterStageExec>;
    static Prepared prepare(PlanningOwnerAccess &, FullOuterStage, Attributes, Ptr);
public:
    FullOuterStageExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *v) const override { UnaryExecNode::Trace(v); fields_.Trace(v); }
    FullOuterStage phase() const { return fields_.get<0>(); }
    Attributes output() const override { auto a=catalyst::CurrentAccess::get();return catalyst::FieldRead<Output>::read(a,fields_.get<1>()); }
    catalyst::PartitioningPtr output_partitioning() const override;
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override;
    catalyst::AttributeSet references() const override { return child()->output_set(); }
    std::string node_name() const override { return phase()==FullOuterStage::NumberBuild?"FullOuterBuildRows":"FullOuterMatchedIds"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return std::to_string(unsigned(phase())); }
    JsonFields json_fields() const override { return {{"phase",std::to_string(unsigned(phase()))}}; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr do_canonicalize() const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<FullOuterStage,Output> fields_;
};
}
