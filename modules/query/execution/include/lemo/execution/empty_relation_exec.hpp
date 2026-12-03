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
#include "lemo/execution/input_rdd_codegen.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::execution {
class EmptyRelationExec final : public InputRDDCodegenNode<LeafExecNode> {
    using Shape = InputRDDCodegenNode<LeafExecNode>;
    using Stored = std::tuple<cppgc::Member<const catalyst::LogicalPlan>,
        std::vector<cppgc::Member<const catalyst::Attribute>>>;
    struct GCArgs { GCBase base; Stored fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<EmptyRelationExec>;
    static Prepared prepare(PlanningOwnerAccess &, catalyst::LogicalPlan::Ptr);
public:
    EmptyRelationExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    catalyst::LogicalPlan::Ptr logical() const {
        return catalyst::CurrentAccess::get().local(fields_.get<0>());
    }
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<std::tuple_element_t<1, Stored>>::read(access, fields_.get<1>());
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); input_rdd_.Trace(visitor); }
    PlanningRDD::Ptr input_rdd() const override;
    std::string node_name() const override { return "EmptyRelation"; }
    std::string arg_string(int32_t) const override { return "[plan_id=" + std::to_string(id()) + ']'; }
    std::string code_arguments() const override { return logical()->as_code(); }
    JsonFields json_fields() const override { return {{"logical", logical()->to_json()}}; }
    CollectedPlanResult::Ptr execute_collect() const override { return CollectedPlanResult::empty(output()); }
    CollectedPlanResult::Ptr execute_take(int32_t) const override { return CollectedPlanResult::empty(output()); }
    CollectedPlanResult::Ptr execute_tail(int32_t) const override { return CollectedPlanResult::empty(output()); }
    using SparkPlan::generate_tree_string;
    void generate_tree_string(int32_t depth, LastChildren, TreeStringAppend, bool verbose,
        std::string prefix, bool add_suffix, int32_t max_fields, bool print_node_id, int32_t indent = 0) const override;
protected:
    bool create_unsafe_projection() const override { return false; }
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &other) const override {
        return logical()->fast_equals(*static_cast<const EmptyRelationExec &>(other).logical());
    }
    size_t parameter_hash() const override { return logical()->hash_code(); }
    Ptr do_canonicalize() const override;
    PlanningRDD::Ptr do_execute() const override;
    PlanningRDD::Ptr do_execute_columnar() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::LogicalPlan>,
        std::vector<cppgc::Member<const catalyst::Attribute>>> fields_;
    mutable catalyst::PlanningStageState<PlanningRDD> input_rdd_;
};
} // namespace lemo::execution
