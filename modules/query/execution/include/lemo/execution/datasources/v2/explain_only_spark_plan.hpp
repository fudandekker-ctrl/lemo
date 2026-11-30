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
// Apache Spark 4.0.1 ExplainOnlySparkPlan.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"

namespace lemo::execution::datasources::v2 {
class ExplainOnlySparkPlan final : public catalyst::LeafLike<SparkPlan> {
    using Base = catalyst::LeafLike<SparkPlan>;
    struct GCArgs {
        PreparedOrigin origin;
        PreparedChildren children;
        std::tuple<cppgc::Member<const catalyst::LogicalPlan>> fields;
    };
    friend struct catalyst::NodeFactory<ExplainOnlySparkPlan>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::LogicalPlan::Ptr);
public:
    ExplainOnlySparkPlan(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::LogicalPlan::Ptr to_explain() const {
        return catalyst::CurrentAccess::get().local(fields_.get<0>());
    }
    Attributes output() const override { return {}; }
    std::string simple_string(int32_t max_fields = 25) const override {
        return to_explain()->simple_string(max_fields);
    }
    std::string node_name() const override { return "ExplainOnlySparkPlan"; }
    std::string arg_string(int32_t max_fields) const override { return to_explain()->simple_string(max_fields); }
    std::string code_arguments() const override { return to_explain()->as_code(); }
    JsonFields json_fields() const override { return {{"toExplain", to_explain()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return to_explain()->hash_code(); }
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::LogicalPlan>> fields_;
};
} // namespace lemo::execution::datasources::v2
