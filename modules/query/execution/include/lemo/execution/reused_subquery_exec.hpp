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
namespace lemo::execution {
// basicPhysicalOperators.scala:901-916. The retained subquery is not a tree child.
class ReusedSubqueryExec final : public catalyst::LeafLike<BaseSubqueryExec> {
    using Base = catalyst::LeafLike<BaseSubqueryExec>;
    struct GCArgs {
        PreparedOrigin origin;
        PreparedChildren children;
        std::tuple<cppgc::Member<const BaseSubqueryExec>> fields;
    };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<ReusedSubqueryExec>;
    static Prepared prepare(PlanningOwnerAccess &, PlanningBorrow<const BaseSubqueryExec>);
public:
    ReusedSubqueryExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    const std::string &name() const override;
    CollectedSubqueryResult::Ptr execute_collect() const override;
    Ptr child() const override { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::AttributeSet produced_attributes() const override { return output_set(); }
    std::string node_name() const override { return "ReusedSubquery"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
    std::string verbose_string_with_operator_id(int32_t max_fields = 25) const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return child()->hash_code(); }
    Ptr do_canonicalize() const override { return child()->canonicalized(); }
    void do_prepare() const override { child()->prepare(); }
    PlanningRDD::Ptr do_execute() const override { return child()->execute(); }
private:
    catalyst::PlanningFields<cppgc::Member<const BaseSubqueryExec>> fields_;
};
} // namespace lemo::execution
