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

// Spark 4.0.1 SubqueryAdaptiveBroadcastExec.scala,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::execution {
// The upstream DPP placeholder is intentionally not executable. build_plan is
// a retained logical field, not an ordinary physical child or expression.
class SubqueryAdaptiveBroadcastExec final : public catalyst::FixedArityLike<BaseSubqueryExec, 1> {
    using Base = catalyst::FixedArityLike<BaseSubqueryExec, 1>;
    using Keys = std::vector<cppgc::Member<const catalyst::Expression>>;
    using Stored = std::tuple<std::string, std::vector<int32_t>, bool,
        cppgc::Member<const catalyst::LogicalPlan>, Keys>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Stored fields; };
    friend struct catalyst::NodeFactory<SubqueryAdaptiveBroadcastExec>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, std::vector<int32_t>, bool,
        catalyst::LogicalPlan::Ptr, Expressions, Ptr);
public:
    SubqueryAdaptiveBroadcastExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const std::string &name() const override { return fields_.get<0>(); }
    const std::vector<int32_t> &indices() const { return fields_.get<1>(); }
    bool only_in_broadcast() const { return fields_.get<2>(); }
    catalyst::LogicalPlan::Ptr build_plan() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    Expressions build_keys() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<Keys>::read(access, fields_.get<4>());
    }
    Ptr child() const override { return children()[0]; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SubqueryAdaptiveBroadcast"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return build_keys(); }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<std::string, std::vector<int32_t>, bool,
        cppgc::Member<const catalyst::LogicalPlan>, Keys> fields_;
};
} // namespace lemo::execution
