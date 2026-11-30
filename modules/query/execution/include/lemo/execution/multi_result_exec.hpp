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
// Apache Spark 4.0.1 MultiResultExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"

namespace lemo::execution {
class MultiResultExec final : public SparkPlan {
    using StoredChildren = std::vector<cppgc::Member<const SparkPlan>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<StoredChildren> fields; };
    friend struct catalyst::NodeFactory<MultiResultExec>;
    static GCArgs prepare(PlanningOwnerAccess &, Children);
public:
    MultiResultExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkPlan(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    catalyst::PlanningChildrenView<const SparkPlan> children() const override {
        return member_view(fields_.get<0>());
    }
    Attributes output() const override;
    std::string node_name() const override { return "MultiResult"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override;
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override {
        SparkPlan::Trace(visitor);
        fields_.Trace(visitor);
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<StoredChildren> fields_;
};
} // namespace lemo::execution
