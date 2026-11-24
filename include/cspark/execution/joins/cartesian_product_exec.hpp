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
#include "cspark/execution/joins/base_join_exec.hpp"
namespace cspark::execution::joins {
class CartesianProductExec final : public BaseJoinExec {
    using StoredCondition = std::optional<cppgc::Member<const catalyst::Expression>>;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const catalyst::JoinType>, std::optional<cppgc::Member<const catalyst::Expression>>> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<CartesianProductExec>;
    static Prepared prepare(PlanningOwnerAccess &, Ptr, Ptr, std::optional<catalyst::Expression::Ptr> = {});
public:
    CartesianProductExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    catalyst::JoinType::Ptr join_type() const override { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    Expressions left_keys() const override { return {}; }
    Expressions right_keys() const override { return {}; }
    std::optional<catalyst::Expression::Ptr> condition() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredCondition>::read(access, fields_.get<1>());
    }
    void Trace(cppgc::Visitor *visitor) const override { BaseJoinExec::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override;
    std::string node_name() const override { return "CartesianProduct"; }
    std::string arg_string(size_t max_fields = 25) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::JoinType>, std::optional<cppgc::Member<const catalyst::Expression>>> fields_;
};
} // namespace cspark::execution::joins
