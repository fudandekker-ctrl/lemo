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

// Planning/collection adapters for Spark 4.0.1 basicPhysicalOperators.scala
// and SubqueryBroadcastExec.scala, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
namespace lemo::execution {
// Native backend owns asynchronous submission and completed batch storage.
// The owner never blocks or builds a second row/hash representation.
class CollectedSubqueryExec : public catalyst::FixedArityLike<BaseSubqueryExec, 1> {
    using Base = catalyst::FixedArityLike<BaseSubqueryExec, 1>;
public:
    Ptr child() const override { return children()[0]; }
    CollectedSubqueryResult::Ptr execute_collect() const final;
    virtual std::optional<int32_t> max_num_rows() const { return {}; }
    void Trace(cppgc::Visitor *v) const override { Base::Trace(v); v->Trace(result_); }
protected:
    CollectedSubqueryExec(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedChildren &&children) noexcept
        : Base(access, std::move(origin), std::move(children)) {}
    void do_prepare() const final;
    PlanningRDD::Ptr do_execute() const final;
private:
    mutable cppgc::Member<const CollectedSubqueryResult> result_;
};
class SubqueryExec final : public CollectedSubqueryExec {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string, std::optional<int32_t>> fields; };
    friend struct catalyst::NodeFactory<SubqueryExec>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, Ptr, std::optional<int32_t> = {});
public:
    static PlanningBorrow<const SubqueryExec> create_for_scalar_subquery(PlanningOwnerAccess &, std::string, Ptr);
    SubqueryExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CollectedSubqueryExec(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &name() const override { return fields_.get<0>(); }
    std::optional<int32_t> max_num_rows() const override { return fields_.get<1>(); }
    CollectedPlanResult::Ptr execute_take(int32_t) const override;
    CollectedPlanResult::Ptr execute_tail(int32_t) const override;
    std::string node_name() const override { return "Subquery"; }
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override { return name(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { CollectedSubqueryExec::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr do_canonicalize() const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    catalyst::PlanningFields<std::string, std::optional<int32_t>> fields_;
};
class SubqueryBroadcastExec final : public CollectedSubqueryExec {
    using Keys = catalyst::FieldCodec<Expressions>::Stored;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<std::string, std::vector<int32_t>, Keys> fields; };
    friend struct catalyst::NodeFactory<SubqueryBroadcastExec>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, std::vector<int32_t>, Expressions, Ptr);
public:
    SubqueryBroadcastExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : CollectedSubqueryExec(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &name() const override { return fields_.get<0>(); }
    const std::vector<int32_t> &indices() const { return fields_.get<1>(); }
    Expressions build_keys() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<Keys>::read(access, fields_.get<2>()); }
    Attributes output() const override;
    std::string node_name() const override { return "SubqueryBroadcast"; }
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override { return name(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { CollectedSubqueryExec::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override { return build_keys(); }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr do_canonicalize() const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    catalyst::PlanningFields<std::string, std::vector<int32_t>, Keys> fields_;
};
} // namespace lemo::execution
