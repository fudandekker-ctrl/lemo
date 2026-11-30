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
// Spark 4.0.1 subquery.scala InSubqueryExec,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/subquery.hpp"
#include "lemo/catalyst/expressions/predicates.hpp"
#include "lemo/catalyst/expressions/in_set.hpp"
namespace lemo::catalyst { class CreateNamedStruct; }
namespace lemo::execution {
// Actual broadcast role. A local collection is deliberately not a Broadcast.
// Concrete publication/transport providers are required and remain external.
class SubqueryResultBroadcast : public PlanningHeapObject {
protected:
    explicit SubqueryResultBroadcast(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const SubqueryResultBroadcast>;
    virtual CollectedSubqueryResult::Ptr value() const = 0;
};
class InSubqueryRuntime : public PlanningHeapObject {
protected:
    explicit InSubqueryRuntime(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const InSubqueryRuntime>;
    // Source PlanSubqueries constructs a named row for multi-column IN. The
    // engine must bind that exact constructor before its native type is used.
    virtual PlanningBorrow<const catalyst::CreateNamedStruct> bind_row_value(
        PlanningBorrow<const catalyst::CreateNamedStruct>) const {
        throw std::logic_error("IN subquery native named-row binder unavailable");
    }
    // Native equivalent of rows-as-row-values or extracting column zero.
    // None of these calls may block the planning owner or select an Attempt.
    virtual CollectedSubqueryResult::Ptr select_values(CollectedSubqueryResult::Ptr,
        const duckdb::LogicalType &child_type, bool multiple_columns) const = 0;
    virtual SubqueryResultBroadcast::Ptr broadcast(CollectedSubqueryResult::Ptr) const = 0;
    virtual PlanningBorrow<const catalyst::InSet> make_in_set(catalyst::Expression::Ptr,
        CollectedSubqueryResult::Ptr) const = 0;
};
class InSubqueryExec final : public catalyst::Predicate<catalyst::UnaryLike<ExecSubqueryExpression>> {
    using Base = catalyst::Predicate<catalyst::UnaryLike<ExecSubqueryExpression>>;
    using Stored = std::tuple<cppgc::Member<const BaseSubqueryExec>, catalyst::ExprId, bool,
        cppgc::Member<const InSubqueryRuntime>, cppgc::Member<const SubqueryResultBroadcast>,
        cppgc::Member<const CollectedSubqueryResult>, cppgc::Member<const catalyst::InSet>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Stored fields; };
    friend struct catalyst::NodeFactory<InSubqueryExec>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::Expression::Ptr, PlanPtr,
        catalyst::ExprId, InSubqueryRuntime::Ptr, bool = true,
        SubqueryResultBroadcast::Ptr = {}, CollectedSubqueryResult::Ptr = {});
public:
    InSubqueryExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    PlanPtr plan() const override { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::ExprId expr_id() const override { return fields_.get<1>(); }
    bool is_dynamic_pruning() const { return fields_.get<2>(); }
    bool nullable() const override { return child()->nullable(); }
    PlanningBorrow<const catalyst::PlanExpression<BaseSubqueryExec>> with_new_plan(PlanPtr) const override;
    void update_result() const override;
    // DPP creates a fresh dynamic predicate, retaining only its native runtime.
    PlanningBorrow<const InSubqueryExec> with_new_pruning_plan(PlanPtr) const;
    CollectedSubqueryResult::Ptr values() const { return catalyst::CurrentAccess::get().local(fields_.get<5>()); }
    // The native compilation boundary consumes this original lazy InSet.
    // This is explicit; no production default compiler installation is implied.
    PlanningBorrow<const catalyst::InSet> prepared_in_set() const;
    std::string node_name() const override { return "InSubqueryExec"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields) + " IN " + plan()->name(); }
    std::string code_arguments() const override { return child()->as_code() + ", " + plan()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()}, {"plan",plan()->to_json()}}; }
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const catalyst::Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<catalyst::TreePattern> node_patterns_internal() const override { return {catalyst::TreePattern::IN_SUBQUERY_EXEC}; }
private:
    InSubqueryRuntime::Ptr runtime() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    SubqueryResultBroadcast::Ptr result_broadcast() const { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }
    void prepare_result() const;
    mutable catalyst::PlanningFields<cppgc::Member<const BaseSubqueryExec>, catalyst::ExprId, bool,
        cppgc::Member<const InSubqueryRuntime>, cppgc::Member<const SubqueryResultBroadcast>,
        cppgc::Member<const CollectedSubqueryResult>, cppgc::Member<const catalyst::InSet>> fields_;
};
} // namespace lemo::execution
