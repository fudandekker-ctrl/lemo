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
#include "cspark/catalyst/analysis/unresolved_inline_table.hpp"
#include "cspark/catalyst/analysis/inline_table_backend.hpp"
#include "cspark/catalyst/expressions/alias_helper.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::catalyst {
class EvaluateUnresolvedInlineTable : public execution::PlanningHeapObject, protected AliasHelper {
    struct GCArgs { std::tuple<cppgc::Member<const InlineTableTypeCoercion>,cppgc::Member<const InlineTableEvaluator>> fields; };
    friend struct NodeFactory<EvaluateUnresolvedInlineTable>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const InlineTableTypeCoercion>,PlanningBorrow<const InlineTableEvaluator>);
public:
    EvaluateUnresolvedInlineTable(PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v);fields_.Trace(v); }
    LogicalPlan::Ptr evaluate(const PlanningBorrow<const UnresolvedInlineTable> &) const;
    LogicalPlan::Ptr evaluate_unresolved_inline_table(const UnresolvedInlineTable &) const;
    void validate_input_dimension(const UnresolvedInlineTable &) const;
    void validate_input_evaluable(const UnresolvedInlineTable &) const;
    PlanningBorrow<const ResolvedInlineTable> find_common_types_and_cast(const UnresolvedInlineTable &) const;
private:
    PlanningBorrow<const InlineTableTypeCoercion> coercion() const {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    PlanningBorrow<const InlineTableEvaluator> evaluator() const {auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    PlanningFields<cppgc::Member<const InlineTableTypeCoercion>,cppgc::Member<const InlineTableEvaluator>> fields_;
};
class ResolveInlineTables final : public Rule<LogicalPlan> {
    struct GCArgs { std::string name;std::tuple<cppgc::Member<const EvaluateUnresolvedInlineTable>> fields; };
    friend struct NodeFactory<ResolveInlineTables>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const InlineTableTypeCoercion> coercion,PlanningBorrow<const InlineTableEvaluator> evaluator) {
        std::string name="org.apache.spark.sql.catalyst.analysis.ResolveInlineTables";
        auto evaluate=NodeFactory<EvaluateUnresolvedInlineTable>::make(access,std::move(coercion),std::move(evaluator));
        return {std::move(name),{access.member(evaluate)}};
    }
public:
    ResolveInlineTables(PlanningOwnerAccess &access,GCArgs &&args) noexcept:Rule(access,std::move(args.name)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Rule::Trace(v);fields_.Trace(v); }
    Ptr apply(const Ptr &) const override;
private:
    PlanningBorrow<const EvaluateUnresolvedInlineTable> evaluate() const {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    PlanningFields<cppgc::Member<const EvaluateUnresolvedInlineTable>> fields_;
};
} // namespace cspark::catalyst
