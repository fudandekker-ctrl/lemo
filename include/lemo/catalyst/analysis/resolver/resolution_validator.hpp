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
#include "lemo/catalyst/analysis/resolver/attribute_scope_stack.hpp"
#include "lemo/catalyst/analysis/resolver/expression_resolution_validator.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include <unordered_set>
namespace lemo::catalyst {
class View;
class ResolvedInlineTable;
class ResolutionValidator final : public execution::PlanningHeapObject {
    struct GCArgs{std::tuple<cppgc::Member<const ExpressionResolutionValidator>,cppgc::Member<const AttributeScopeStack>,std::unordered_set<int64_t>> fields;};friend struct NodeFactory<ResolutionValidator>;
    static GCArgs prepare(PlanningOwnerAccess &access){auto scope=NodeFactory<AttributeScopeStack>::make(access);auto expressions=NodeFactory<ExpressionResolutionValidator>::make(access,scope);return {{access.member(expressions),access.member(scope),std::unordered_set<int64_t>{}}};}
public:
    ResolutionValidator(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void validate_plan(const LogicalPlan::Ptr &)const;
private:
    friend class ExpressionResolutionValidator;
    void validate(const LogicalPlan::Ptr &) const;
    void validate_with(const WithCTE &) const;
    void validate_cte_relation_def(const CTERelationDef &) const;
    void validate_cte_relation_ref(const CTERelationRef &) const;
    void validate_aggregate(const Aggregate &) const;
    void validate_project(const Project &) const;
    void validate_filter(const Filter &) const;
    void validate_subquery_alias(const SubqueryAlias &) const;
    void validate_view(const View &) const;
    void validate_inline_table(const ResolvedInlineTable &) const;
    void validate_global_limit(const GlobalLimit &) const;
    void validate_local_limit(const LocalLimit &) const;
    void validate_distinct(const Distinct &) const;
    void validate_relation(const LogicalPlan &) const;
    void validate_union(const Union &) const;
    void handle_operator_output(const LogicalPlan &) const;
    PlanningBorrow<const ExpressionResolutionValidator> expression_validator()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    PlanningBorrow<const AttributeScopeStack> attribute_scope_stack()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
    mutable PlanningFields<cppgc::Member<const ExpressionResolutionValidator>,cppgc::Member<const AttributeScopeStack>,std::unordered_set<int64_t>> fields_;
};
} // namespace lemo::catalyst
