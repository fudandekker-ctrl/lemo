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
#include "lemo/catalyst/analysis/unresolved_plan.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"

namespace lemo::catalyst {
class PlanWithUnresolvedIdentifier final : public UnresolvedPlanNode<LogicalPlan> {
public:
    using BuilderSignature = Ptr(const std::vector<std::string> &, const Children &);
    using PlanBuilder = PlanningClosure<BuilderSignature>;
    using IdentifierBuilder = PlanningClosure<Ptr(const std::vector<std::string> &)>;
private:
    using Base = UnresolvedPlanNode<LogicalPlan>;
    using StoredChildren = std::vector<cppgc::Member<const LogicalPlan>>;
    using StoredBuilder = PlanningClosureField<BuilderSignature>;
    struct GCArgs {
        PreparedOrigin origin;
        std::tuple<cppgc::Member<const Expression>, StoredChildren, StoredBuilder> fields;
    };
    friend struct NodeFactory<PlanWithUnresolvedIdentifier>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr identifier_expr,
            Children children, PlanBuilder plan_builder) {
        auto origin = capture_origin();
        if (!identifier_expr) throw std::invalid_argument("null identifier expression");
        if (!plan_builder) throw std::invalid_argument("missing identifier plan builder");
        StoredChildren stored;
        for (const auto &child : children) {
            if (!child) throw std::invalid_argument("null identifier plan child");
            stored.push_back(access.member(child));
        }
        return {std::move(origin), {access.member(identifier_expr), std::move(stored),
            FieldCodec<PlanBuilder>::store(access, plan_builder)}};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr identifier_expr,
            IdentifierBuilder plan_builder) {
        if (!plan_builder) throw std::invalid_argument("missing identifier plan builder");
        using Captures = std::tuple<IdentifierBuilder>;
        auto wrapped = PlanBuilder::make(access, Captures(plan_builder),
            [](PlanningOwnerAccess &, const Captures &captures, const std::vector<std::string> &names,
                    const Children &) -> Ptr { return std::get<0>(captures)(names); });
        return prepare(access, std::move(identifier_expr), {}, std::move(wrapped));
    }
public:
    PlanWithUnresolvedIdentifier(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Expression::Ptr identifier_expr() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    PlanningChildrenView<const LogicalPlan> children() const final { return member_view(fields_.get<1>()); }
    PlanBuilder plan_builder() const { auto access = CurrentAccess::get(); return FieldRead<StoredBuilder>::read(access, fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "PlanWithUnresolvedIdentifier"; }
    std::string arg_string(int32_t max_fields) const override { return identifier_expr()->simple_string(max_fields); }
    std::string code_arguments() const override { return identifier_expr()->as_code() + ',' + children_json() + ",<planBuilder>"; }
    JsonFields json_fields() const override {
        return {{"identifierExpr", identifier_expr()->to_json()}, {"children", children_json()},
            {"planBuilder", quote_json("<planning closure>")}};
    }
protected:
    Expressions expression_arguments() const override { return {identifier_expr()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<PlanWithUnresolvedIdentifier>::make(access, identifier_expr(), std::move(children), plan_builder());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != 1) throw std::invalid_argument("identifier expression arity");
        auto access = CurrentAccess::get();
        return NodeFactory<PlanWithUnresolvedIdentifier>::make(access, expressions[0], children().to_vector(), plan_builder());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const PlanWithUnresolvedIdentifier &>(plan);
        auto access = CurrentAccess::get();
        return identifier_expr()->fast_equals(*other.identifier_expr()) &&
            access.same_identity(plan_builder().state(), other.plan_builder().state());
    }
    size_t parameter_hash() const override {
        auto access = CurrentAccess::get();
        return identifier_expr()->hash_code() * 31U + access.identity_hash(plan_builder().state());
    }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_IDENTIFIER}; }
private:
    std::string children_json() const {
        std::string result = "[";
        for (const auto &child : children()) { if (result.size() > 1) result += ','; result += child->to_json(); }
        return result + ']';
    }
    PlanningFields<cppgc::Member<const Expression>, StoredChildren, StoredBuilder> fields_;
};
} // namespace lemo::catalyst
