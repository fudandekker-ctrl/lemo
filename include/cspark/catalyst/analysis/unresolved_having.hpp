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
#include "cspark/catalyst/analysis/unresolved_plan.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
namespace cspark::catalyst {
// unresolved.scala:1094-1100. Describes HAVING; resolution to Filter is separate.
class UnresolvedHaving final : public UnresolvedUnaryNode {
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Expression>> fields;
    };
    friend struct NodeFactory<UnresolvedHaving>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr condition, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
        if (!condition) throw std::invalid_argument("null HAVING condition");
        return {std::move(origin), std::move(children), {access.member(condition)}};
    }
public:
    UnresolvedHaving(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedUnaryNode(access, std::move(args.origin), std::move(args.children)),
          fields_(std::move(args.fields)) {}
    Expression::Ptr having_condition() const {
        auto access = CurrentAccess::get();
        return access.local(fields_.get<0>());
    }
    void Trace(cppgc::Visitor *visitor) const { UnresolvedUnaryNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedHaving"; }
    std::string arg_string(size_t) const override { return having_condition()->simple_string(); }
    std::string code_arguments() const override { return having_condition()->as_code()+","+child()->as_code(); }
    JsonFields json_fields() const override { return {{"havingCondition",having_condition()->to_json()},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {having_condition()}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size()!=1) throw std::invalid_argument("HAVING expression arity");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedHaving>::make(access, expressions[0], child());
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size()!=1) throw std::invalid_argument("HAVING child arity");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedHaving>::make(access, having_condition(), children[0]);
    }
    bool same_parameters(const LogicalPlan &p) const override {
        return having_condition()->fast_equals(*static_cast<const UnresolvedHaving &>(p).having_condition());
    }
    size_t parameter_hash() const override { return having_condition()->hash_code(); }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::UNRESOLVED_HAVING}; }
private:
    PlanningFields<cppgc::Member<const Expression>> fields_;
};
} // namespace cspark::catalyst
