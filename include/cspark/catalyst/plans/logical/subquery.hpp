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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
namespace cspark::catalyst {
// Source basicLogicalOperators.scala:61–70; optimization boundary, not a subquery evaluator.
class Subquery final : public OrderPreservingUnaryNode {
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        AliasProjectionOptions options;
        std::tuple<bool> fields;
    };
    friend struct NodeFactory<Subquery>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, bool correlated, AliasProjectionOptions options = {}) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), options, {correlated}};
    }
public:
    Subquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : OrderPreservingUnaryNode(access, std::move(args.origin), std::move(args.children), args.options), fields_(std::move(args.fields)) {}
    bool correlated() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { OrderPreservingUnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    static PlanningBorrow<const Subquery> from_expression(const SubqueryExpression<LogicalPlan> &expression) {
        auto access = CurrentAccess::get();
        return NodeFactory<Subquery>::make(access, expression.plan(), SubqueryExpression<LogicalPlan>::has_correlated_subquery(expression));
    }
    std::string node_name() const override { return "Subquery"; }
    std::string arg_string(size_t) const override { return correlated() ? "correlated=true" : "correlated=false"; }
    std::string code_arguments() const override { return child()->as_code() + "," + (correlated() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"correlated", correlated() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("Subquery has no expression fields");
        return copy_with_children({child()});
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<Subquery>::make(access, children.at(0), correlated(), alias_projection_options());
    }
    bool same_parameters(const LogicalPlan &other) const override { return correlated() == static_cast<const Subquery &>(other).correlated(); }
    size_t parameter_hash() const override { return std::hash<bool>{}(correlated()); }
private:
    PlanningFields<bool> fields_;
};
} // namespace cspark::catalyst
