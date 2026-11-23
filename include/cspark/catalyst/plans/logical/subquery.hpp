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
public:
    Subquery(Ptr child, bool correlated, AliasProjectionOptions options = {})
        : OrderPreservingUnaryNode(std::move(child), options), correlated_(correlated) {}
    bool correlated() const { return correlated_; }
    Attributes output() const override { return child()->output(); }
    static std::shared_ptr<const Subquery> from_expression(const SubqueryExpression<LogicalPlan> &expression) {
        return std::make_shared<Subquery>(expression.plan(), SubqueryExpression<LogicalPlan>::has_correlated_subquery(expression));
    }
    std::string node_name() const override { return "Subquery"; }
    std::string arg_string(size_t) const override { return correlated_ ? "correlated=true" : "correlated=false"; }
    std::string code_arguments() const override { return child()->as_code() + "," + (correlated_ ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"correlated", correlated_ ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("Subquery has no expression fields");
        return copy_with_children(children());
    }
    Ptr copy_with_children(Children children) const override {
        return std::make_shared<Subquery>(children.at(0), correlated_, alias_projection_options());
    }
    bool same_parameters(const LogicalPlan &other) const override { return correlated_ == static_cast<const Subquery &>(other).correlated_; }
    size_t parameter_hash() const override { return std::hash<bool>{}(correlated_); }
private:
    const bool correlated_;
};
} // namespace cspark::catalyst
