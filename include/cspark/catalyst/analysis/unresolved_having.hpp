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
namespace cspark::catalyst {
// unresolved.scala:1094-1100. Describes HAVING; resolution to Filter is separate.
class UnresolvedHaving final : public UnresolvedUnaryNode {
public:
    UnresolvedHaving(Expression::Ptr condition, Ptr child) : UnresolvedUnaryNode(std::move(child)), condition_(std::move(condition)) {
        if(!condition_)throw std::invalid_argument("null HAVING condition");
    }
    const Expression::Ptr &having_condition() const { return condition_; }
    std::string node_name() const override { return "UnresolvedHaving"; }
    std::string arg_string(size_t) const override { return condition_->simple_string(); }
    std::string code_arguments() const override { return condition_->as_code()+","+child()->as_code(); }
    JsonFields json_fields() const override { return {{"havingCondition",condition_->to_json()},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {condition_}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if(expressions.size()!=1)throw std::invalid_argument("HAVING expression arity");
        return std::make_shared<UnresolvedHaving>(expressions[0],child());
    }
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=1)throw std::invalid_argument("HAVING child arity");
        return std::make_shared<UnresolvedHaving>(condition_,children[0]);
    }
    bool same_parameters(const LogicalPlan &p) const override { return condition_->fast_equals(*static_cast<const UnresolvedHaving &>(p).condition_); }
    size_t parameter_hash() const override { return condition_->hash_code(); }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::UNRESOLVED_HAVING}; }
private:
    const Expression::Ptr condition_;
};
} // namespace cspark::catalyst
