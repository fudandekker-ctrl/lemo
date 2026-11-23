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
class UnresolvedSubqueryColumnAliases final : public UnresolvedUnaryNode {
public:
    UnresolvedSubqueryColumnAliases(std::vector<std::string> names, Ptr child)
        : UnresolvedUnaryNode(std::move(child)), names_(std::move(names)) {}
    const std::vector<std::string> &output_column_names() const { return names_; }
    std::string node_name() const override { return "UnresolvedSubqueryColumnAliases"; }
    std::string arg_string(size_t) const override {
        std::string result = "[";
        for (size_t i = 0; i < names_.size(); ++i) { if (i) result += ", "; result += names_[i]; }
        return result + ']';
    }
    std::string code_arguments() const override { return arg_string(25) + ',' + child()->as_code(); }
    JsonFields json_fields() const override {
        std::string names = "[";
        for (size_t i = 0; i < names_.size(); ++i) { if (i) names += ','; names += quote_json(names_[i]); }
        return {{"outputColumnNames", names + ']'}, {"child", child()->to_json()}};
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("subquery column aliases has no expressions");
        return std::make_shared<UnresolvedSubqueryColumnAliases>(names_, child());
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("subquery column aliases child arity");
        return std::make_shared<UnresolvedSubqueryColumnAliases>(names_, children[0]);
    }
    bool same_parameters(const LogicalPlan &p) const override { return names_ == static_cast<const UnresolvedSubqueryColumnAliases &>(p).names_; }
    size_t parameter_hash() const override {
        size_t result = 0;
        for (const auto &name : names_) result ^= std::hash<std::string>{}(name) + 0x9e3779b9 + (result << 6) + (result >> 2);
        return result;
    }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_SUBQUERY_COLUMN_ALIAS}; }
private:
    const std::vector<std::string> names_;
};
} // namespace cspark::catalyst
