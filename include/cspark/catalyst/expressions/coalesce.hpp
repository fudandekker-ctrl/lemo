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
#include "cspark/catalyst/expressions/conditional_expression.hpp"

namespace cspark::catalyst {
class Coalesce final : public ComplexTypeMergingExpression<ConditionalExpression> {
public:
    explicit Coalesce(Children children) : children_(std::move(children)) {
        for (const auto &child : children_) if (!child) throw std::invalid_argument("null Coalesce child");
    }
    const Children &children() const override { return children_; }
    bool nullable() const override {
        return std::all_of(children_.begin(), children_.end(), [](const auto &child) { return child->nullable(); });
    }
    TypeCheckResult check_input_data_types() const override;
    Children always_evaluated_inputs() const override { return {children_.at(0)}; }
    Ptr with_new_always_evaluated_inputs(Children inputs) const override {
        if (children_.size() > 1) inputs.insert(inputs.end(), children_.begin() + 1, children_.end());
        return std::make_shared<Coalesce>(std::move(inputs));
    }
    std::vector<Children> branch_groups() const override { return children_.size() > 1 ? std::vector<Children>{children_} : std::vector<Children>{}; }
    std::string node_name() const override { return "Coalesce"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Coalesce>(std::move(children)); }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::COALESCE}; }
private:
    const Children children_;
};
} // namespace cspark::catalyst
