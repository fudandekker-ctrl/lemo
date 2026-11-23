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
class If final : public TernaryLike<ComplexTypeMergingExpression<ConditionalExpression>> {
public:
    If(Ptr predicate, Ptr true_value, Ptr false_value)
        : TernaryLike(Children{std::move(predicate), std::move(true_value), std::move(false_value)}) {}
    const Ptr &predicate() const { return first(); }
    const Ptr &true_value() const { return second(); }
    const Ptr &false_value() const { return third(); }
    bool nullable() const override { return true_value()->nullable() || false_value()->nullable(); }
    Children always_evaluated_inputs() const override { return {predicate()}; }
    Ptr with_new_always_evaluated_inputs(Children inputs) const override {
        return std::make_shared<If>(inputs.at(0), true_value(), false_value());
    }
    std::vector<Children> branch_groups() const override { return {{true_value(), false_value()}}; }
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "If"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override;
protected:
    std::vector<duckdb::LogicalType> compute_input_types_for_merging() const override {
        return {true_value()->data_type(), false_value()->data_type()};
    }
    std::vector<AnnotatedType> compute_inputs_for_type_annotations() const override {
        return {{true_value()->data_type(), true_value()->type_annotations()}, {false_value()->data_type(), false_value()->type_annotations()}};
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        return std::make_shared<If>(children.at(0), children.at(1), children.at(2));
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::IF}; }
};
class CaseWhen final : public ComplexTypeMergingExpression<ConditionalExpression> {
public:
    using Branch = std::pair<Ptr, Ptr>;
    using Branches = std::vector<Branch>;
    explicit CaseWhen(Branches branches, Ptr else_value = nullptr);
    const Branches &branches() const { return branches_; }
    const Ptr &else_value() const { return else_value_; }
    const Children &children() const override { return children_; }
    bool nullable() const override;
    TypeCheckResult check_input_data_types() const override;
    Children always_evaluated_inputs() const override { return {children_.at(0)}; }
    Ptr with_new_always_evaluated_inputs(Children inputs) const override;
    std::vector<Children> branch_groups() const override;
    static std::shared_ptr<const CaseWhen> create_from_parser(Children inputs);
    std::string node_name() const override { return "CaseWhen"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override;
protected:
    std::vector<duckdb::LogicalType> compute_input_types_for_merging() const override;
    std::vector<AnnotatedType> compute_inputs_for_type_annotations() const override {
        std::vector<AnnotatedType> result;
        for (const auto &branch : branches_) result.emplace_back(branch.second->data_type(), branch.second->type_annotations());
        if (else_value_) result.emplace_back(else_value_->data_type(), else_value_->type_annotations());
        return result;
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CASE_WHEN}; }
private:
    const Branches branches_;
    const Ptr else_value_;
    const Children children_;
};
class EqualTo;
struct CaseKeyWhen {
    using EqualityFactory = std::function<std::shared_ptr<const EqualTo>(const Expression::Ptr &, const Expression::Ptr &)>;
    static std::shared_ptr<const CaseWhen> apply(const Expression::Ptr &key, const Expression::Children &branches,
        const EqualityFactory &);
};
} // namespace cspark::catalyst
