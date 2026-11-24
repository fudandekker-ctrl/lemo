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
    using Shape = TernaryLike<ComplexTypeMergingExpression<ConditionalExpression>>;
    struct GCArgs { PreparedOrigin origin; Shape::PreparedChildren children; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<If>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr predicate, Ptr true_value, Ptr false_value) {
        auto origin = capture_origin();
        Children pins{std::move(predicate), std::move(true_value), std::move(false_value)};
        auto children = Shape::prepare_children(access, pins);
        return {{std::move(origin), std::move(children)}, std::move(pins)};
    }
public:
    If(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    Ptr predicate() const { return first(); }
    Ptr true_value() const { return second(); }
    Ptr false_value() const { return third(); }
    bool nullable() const override { return true_value()->nullable() || false_value()->nullable(); }
    Children always_evaluated_inputs() const override { return {predicate()}; }
    Ptr with_new_always_evaluated_inputs(Children inputs) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<If>::make(access, inputs.at(0), true_value(), false_value());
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
        auto access = execution::CurrentAccess::get();
        return NodeFactory<If>::make(access, children.at(0), children.at(1), children.at(2));
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::IF}; }
};
class CaseWhen final : public ComplexTypeMergingExpression<ConditionalExpression> {
public:
    using Branch = std::pair<Ptr, Ptr>;
    using Branches = std::vector<Branch>;
private:
    using StoredBranch = std::pair<cppgc::Member<const Expression>, cppgc::Member<const Expression>>;
    using Fields = PlanningFields<std::vector<StoredBranch>, cppgc::Member<const Expression>,
        std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs {
        PreparedOrigin origin;
        Fields fields;
        GCArgs(PreparedOrigin &&origin, Fields &&fields) noexcept
            : origin(std::move(origin)), fields(std::move(fields)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<CaseWhen>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Branches, Ptr else_value = {});
public:
    CaseWhen(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    Branches branches() const;
    Ptr else_value() const {
        auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<2>()); }
    void Trace(cppgc::Visitor *v) const override { ComplexTypeMergingExpression::Trace(v); fields_.Trace(v); }
    bool nullable() const override;
    TypeCheckResult check_input_data_types() const override;
    Children always_evaluated_inputs() const override { return {Children(children().begin(), children().end()).at(0)}; }
    Ptr with_new_always_evaluated_inputs(Children inputs) const override;
    std::vector<Children> branch_groups() const override;
    static execution::PlanningBorrow<const CaseWhen> create_from_parser(Children inputs);
    std::string node_name() const override { return "CaseWhen"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override;
protected:
    std::vector<duckdb::LogicalType> compute_input_types_for_merging() const override;
    std::vector<AnnotatedType> compute_inputs_for_type_annotations() const override {
        std::vector<AnnotatedType> result;
        for (const auto &branch : branches()) result.emplace_back(branch.second->data_type(), branch.second->type_annotations());
        if (else_value()) result.emplace_back(else_value()->data_type(), else_value()->type_annotations());
        return result;
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CASE_WHEN}; }
private:
    const Fields fields_;
};
class EqualTo;
struct CaseKeyWhen {
    using EqualityFactory = std::function<execution::PlanningBorrow<const EqualTo>(const Expression::Ptr &, const Expression::Ptr &)>;
    static execution::PlanningBorrow<const CaseWhen> apply(const Expression::Ptr &key, const Expression::Children &branches,
        const EqualityFactory &);
};
} // namespace cspark::catalyst
