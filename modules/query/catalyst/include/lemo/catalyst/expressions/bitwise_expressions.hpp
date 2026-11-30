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
// C++ adaptation of Apache Spark 4.0.1 bitwiseExpressions.scala, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/expressions/arithmetic.hpp"

namespace lemo::catalyst {
template<BinaryArithmeticKind Kind>
class BitwiseBinaryExpression final : public BinaryArithmetic, public CommutativeExpression {
    static_assert(Kind == BinaryArithmeticKind::BitwiseAnd || Kind == BinaryArithmeticKind::BitwiseOr ||
        Kind == BinaryArithmeticKind::BitwiseXor, "closed binary bitwise kind");
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<BitwiseBinaryExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, Definition definition = {}, CommutativeOptions options = {}) {
        return {prepare_base(access, std::move(left), std::move(right), EvalMode::Legacy, std::move(definition), options, false)};
    }
public:
    BitwiseBinaryExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryArithmetic(access, std::move(args.base)) {}
    BinaryArithmeticKind kind() const override { return Kind; }
    NativeInputType input_type() const override {
        return NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::TINYINT),
            NativeInputType::exact(duckdb::LogicalType::SMALLINT), NativeInputType::exact(duckdb::LogicalType::INTEGER),
            NativeInputType::exact(duckdb::LogicalType::BIGINT)});
    }
    std::string symbol() const override {
        return Kind == BinaryArithmeticKind::BitwiseAnd ? "&" : Kind == BinaryArithmeticKind::BitwiseOr ? "|" : "^";
    }
    std::string node_name() const override {
        return Kind == BinaryArithmeticKind::BitwiseAnd ? "BitwiseAnd" : Kind == BinaryArithmeticKind::BitwiseOr ? "BitwiseOr" : "BitwiseXor";
    }
protected:
    PlanningBorrow<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<BitwiseBinaryExpression>::make(access, std::move(left), std::move(right), std::move(definition), commutative_options());
    }
    Ptr compute_canonicalized() const override {
        if (!can_commute()) return Expression::compute_canonicalized();
        auto result = build_canonicalized_plan(*this, [&](const Expression &expression) -> std::optional<Children> {
            const auto *node = dynamic_cast<const BitwiseBinaryExpression *>(&expression);
            if (!node || !node->can_commute() || (node != this && !function()->can_reassociate())) return {};
            return Children(node->children().begin(), node->children().end());
        }, [&](Ptr left, Ptr right) { return rebuild(std::move(left), std::move(right), function()); }, commutative_options());
        return result->resolved() && result->data_type().EqualsIncludingCollation(data_type()) ?
            result : Expression::compute_canonicalized();
    }
};
using BitwiseAnd = BitwiseBinaryExpression<BinaryArithmeticKind::BitwiseAnd>;
using BitwiseOr = BitwiseBinaryExpression<BinaryArithmeticKind::BitwiseOr>;
using BitwiseXor = BitwiseBinaryExpression<BinaryArithmeticKind::BitwiseXor>;
class BitwiseGet final : public ImplicitCastInputTypesExpression<BinaryExpression> {
    using Shape = ImplicitCastInputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct NodeFactory<BitwiseGet>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr target, Ptr position) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(target), std::move(position)});
        return {std::move(origin), std::move(children)};
    }
public:
    BitwiseGet(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::TINYINT),
            NativeInputType::exact(duckdb::LogicalType::SMALLINT), NativeInputType::exact(duckdb::LogicalType::INTEGER),
            NativeInputType::exact(duckdb::LogicalType::BIGINT)}), NativeInputType::exact(duckdb::LogicalType::INTEGER)};
    }
    int32_t bit_size() const {
        switch (left()->data_type().id()) {
        case duckdb::LogicalTypeId::TINYINT: return 8;
        case duckdb::LogicalTypeId::SMALLINT: return 16;
        case duckdb::LogicalTypeId::INTEGER: return 32;
        case duckdb::LogicalTypeId::BIGINT: return 64;
        default: throw std::invalid_argument("BitwiseGet requires a prepared signed integer target");
        }
    }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::TINYINT; }
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "BitwiseGet"; }
    std::string pretty_name() const override {
        return get_tag_value(TreeNodeTag<std::string>{"functionAliasName"}).value_or("bit_get");
    }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left", left()->to_json()}, {"right", right()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 2) throw std::invalid_argument("BitwiseGet child arity");
        auto access = execution::CurrentAccess::get();
        return NodeFactory<BitwiseGet>::make(access, children[0], children[1]);
    }
};
class BitwiseNot final : public InputTypesExpression<UnaryExpression> {
    using Shape = InputTypesExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct NodeFactory<BitwiseNot>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children)};
    }
public:
    BitwiseNot(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::TINYINT),
            NativeInputType::exact(duckdb::LogicalType::SMALLINT), NativeInputType::exact(duckdb::LogicalType::INTEGER),
            NativeInputType::exact(duckdb::LogicalType::BIGINT)})};
    }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "BitwiseNot"; }
    std::string sql() const override { return "~" + child()->sql(); }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("BitwiseNot child arity");
        auto access = execution::CurrentAccess::get();
        return NodeFactory<BitwiseNot>::make(access, children[0]);
    }
};
class BitwiseCount final : public InputTypesExpression<UnaryExpression> {
    using Shape = InputTypesExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct NodeFactory<BitwiseCount>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children)};
    }
public:
    BitwiseCount(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)) {}
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::TINYINT),
            NativeInputType::exact(duckdb::LogicalType::SMALLINT), NativeInputType::exact(duckdb::LogicalType::INTEGER),
            NativeInputType::exact(duckdb::LogicalType::BIGINT), NativeInputType::exact(duckdb::LogicalType::BOOLEAN)})};
    }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::string node_name() const override { return "BitwiseCount"; }
    std::string pretty_name() const override { return "bit_count"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("BitwiseCount child arity");
        auto access = execution::CurrentAccess::get();
        return NodeFactory<BitwiseCount>::make(access, children[0]);
    }
};
} // namespace lemo::catalyst
