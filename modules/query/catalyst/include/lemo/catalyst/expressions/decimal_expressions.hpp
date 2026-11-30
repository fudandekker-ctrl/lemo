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
#include "lemo/catalyst/expressions/expression.hpp"
#include "lemo/catalyst/expressions/native_callable.hpp"
namespace lemo::catalyst {
enum class NativeDecimalPrimitive { UnscaledValue, MakeDecimal };
class NativeDecimalDefinition : public NativeScalarFunction {
protected:
    explicit NativeDecimalDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual NativeDecimalPrimitive kind() const = 0;
    virtual int32_t precision() const = 0;
    virtual int32_t scale() const = 0;
    virtual bool null_on_overflow() const = 0;
    virtual bool null_intolerant() const = 0;
    // NULL-in/NULL-out alone does not establish the reverse implication.
    virtual bool preserves_non_null() const { return false; }
};
class UnscaledValue final : public UnaryExpression {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; std::tuple<cppgc::Member<const NativeDecimalDefinition>> fields; };
    friend struct NodeFactory<UnscaledValue>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, PlanningBorrow<const NativeDecimalDefinition> function = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), {access.member(function)}};
    }
public:
    UnscaledValue(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const NativeDecimalDefinition> function() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return child()->nullable() || !binding_matches_input() || !function()->preserves_non_null(); }
    bool null_intolerant() const override { return binding_matches_input() && function()->null_intolerant(); }
    bool binding_matches_input() const;
    TypeCheckResult check_input_data_types() const override;
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && child()->deterministic(); }
    bool foldable() const override { return deterministic() && child()->foldable(); }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || child()->throwable(); }
    std::string node_name() const override { return "UnscaledValue"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
    void Trace(cppgc::Visitor *v) const override { UnaryExpression::Trace(v); fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("UnscaledValue arity");
        auto access = CurrentAccess::get(); return NodeFactory<UnscaledValue>::make(access, children[0], function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function() ? function()->hash_code() : 0; }
private:
    PlanningFields<cppgc::Member<const NativeDecimalDefinition>> fields_;
};
class MakeDecimal final : public UnaryExpression {
    using Fields = PlanningFields<int32_t, int32_t, bool, cppgc::Member<const NativeDecimalDefinition>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<MakeDecimal>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, int32_t precision, int32_t scale,
            bool null_on_overflow, PlanningBorrow<const NativeDecimalDefinition> function = {}) {
        if (precision < 1 || precision > 38 || scale < 0 || scale > precision) throw std::invalid_argument("invalid MakeDecimal precision/scale");
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), Fields(std::make_tuple(precision, scale, null_on_overflow, access.member(function)))};
    }
public:
    MakeDecimal(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    int32_t precision() const { return fields_.get<0>(); }
    int32_t scale() const { return fields_.get<1>(); }
    bool null_on_overflow() const { return fields_.get<2>(); }
    PlanningBorrow<const NativeDecimalDefinition> function() const { auto access = CurrentAccess::get(); return access.local(fields_.get<3>()); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DECIMAL(precision(), scale()); }
    bool nullable() const override { return child()->nullable() || null_on_overflow() || !binding_matches_input() || !function()->preserves_non_null(); }
    bool null_intolerant() const override { return binding_matches_input() && function()->null_intolerant(); }
    bool binding_matches_input() const;
    TypeCheckResult check_input_data_types() const override;
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && child()->deterministic(); }
    bool foldable() const override { return deterministic() && child()->foldable(); }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || child()->throwable(); }
    std::string node_name() const override { return "MakeDecimal"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields) + ", " + std::to_string(precision()) + ", " + std::to_string(scale()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}, {"precision", std::to_string(precision())}, {"scale", std::to_string(scale())}, {"nullOnOverflow", null_on_overflow() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *v) const override { UnaryExpression::Trace(v); fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MakeDecimal arity");
        auto access = CurrentAccess::get(); return NodeFactory<MakeDecimal>::make(access, children[0], precision(), scale(), null_on_overflow(), function());
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return size_t(precision()) ^ (size_t(scale()) << 8) ^ size_t(null_on_overflow()) ^ (function() ? function()->hash_code() : 0); }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
