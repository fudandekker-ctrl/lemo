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
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/expressions/native_callable.hpp"
#include "cspark/catalyst/expressions/runtime_replaceable.hpp"
#include "cspark/catalyst/expressions/binary_operator.hpp"
#include "cspark/catalyst/expressions/support_query_context.hpp"
#include "cspark/catalyst/expressions/commutative_expression.hpp"
namespace cspark::catalyst {
enum class UnaryArithmeticKind { Minus, Abs };
class NativeUnaryArithmeticDefinition : public NativeScalarFunction {
public:
    virtual UnaryArithmeticKind kind() const = 0;
    virtual bool fail_on_error() const = 0;
    virtual bool null_intolerant() const = 0;
};
class UnaryArithmeticExpression : public ImplicitCastInputTypesExpression<UnaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeUnaryArithmeticDefinition>;
    virtual UnaryArithmeticKind kind() const = 0;
    bool fail_on_error() const { return fail_on_error_; }
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const UnaryArithmeticExpression> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::numeric_or_interval()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    bool null_intolerant() const override;
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    UnaryArithmeticExpression(Ptr child, bool fail_on_error, Definition definition)
        : Base(std::move(child)), fail_on_error_(fail_on_error), function_(std::move(definition)) {}
    virtual std::shared_ptr<const UnaryArithmeticExpression> rebuild(Ptr, Definition) const = 0;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0), function_); }
private:
    const bool fail_on_error_;
    const Definition function_;
};
class UnaryMinus final : public UnaryArithmeticExpression {
public:
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    explicit UnaryMinus(Ptr child, bool fail_on_error = true, Definition definition = {})
        : UnaryArithmeticExpression(std::move(child), fail_on_error, std::move(definition)) {}
    UnaryArithmeticKind kind() const override { return UnaryArithmeticKind::Minus; }
    std::string node_name() const override { return "UnaryMinus"; }
    std::string sql() const override;
protected:
    std::shared_ptr<const UnaryArithmeticExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<UnaryMinus>(std::move(child), fail_on_error(), std::move(definition));
    }
};
class Abs final : public UnaryArithmeticExpression {
public:
    explicit Abs(Ptr child, bool fail_on_error = true, Definition definition = {})
        : UnaryArithmeticExpression(std::move(child), fail_on_error, std::move(definition)) {}
    UnaryArithmeticKind kind() const override { return UnaryArithmeticKind::Abs; }
    std::string node_name() const override { return "Abs"; }
    std::string pretty_name() const override { return "abs"; }
protected:
    std::shared_ptr<const UnaryArithmeticExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Abs>(std::move(child), fail_on_error(), std::move(definition));
    }
};
class UnaryPositive final : public ImplicitCastInputTypesExpression<UnaryLike<RuntimeReplaceable>> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryLike<RuntimeReplaceable>>;
    explicit UnaryPositive(Ptr child) : Base(Children{std::move(child)}) {}
    Ptr replacement() const override { return child(); }
    bool foldable() const override { return child()->foldable(); }
    InputTypes input_types() const override { return {NativeInputType::numeric_or_interval()}; }
    std::string node_name() const override { return "UnaryPositive"; }
    std::string pretty_name() const override { return "positive"; }
    std::string sql() const override { return "(+ " + child()->sql() + ')'; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<UnaryPositive>(children.at(0)); }
};
enum class BinaryArithmeticKind { Add, Subtract, Multiply, IntegralDivide, Divide };
class NativeBinaryArithmeticDefinition : public NativeScalarFunction {
public:
    virtual BinaryArithmeticKind kind() const = 0;
    virtual EvalMode eval_mode() const = 0;
    virtual bool accepts_inputs(const Expression::Children &) const = 0;
    virtual bool null_intolerant() const = 0;
    virtual bool can_commute() const = 0;
    virtual bool can_reassociate() const = 0;
};
class BinaryArithmetic : public SupportQueryContextExpression<BinaryOperator> {
public:
    using Definition = std::shared_ptr<const NativeBinaryArithmeticDefinition>;
    virtual BinaryArithmeticKind kind() const = 0;
    EvalMode eval_mode() const { return eval_mode_; }
    virtual bool fail_on_error() const { return eval_mode_ != EvalMode::Legacy; }
    const Definition &function() const { return function_; }
    const CommutativeOptions &commutative_options() const { return options_; }
    virtual bool binding_matches_input() const;
    bool can_commute() const;
    std::shared_ptr<const BinaryArithmetic> with_native_definition(Definition) const;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    bool null_intolerant() const override;
    std::shared_ptr<const QueryContext> init_query_context() const override { return fail_on_error() ? origin().context() : nullptr; }
    std::string arg_string(size_t fields) const override { return left()->simple_string(fields) + ' ' + symbol() + ' ' + right()->simple_string(fields); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    BinaryArithmetic(Ptr left, Ptr right, EvalMode mode, Definition definition, CommutativeOptions options)
        : SupportQueryContextExpression(std::move(left), std::move(right)), eval_mode_(mode), function_(std::move(definition)), options_(options) {}
    virtual std::shared_ptr<const BinaryArithmetic> rebuild(Ptr, Ptr, Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0), children.at(1), function_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::BINARY_ARITHMETIC}; }
private:
    const EvalMode eval_mode_;
    const Definition function_;
    const CommutativeOptions options_;
    mutable std::once_flag analysis_type_once_;
    mutable std::optional<duckdb::LogicalType> analysis_type_;
};
// Spark arithmetic.scala DivModLike. Runtime arithmetic and evaluation are
// supplied by the native engine, never by a C++ row evaluator.
class DivModLike : public BinaryArithmetic {
public:
    bool nullable() const override { return true; }
    virtual bool check_divide_overflow() const { return false; }
protected:
    using BinaryArithmetic::BinaryArithmetic;
};
class Divide final : public DivModLike {
public:
    Divide(Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {})
        : DivModLike(std::move(left), std::move(right), mode, std::move(definition), {}) { initialize_query_context(); }
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::Divide; }
    bool fail_on_error() const override { return eval_mode() == EvalMode::Ansi; }
    NativeInputType input_type() const override {
        return NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::DOUBLE), NativeInputType::decimal()});
    }
    bool binding_matches_input() const override {
        return BinaryArithmetic::binding_matches_input() && function()->result_type().native_type == duckdb::LogicalType::DOUBLE &&
            !function()->result_type().annotations;
    }
    std::string symbol() const override { return "/"; }
    std::string node_name() const override { return "Divide"; }
protected:
    std::shared_ptr<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        return std::make_shared<Divide>(std::move(left), std::move(right), eval_mode(), std::move(definition));
    }
};
class IntegralDivide final : public DivModLike {
public:
    IntegralDivide(Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {})
        : DivModLike(std::move(left), std::move(right), mode, std::move(definition), {}) { initialize_query_context(); }
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::IntegralDivide; }
    NativeInputType input_type() const override {
        return NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::BIGINT),
            NativeInputType::decimal(), NativeInputType::exact(duckdb::LogicalType::INTERVAL)});
    }
    // Source exposes Long even before input coercion. This is a fixed native
    // result contract, not a duplicate decimal precision/scale calculation.
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool binding_matches_input() const override {
        return BinaryArithmetic::binding_matches_input() && function()->result_type().native_type == duckdb::LogicalType::BIGINT &&
            !function()->result_type().annotations;
    }
    bool check_divide_overflow() const override {
        return left()->data_type() == duckdb::LogicalType::BIGINT && fail_on_error();
    }
    std::string symbol() const override { return "/"; }
    std::string sql_operator() const override { return "div"; }
    std::string node_name() const override { return "IntegralDivide"; }
protected:
    std::shared_ptr<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        return std::make_shared<IntegralDivide>(std::move(left), std::move(right), eval_mode(), std::move(definition));
    }
};
class Add final : public BinaryArithmetic, public CommutativeExpression {
public:
    Add(Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {}, CommutativeOptions options = {})
        : BinaryArithmetic(std::move(left), std::move(right), mode, std::move(definition), options) { initialize_query_context(); }
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::Add; }
    NativeInputType input_type() const override { return NativeInputType::numeric_or_interval(); }
    std::string symbol() const override { return "+"; }
    std::string node_name() const override { return "Add"; }
protected:
    std::shared_ptr<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        return std::make_shared<Add>(std::move(left), std::move(right), eval_mode(), std::move(definition), commutative_options());
    }
    Ptr compute_canonicalized() const override;
};
class Subtract final : public BinaryArithmetic {
public:
    Subtract(Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {}, CommutativeOptions options = {})
        : BinaryArithmetic(std::move(left), std::move(right), mode, std::move(definition), options) { initialize_query_context(); }
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::Subtract; }
    NativeInputType input_type() const override { return NativeInputType::numeric_or_interval(); }
    std::string symbol() const override { return "-"; }
    std::string node_name() const override { return "Subtract"; }
protected:
    std::shared_ptr<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        return std::make_shared<Subtract>(std::move(left), std::move(right), eval_mode(), std::move(definition), commutative_options());
    }
};
class Multiply final : public BinaryArithmetic, public CommutativeExpression {
public:
    Multiply(Ptr left, Ptr right, EvalMode mode = EvalMode::Ansi, Definition definition = {}, CommutativeOptions options = {})
        : BinaryArithmetic(std::move(left), std::move(right), mode, std::move(definition), options) { initialize_query_context(); }
    BinaryArithmeticKind kind() const override { return BinaryArithmeticKind::Multiply; }
    NativeInputType input_type() const override { return NativeInputType::numeric(); }
    std::string symbol() const override { return "*"; }
    std::string node_name() const override { return "Multiply"; }
protected:
    std::shared_ptr<const BinaryArithmetic> rebuild(Ptr left, Ptr right, Definition definition) const override {
        return std::make_shared<Multiply>(std::move(left), std::move(right), eval_mode(), std::move(definition), commutative_options());
    }
    Ptr compute_canonicalized() const override;
};
} // namespace cspark::catalyst
