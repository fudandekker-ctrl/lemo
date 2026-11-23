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
#include "cspark/catalyst/expressions/default_string_producing_expression.hpp"
#include "cspark/catalyst/expressions/support_query_context.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
enum class UnaryMathKind { Acos, Asin, Atan, Cbrt, Ceil, Cos, Sec, Cosh, Acosh, Exp, Expm1, Floor, Log, Log2, Log10, Log1p, Rint, Signum, Sin, Csc, Sinh, Asinh, Sqrt, Tan, Cot, Tanh, Atanh, ToDegrees, ToRadians };
const char *unary_math_source_name(UnaryMathKind);
class NativeUnaryMathDefinition : public NativeScalarFunction {
public:
    virtual UnaryMathKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
};
class UnaryMathExpression : public ImplicitCastInputTypesExpression<UnaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeUnaryMathDefinition>;
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    virtual UnaryMathKind kind() const = 0;
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const UnaryMathExpression> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::numeric()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const final { return true; }
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string pretty_name() const override;
    virtual std::string func_name() const;
    std::string arg_string(size_t fields) const override { return pretty_name() + '(' + child()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    UnaryMathExpression(Ptr child, Definition definition) : Base(std::move(child)), function_(std::move(definition)) {}
    virtual std::shared_ptr<const UnaryMathExpression> rebuild(Ptr, Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0), function_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Definition function_;
};
class UnaryLogExpression : public UnaryMathExpression {
public:
    virtual double y_asymptote() const { return 0.0; }
protected:
    using UnaryMathExpression::UnaryMathExpression;
};
class Acos final : public UnaryMathExpression {
public:
    explicit Acos(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Acos; }
    std::string node_name() const override { return "Acos"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Acos>(std::move(child), std::move(definition));
    }
};
class Asin final : public UnaryMathExpression {
public:
    explicit Asin(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Asin; }
    std::string node_name() const override { return "Asin"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Asin>(std::move(child), std::move(definition));
    }
};
class Atan final : public UnaryMathExpression {
public:
    explicit Atan(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Atan; }
    std::string node_name() const override { return "Atan"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Atan>(std::move(child), std::move(definition));
    }
};
class Cbrt final : public UnaryMathExpression {
public:
    explicit Cbrt(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Cbrt; }
    std::string node_name() const override { return "Cbrt"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Cbrt>(std::move(child), std::move(definition));
    }
};
class Ceil final : public UnaryMathExpression {
public:
    explicit Ceil(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Ceil; }
    std::string node_name() const override { return "Ceil"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Ceil>(std::move(child), std::move(definition));
    }
};
class Cos final : public UnaryMathExpression {
public:
    explicit Cos(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Cos; }
    std::string node_name() const override { return "Cos"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Cos>(std::move(child), std::move(definition));
    }
};
class Sec final : public UnaryMathExpression {
public:
    explicit Sec(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Sec; }
    std::string node_name() const override { return "Sec"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Sec>(std::move(child), std::move(definition));
    }
};
class Cosh final : public UnaryMathExpression {
public:
    explicit Cosh(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Cosh; }
    std::string node_name() const override { return "Cosh"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Cosh>(std::move(child), std::move(definition));
    }
};
class Acosh final : public UnaryMathExpression {
public:
    explicit Acosh(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Acosh; }
    std::string node_name() const override { return "Acosh"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Acosh>(std::move(child), std::move(definition));
    }
};
class Exp final : public UnaryMathExpression {
public:
    explicit Exp(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Exp; }
    std::string node_name() const override { return "Exp"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Exp>(std::move(child), std::move(definition));
    }
};
class Expm1 final : public UnaryMathExpression {
public:
    explicit Expm1(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Expm1; }
    std::string node_name() const override { return "Expm1"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Expm1>(std::move(child), std::move(definition));
    }
};
class Floor final : public UnaryMathExpression {
public:
    explicit Floor(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Floor; }
    std::string node_name() const override { return "Floor"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Floor>(std::move(child), std::move(definition));
    }
};
class Log final : public UnaryLogExpression {
public:
    explicit Log(Ptr child, Definition definition = {}) : UnaryLogExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Log; }
    std::string node_name() const override { return "Log"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Log>(std::move(child), std::move(definition));
    }
};
class Log2 final : public UnaryLogExpression {
public:
    explicit Log2(Ptr child, Definition definition = {}) : UnaryLogExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Log2; }
    std::string node_name() const override { return "Log2"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Log2>(std::move(child), std::move(definition));
    }
};
class Log10 final : public UnaryLogExpression {
public:
    explicit Log10(Ptr child, Definition definition = {}) : UnaryLogExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Log10; }
    std::string node_name() const override { return "Log10"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Log10>(std::move(child), std::move(definition));
    }
};
class Log1p final : public UnaryLogExpression {
public:
    explicit Log1p(Ptr child, Definition definition = {}) : UnaryLogExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Log1p; }
    std::string node_name() const override { return "Log1p"; }
    double y_asymptote() const override { return -1.0; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Log1p>(std::move(child), std::move(definition));
    }
};
class Rint final : public UnaryMathExpression {
public:
    explicit Rint(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Rint; }
    std::string node_name() const override { return "Rint"; }
    std::string func_name() const override { return "rint"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Rint>(std::move(child), std::move(definition));
    }
};
class Signum final : public UnaryMathExpression {
public:
    explicit Signum(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Signum; }
    std::string node_name() const override { return "Signum"; }
    InputTypes input_types() const override { return {NativeInputType::numeric_or_interval()}; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Signum>(std::move(child), std::move(definition));
    }
};
class Sin final : public UnaryMathExpression {
public:
    explicit Sin(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Sin; }
    std::string node_name() const override { return "Sin"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Sin>(std::move(child), std::move(definition));
    }
};
class Csc final : public UnaryMathExpression {
public:
    explicit Csc(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Csc; }
    std::string node_name() const override { return "Csc"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Csc>(std::move(child), std::move(definition));
    }
};
class Sinh final : public UnaryMathExpression {
public:
    explicit Sinh(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Sinh; }
    std::string node_name() const override { return "Sinh"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Sinh>(std::move(child), std::move(definition));
    }
};
class Asinh final : public UnaryMathExpression {
public:
    explicit Asinh(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Asinh; }
    std::string node_name() const override { return "Asinh"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Asinh>(std::move(child), std::move(definition));
    }
};
class Sqrt final : public UnaryMathExpression {
public:
    explicit Sqrt(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Sqrt; }
    std::string node_name() const override { return "Sqrt"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Sqrt>(std::move(child), std::move(definition));
    }
};
class Tan final : public UnaryMathExpression {
public:
    explicit Tan(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Tan; }
    std::string node_name() const override { return "Tan"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Tan>(std::move(child), std::move(definition));
    }
};
class Cot final : public UnaryMathExpression {
public:
    explicit Cot(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Cot; }
    std::string node_name() const override { return "Cot"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Cot>(std::move(child), std::move(definition));
    }
};
class Tanh final : public UnaryMathExpression {
public:
    explicit Tanh(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Tanh; }
    std::string node_name() const override { return "Tanh"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Tanh>(std::move(child), std::move(definition));
    }
};
class Atanh final : public UnaryMathExpression {
public:
    explicit Atanh(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::Atanh; }
    std::string node_name() const override { return "Atanh"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<Atanh>(std::move(child), std::move(definition));
    }
};
class ToDegrees final : public UnaryMathExpression {
public:
    explicit ToDegrees(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::ToDegrees; }
    std::string node_name() const override { return "ToDegrees"; }
    std::string func_name() const override { return "toDegrees"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<ToDegrees>(std::move(child), std::move(definition));
    }
};
class ToRadians final : public UnaryMathExpression {
public:
    explicit ToRadians(Ptr child, Definition definition = {}) : UnaryMathExpression(std::move(child), std::move(definition)) {}
    UnaryMathKind kind() const override { return UnaryMathKind::ToRadians; }
    std::string node_name() const override { return "ToRadians"; }
    std::string func_name() const override { return "toRadians"; }
protected:
    std::shared_ptr<const UnaryMathExpression> rebuild(Ptr child, Definition definition) const override {
        return std::make_shared<ToRadians>(std::move(child), std::move(definition));
    }
};
enum class BinHexKind { Bin, Hex };
class NativeBinHexDefinition : public NativeScalarFunction {
public:
    virtual BinHexKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
};
class Bin final : public ImplicitCastInputTypesExpression<UnaryExpression>, public DefaultStringProducingExpression {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeBinHexDefinition>;
    explicit Bin(Ptr child, Definition function = {}) : Base(std::move(child)), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const Bin> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Bin"; }
    std::string pretty_name() const override { return "bin"; }
    std::string arg_string(size_t fields) const override { return pretty_name() + '(' + child()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Bin>(children.at(0),function_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Definition function_;
};
class Hex final : public ImplicitCastInputTypesExpression<UnaryExpression>, public DefaultStringProducingExpression {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeBinHexDefinition>;
    explicit Hex(Ptr child, Definition function = {}) : Base(std::move(child)), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const Hex> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Hex"; }
    std::string pretty_name() const override { return "hex"; }
    std::string arg_string(size_t fields) const override { return pretty_name() + '(' + child()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Hex>(children.at(0),function_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Definition function_;
};
// Factorial is a separate Spark UnaryExpression, not a UnaryMathExpression.
class Factorial final : public ImplicitCastInputTypesExpression<UnaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeScalarFunction>;
    explicit Factorial(Ptr child, Definition function = {}) : Base(std::move(child)), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const Factorial> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::integral()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const final { return true; }
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Factorial"; }
    std::string pretty_name() const override { return "factorial"; }
    std::string arg_string(size_t fields) const override { return "factorial(" + child()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Factorial>(children.at(0),function_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Definition function_;
};
enum class LeafMathKind { EulerNumber, Pi };
enum class BinaryMathKind { Atan2, Pow, Hypot, Logarithm };
class NativeLeafMathDefinition : public NativeScalarFunction {
public:
    virtual LeafMathKind kind() const = 0;
};
class LeafMathExpression : public LeafExpression {
public:
    using Definition = std::shared_ptr<const NativeLeafMathDefinition>;
    virtual LeafMathKind kind() const = 0;
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const LeafMathExpression> with_native_definition(Definition) const;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const final { return false; }
    bool deterministic() const override;
    bool foldable() const override { return deterministic(); }
    bool throwable() const override;
    std::string pretty_name() const override { return kind() == LeafMathKind::EulerNumber ? "E" : "PI"; }
    std::string arg_string(size_t) const override { return pretty_name() + "()"; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {{"nativeBound", binding_matches_input() ? "true" : "false"}}; }
protected:
    explicit LeafMathExpression(Definition definition) : function_(std::move(definition)) {}
    virtual std::shared_ptr<const LeafMathExpression> rebuild(Definition) const = 0;
    Ptr copy_with_children(Children children) const final;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Definition function_;
};
class EulerNumber final : public LeafMathExpression {
public:
    explicit EulerNumber(Definition definition = {}) : LeafMathExpression(std::move(definition)) {}
    LeafMathKind kind() const override { return LeafMathKind::EulerNumber; }
    std::string node_name() const override { return "EulerNumber"; }
protected:
    std::shared_ptr<const LeafMathExpression> rebuild(Definition definition) const override {
        return std::make_shared<EulerNumber>(std::move(definition));
    }
};
class Pi final : public LeafMathExpression {
public:
    explicit Pi(Definition definition = {}) : LeafMathExpression(std::move(definition)) {}
    LeafMathKind kind() const override { return LeafMathKind::Pi; }
    std::string node_name() const override { return "Pi"; }
protected:
    std::shared_ptr<const LeafMathExpression> rebuild(Definition definition) const override {
        return std::make_shared<Pi>(std::move(definition));
    }
};
class NativeBinaryMathDefinition : public NativeScalarFunction {
public:
    virtual BinaryMathKind kind() const = 0;
    virtual bool natural_log() const = 0;
    virtual bool null_intolerant() const = 0;
};
const char *binary_math_source_name(BinaryMathKind);
class BinaryMathExpression : public ImplicitCastInputTypesExpression<BinaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<BinaryExpression>;
    using Definition = std::shared_ptr<const NativeBinaryMathDefinition>;
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    virtual BinaryMathKind kind() const = 0;
    const Definition &function() const { return function_; }
    bool natural_log() const;
    bool binding_matches_input() const;
    std::shared_ptr<const BinaryMathExpression> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::numeric(), NativeInputType::numeric()}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string pretty_name() const override { return get_tag_value(FUNC_ALIAS).value_or(binary_math_source_name(kind())); }
    std::string arg_string(size_t fields) const override { return pretty_name() + '(' + left()->simple_string(fields) + ", " + right()->simple_string(fields) + ')'; }
    std::string code_arguments() const override { return left()->as_code() + ", " + right()->as_code(); }
    JsonFields json_fields() const override { return {{"left",left()->to_json()},{"right",right()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    BinaryMathExpression(Ptr left, Ptr right, Definition definition) : Base(std::move(left), std::move(right)), function_(std::move(definition)) {}
    virtual std::shared_ptr<const BinaryMathExpression> rebuild(Ptr, Ptr, Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0), children.at(1), function_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Definition function_;
};
class Atan2 final : public BinaryMathExpression {
public:
    Atan2(Ptr left, Ptr right, Definition definition = {}) : BinaryMathExpression(std::move(left), std::move(right), std::move(definition)) {}
    BinaryMathKind kind() const override { return BinaryMathKind::Atan2; }
    std::string node_name() const override { return "Atan2"; }
protected:
    std::shared_ptr<const BinaryMathExpression> rebuild(Ptr left, Ptr right, Definition definition) const override {
        return std::make_shared<Atan2>(std::move(left), std::move(right), std::move(definition));
    }
};
class Pow final : public BinaryMathExpression {
public:
    Pow(Ptr left, Ptr right, Definition definition = {}) : BinaryMathExpression(std::move(left), std::move(right), std::move(definition)) {}
    BinaryMathKind kind() const override { return BinaryMathKind::Pow; }
    std::string node_name() const override { return "Pow"; }
protected:
    std::shared_ptr<const BinaryMathExpression> rebuild(Ptr left, Ptr right, Definition definition) const override {
        return std::make_shared<Pow>(std::move(left), std::move(right), std::move(definition));
    }
};
class Hypot final : public BinaryMathExpression {
public:
    Hypot(Ptr left, Ptr right, Definition definition = {}) : BinaryMathExpression(std::move(left), std::move(right), std::move(definition)) {}
    BinaryMathKind kind() const override { return BinaryMathKind::Hypot; }
    std::string node_name() const override { return "Hypot"; }
protected:
    std::shared_ptr<const BinaryMathExpression> rebuild(Ptr left, Ptr right, Definition definition) const override {
        return std::make_shared<Hypot>(std::move(left), std::move(right), std::move(definition));
    }
};
class Logarithm final : public BinaryMathExpression {
public:
    Logarithm(Ptr left, Ptr right, Definition definition = {}) : BinaryMathExpression(std::move(left), std::move(right), std::move(definition)) {}
    explicit Logarithm(Ptr child) : Logarithm(std::make_shared<EulerNumber>(), std::move(child)) {}
    bool nullable() const override { return true; }
    BinaryMathKind kind() const override { return BinaryMathKind::Logarithm; }
    std::string node_name() const override { return "Logarithm"; }
protected:
    std::shared_ptr<const BinaryMathExpression> rebuild(Ptr left, Ptr right, Definition definition) const override {
        return std::make_shared<Logarithm>(std::move(left), std::move(right), std::move(definition));
    }
};
enum class RoundKind { Round, BRound };
class NativeRoundDefinition : public NativeScalarFunction {
public:
    virtual RoundKind kind() const = 0;
    virtual bool ansi_enabled() const = 0;
    virtual bool accepts_scale(const Expression &) const = 0;
};
class RoundBase : public SupportQueryContextExpression<ImplicitCastInputTypesExpression<BinaryExpression>> {
public:
    using Base=SupportQueryContextExpression<ImplicitCastInputTypesExpression<BinaryExpression>>;
    using Definition=std::shared_ptr<const NativeRoundDefinition>;
    virtual RoundKind kind() const = 0;
    bool ansi_enabled() const { return ansi_enabled_; }
    const Ptr &child() const { return left(); }
    const Ptr &scale() const { return right(); }
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const RoundBase> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::numeric(),NativeInputType::exact(duckdb::LogicalType::INTEGER)}; }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const final { return true; }
    bool foldable() const override { return child()->foldable(); }
    bool deterministic() const override;
    bool throwable() const override;
    std::shared_ptr<const QueryContext> init_query_context() const override { return ansi_enabled_?origin().context():nullptr; }
    std::string mode_string() const { return kind()==RoundKind::Round?"ROUND_HALF_UP":"ROUND_HALF_EVEN"; }
    std::string pretty_name() const override { return kind()==RoundKind::Round?"round":"bround"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields)+", "+scale()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code()+", "+scale()->as_code()+", "+(ansi_enabled_?"true":"false"); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"scale",scale()->to_json()},{"ansiEnabled",ansi_enabled_?"true":"false"},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    RoundBase(Ptr child,Ptr scale,bool ansi,Definition function) : Base(std::move(child),std::move(scale)),ansi_enabled_(ansi),function_(std::move(function)) {}
    virtual std::shared_ptr<const RoundBase> rebuild(Ptr,Ptr,Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0),children.at(1),function_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const bool ansi_enabled_;
    const Definition function_;
};
class Round final : public RoundBase {
public:
    Round(Ptr child,Ptr scale,bool ansi=true,Definition function={}) : RoundBase(std::move(child),std::move(scale),ansi,std::move(function)) { initialize_query_context(); }
    explicit Round(Ptr child,bool ansi=true) : Round(std::move(child),std::make_shared<Literal>(duckdb::Value::INTEGER(0)),ansi) {}
    RoundKind kind() const override { return RoundKind::Round; }
    std::string node_name() const override { return "Round"; }
protected:
    std::shared_ptr<const RoundBase> rebuild(Ptr child,Ptr scale,Definition definition) const override { return std::make_shared<Round>(std::move(child),std::move(scale),ansi_enabled(),std::move(definition)); }
};
class BRound final : public RoundBase {
public:
    BRound(Ptr child,Ptr scale,bool ansi=true,Definition function={}) : RoundBase(std::move(child),std::move(scale),ansi,std::move(function)) { initialize_query_context(); }
    explicit BRound(Ptr child,bool ansi=true) : BRound(std::move(child),std::make_shared<Literal>(duckdb::Value::INTEGER(0)),ansi) {}
    RoundKind kind() const override { return RoundKind::BRound; }
    std::string node_name() const override { return "BRound"; }
protected:
    std::shared_ptr<const RoundBase> rebuild(Ptr child,Ptr scale,Definition definition) const override { return std::make_shared<BRound>(std::move(child),std::move(scale),ansi_enabled(),std::move(definition)); }
};
} // namespace cspark::catalyst
