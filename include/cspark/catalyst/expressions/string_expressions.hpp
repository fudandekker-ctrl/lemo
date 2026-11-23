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
#include "cspark/catalyst/expressions/predicates.hpp"
#include "cspark/catalyst/expressions/default_string_producing_expression.hpp"

namespace cspark::catalyst {
// Planning part of String2StringExpression. convert/eval/codegen are supplied
// by the native backend, never by a C++ SQL value implementation.
template<class ExpressionBase> class String2StringExpression : public ImplicitCastInputTypesExpression<ExpressionBase> {
public:
    duckdb::LogicalType data_type() const override { return this->child()->data_type(); }
    ExpectsInputTypes::InputTypes input_types() const override { return {NativeInputType::string()}; }
protected:
    template<class... Args> explicit String2StringExpression(Args &&...args)
        : ImplicitCastInputTypesExpression<ExpressionBase>(std::forward<Args>(args)...) {}
};
class Empty2Null final : public String2StringExpression<UnaryExpression> {
public:
    explicit Empty2Null(Ptr child) : String2StringExpression(std::move(child)) {}
    bool nullable() const override { return true; }
    std::string node_name() const override { return "Empty2Null"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("Empty2Null arity");
        return std::make_shared<Empty2Null>(children[0]);
    }
};
enum class CaseConversionKind { Upper, Lower };
class NativeCaseConversionDefinition : public NativeScalarFunction {
public:
    virtual CaseConversionKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
    virtual bool preserves_non_null() const = 0;
};
// Shared C++ binding support; Upper/Lower remain the concrete source nodes.
class CaseConversionExpression : public String2StringExpression<UnaryExpression> {
public:
    using Definition = std::shared_ptr<const NativeCaseConversionDefinition>;
    const Definition &function() const { return function_; }
    virtual CaseConversionKind kind() const = 0;
    bool binding_matches_input() const;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    CaseConversionExpression(Ptr child,Definition function) : String2StringExpression(std::move(child)),function_(std::move(function)) {}
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function_?function_->hash_code():0; }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::UPPER_OR_LOWER}; }
private:
    const Definition function_;
};
class Upper final : public CaseConversionExpression {
public:
    explicit Upper(Ptr child,Definition function={}) : CaseConversionExpression(std::move(child),std::move(function)) {}
    CaseConversionKind kind() const override { return CaseConversionKind::Upper; }
    std::string node_name() const override { return "Upper"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=1)throw std::invalid_argument("Upper arity");
        return std::make_shared<Upper>(children[0],function());
    }
};
class Lower final : public CaseConversionExpression {
public:
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    explicit Lower(Ptr child,Definition function={}) : CaseConversionExpression(std::move(child),std::move(function)) {}
    CaseConversionKind kind() const override { return CaseConversionKind::Lower; }
    std::string node_name() const override { return "Lower"; }
    std::string pretty_name() const override { return get_tag_value(FUNC_ALIAS).value_or("lower"); }
protected:
    Ptr copy_with_children(Children children) const override {
        if(children.size()!=1)throw std::invalid_argument("Lower arity");
        return std::make_shared<Lower>(children[0],function());
    }
};
enum class StringPredicateKind { Contains, StartsWith, EndsWith };
class NativeStringPredicateDefinition : public NativeScalarFunction {
public:
    virtual StringPredicateKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
};
class StringPredicate : public ImplicitCastInputTypesExpression<Predicate<BinaryExpression>> {
public:
    using Base=ImplicitCastInputTypesExpression<Predicate<BinaryExpression>>;
    using Definition=std::shared_ptr<const NativeStringPredicateDefinition>;
    virtual StringPredicateKind kind() const = 0;
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    std::shared_ptr<const StringPredicate> with_native_definition(Definition) const;
    InputTypes input_types() const override { return {NativeInputType::string(),NativeInputType::string()}; }
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string arg_string(size_t fields) const override { return left()->simple_string(fields)+", "+right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code()+", "+right()->as_code(); }
    JsonFields json_fields() const override { return {{"left",left()->to_json()},{"right",right()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    StringPredicate(Ptr left,Ptr right,Definition function) : Base(std::move(left),std::move(right)),function_(std::move(function)) {}
    virtual std::shared_ptr<const StringPredicate> rebuild(Ptr,Ptr,Definition) const = 0;
    Ptr copy_with_children(Children children) const final { return rebuild(children.at(0),children.at(1),function_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Definition function_;
};
class Contains final : public StringPredicate {
public:
    Contains(Ptr left,Ptr right,Definition function={}) : StringPredicate(std::move(left),std::move(right),std::move(function)) {}
    StringPredicateKind kind() const override { return StringPredicateKind::Contains; }
    std::string node_name() const override { return "Contains"; }
protected:
    std::shared_ptr<const StringPredicate> rebuild(Ptr left,Ptr right,Definition function) const override { return std::make_shared<Contains>(std::move(left),std::move(right),std::move(function)); }
};
class StartsWith final : public StringPredicate {
public:
    StartsWith(Ptr left,Ptr right,Definition function={}) : StringPredicate(std::move(left),std::move(right),std::move(function)) {}
    StringPredicateKind kind() const override { return StringPredicateKind::StartsWith; }
    std::string node_name() const override { return "StartsWith"; }
    InputTypes input_types() const override { return {NativeInputType::string(),NativeInputType::string(),NativeInputType::string()}; }
protected:
    std::shared_ptr<const StringPredicate> rebuild(Ptr left,Ptr right,Definition function) const override { return std::make_shared<StartsWith>(std::move(left),std::move(right),std::move(function)); }
};
class EndsWith final : public StringPredicate {
public:
    EndsWith(Ptr left,Ptr right,Definition function={}) : StringPredicate(std::move(left),std::move(right),std::move(function)) {}
    StringPredicateKind kind() const override { return StringPredicateKind::EndsWith; }
    std::string node_name() const override { return "EndsWith"; }
    InputTypes input_types() const override { return {NativeInputType::string(),NativeInputType::string(),NativeInputType::string()}; }
protected:
    std::shared_ptr<const StringPredicate> rebuild(Ptr left,Ptr right,Definition function) const override { return std::make_shared<EndsWith>(std::move(left),std::move(right),std::move(function)); }
};
// Shared native binding facts, not a Spark expression family.
enum class StringUnaryKind { Length, BitLength, OctetLength, Ascii, Chr };
class NativeStringUnaryDefinition : public NativeScalarFunction {
public:
    virtual StringUnaryKind kind() const = 0;
    virtual bool null_intolerant() const = 0;
};
class Length final : public ImplicitCastInputTypesExpression<UnaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeStringUnaryDefinition>;
    explicit Length(Ptr child, Definition function = {}) : Base(std::move(child)), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    StringUnaryKind kind() const { return StringUnaryKind::Length; }
    bool binding_matches_input() const;
    std::shared_ptr<const Length> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Length"; }
    std::string pretty_name() const override { return "length"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size()!=1) throw std::invalid_argument("Length arity");
        return std::make_shared<Length>(children[0],function_);
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function_?function_->hash_code():0; }
private:
    const Definition function_;
};
class BitLength final : public ImplicitCastInputTypesExpression<UnaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeStringUnaryDefinition>;
    explicit BitLength(Ptr child, Definition function = {}) : Base(std::move(child)), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    StringUnaryKind kind() const { return StringUnaryKind::BitLength; }
    bool binding_matches_input() const;
    std::shared_ptr<const BitLength> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "BitLength"; }
    std::string pretty_name() const override { return "bit_length"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size()!=1) throw std::invalid_argument("BitLength arity");
        return std::make_shared<BitLength>(children[0],function_);
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function_?function_->hash_code():0; }
private:
    const Definition function_;
};
class OctetLength final : public ImplicitCastInputTypesExpression<UnaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeStringUnaryDefinition>;
    explicit OctetLength(Ptr child, Definition function = {}) : Base(std::move(child)), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    StringUnaryKind kind() const { return StringUnaryKind::OctetLength; }
    bool binding_matches_input() const;
    std::shared_ptr<const OctetLength> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "OctetLength"; }
    std::string pretty_name() const override { return "octet_length"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size()!=1) throw std::invalid_argument("OctetLength arity");
        return std::make_shared<OctetLength>(children[0],function_);
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function_?function_->hash_code():0; }
private:
    const Definition function_;
};
class Ascii final : public ImplicitCastInputTypesExpression<UnaryExpression> {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeStringUnaryDefinition>;
    explicit Ascii(Ptr child, Definition function = {}) : Base(std::move(child)), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    StringUnaryKind kind() const { return StringUnaryKind::Ascii; }
    bool binding_matches_input() const;
    std::shared_ptr<const Ascii> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Ascii"; }
    std::string pretty_name() const override { return "ascii"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size()!=1) throw std::invalid_argument("Ascii arity");
        return std::make_shared<Ascii>(children[0],function_);
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function_?function_->hash_code():0; }
private:
    const Definition function_;
};
class Chr final : public ImplicitCastInputTypesExpression<UnaryExpression>, public DefaultStringProducingExpression {
public:
    using Base = ImplicitCastInputTypesExpression<UnaryExpression>;
    using Definition = std::shared_ptr<const NativeStringUnaryDefinition>;
    explicit Chr(Ptr child, Definition function = {}) : Base(std::move(child)), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    StringUnaryKind kind() const { return StringUnaryKind::Chr; }
    bool binding_matches_input() const;
    std::shared_ptr<const Chr> with_native_definition(Definition) const;
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Chr"; }
    std::string pretty_name() const override { return "chr"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size()!=1) throw std::invalid_argument("Chr arity");
        return std::make_shared<Chr>(children[0],function_);
    }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function_?function_->hash_code():0; }
private:
    const Definition function_;
};
} // namespace cspark::catalyst
