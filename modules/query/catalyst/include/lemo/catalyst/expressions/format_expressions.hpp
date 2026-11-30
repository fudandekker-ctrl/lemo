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
#include "lemo/catalyst/expressions/native_callable.hpp"
#include "lemo/catalyst/expressions/expression.hpp"
#include <map>
namespace lemo::catalyst {
using FormatOptions = std::map<std::string, std::string>;
enum class FormatExpressionKind { JsonToStructs, StructsToJson, CsvToStructs };
// A backend proof is tied to all parser parameters and the native definition.
// Empty options alone do not prove that pruning preserves native parse errors.
class NativeFormatDefinition : public NativeScalarFunction {
protected:
    explicit NativeFormatDefinition(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
public:
    virtual FormatExpressionKind kind() const = 0;
    virtual const AnnotatedType &schema() const = 0;
    virtual const FormatOptions &options() const = 0;
    virtual const std::optional<std::string> &time_zone_id() const = 0;
    virtual const std::optional<AnnotatedType> &required_schema() const = 0;
    virtual bool variant_allow_duplicate_keys() const { return false; }
    virtual bool null_intolerant() const { return false; }
    virtual bool can_prune_schema() const { return false; }
    virtual bool can_eliminate_round_trip(const NativeFormatDefinition &) const { return false; }
};
class FormatExpression : public UnaryExpression {
public:
    using Definition = PlanningBorrow<const NativeFormatDefinition>;
    virtual FormatExpressionKind kind() const = 0;
    const AnnotatedType &schema() const { return fields_.get<0>().get(); }
    const FormatOptions &options() const { return fields_.get<1>(); }
    const std::optional<std::string> &time_zone_id() const { return fields_.get<2>(); }
    const std::optional<QualifiedNative<AnnotatedType>> &required_schema() const { return fields_.get<3>(); }
    bool variant_allow_duplicate_keys() const { return fields_.get<4>(); }
    Definition function() const { auto access = CurrentAccess::get(); return access.local(fields_.get<5>()); }
    AnnotatedType result_type() const;
    duckdb::LogicalType data_type() const override { return result_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return result_type().annotations; }
    bool binding_matches_input() const;
    bool nullable() const override {
        return kind() != FormatExpressionKind::CsvToStructs || child()->nullable() ||
            !binding_matches_input() || function()->result_nullable();
    }
    bool null_intolerant() const override { return binding_matches_input() && function()->null_intolerant(); }
    bool deterministic() const override { return binding_matches_input() && function()->deterministic() && child()->deterministic(); }
    bool foldable() const override { return deterministic() && child()->foldable(); }
    bool throwable() const override { return !binding_matches_input() || function()->throwable() || child()->throwable(); }
    TypeCheckResult check_input_data_types() const override;
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *v) const override { UnaryExpression::Trace(v); fields_.Trace(v); }
protected:
    using Fields = PlanningFields<QualifiedNative<AnnotatedType>, FormatOptions, std::optional<std::string>,
        std::optional<QualifiedNative<AnnotatedType>>, bool, cppgc::Member<const NativeFormatDefinition>>;
    struct PreparedBase { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    static PreparedBase prepare_base(PlanningOwnerAccess &, AnnotatedType, FormatOptions, Ptr,
        std::optional<std::string>, std::optional<AnnotatedType>, bool, Definition);
    FormatExpression(PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : UnaryExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
class JsonToStructs final : public FormatExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<JsonToStructs>;
    static GCArgs prepare(PlanningOwnerAccess &access, AnnotatedType schema, FormatOptions options, Ptr child, std::optional<std::string> zone = {}, bool duplicates = false, Definition definition = {}) {
        return {prepare_base(access, std::move(schema), std::move(options), std::move(child), std::move(zone), {}, duplicates, definition)};
    }
public:
    JsonToStructs(PlanningOwnerAccess &access, GCArgs &&args) noexcept : FormatExpression(access, std::move(args.base)) {}
    FormatExpressionKind kind() const override { return FormatExpressionKind::JsonToStructs; }
    std::string node_name() const override { return "JsonToStructs"; }
protected:
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::JSON_TO_STRUCT}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("JsonToStructs arity");
        auto access = CurrentAccess::get();
        return NodeFactory<JsonToStructs>::make(access, schema(), options(), children.at(0), time_zone_id(), variant_allow_duplicate_keys(), function());
    }
};
class StructsToJson final : public FormatExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<StructsToJson>;
    static GCArgs prepare(PlanningOwnerAccess &access, FormatOptions options, Ptr child, std::optional<std::string> zone = {}, Definition definition = {}) {
        return {prepare_base(access, AnnotatedType(child->data_type(), child->type_annotations()), std::move(options), child, std::move(zone), {}, false, definition)};
    }
public:
    StructsToJson(PlanningOwnerAccess &access, GCArgs &&args) noexcept : FormatExpression(access, std::move(args.base)) {}
    FormatExpressionKind kind() const override { return FormatExpressionKind::StructsToJson; }
    std::string node_name() const override { return "StructsToJson"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("StructsToJson arity");
        auto access = CurrentAccess::get();
        return NodeFactory<StructsToJson>::make(access, options(), children.at(0), time_zone_id(), function());
    }
};
class CsvToStructs final : public FormatExpression {
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<CsvToStructs>;
    static GCArgs prepare(PlanningOwnerAccess &access, AnnotatedType schema, FormatOptions options, Ptr child, std::optional<std::string> zone = {}, std::optional<AnnotatedType> required = {}, Definition definition = {}) {
        return {prepare_base(access, std::move(schema), std::move(options), std::move(child), std::move(zone), std::move(required), false, definition)};
    }
public:
    CsvToStructs(PlanningOwnerAccess &access, GCArgs &&args) noexcept : FormatExpression(access, std::move(args.base)) {}
    FormatExpressionKind kind() const override { return FormatExpressionKind::CsvToStructs; }
    std::string node_name() const override { return "CsvToStructs"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("CsvToStructs arity");
        auto access = CurrentAccess::get();
        return NodeFactory<CsvToStructs>::make(access, schema(), options(), children.at(0), time_zone_id(), required_schema() ? std::optional<AnnotatedType>(required_schema()->get()) : std::nullopt, function());
    }
};
} // namespace lemo::catalyst
