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
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/unevaluable.hpp"
namespace lemo::catalyst {
// Spark case object: a name that is not available until its value resolves.
class NamePlaceholder final : public UnevaluableExpression<LeafExpression> {
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<NamePlaceholder>;
    static Prepared prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {{std::move(origin), std::move(children)}};
    }
public:
    NamePlaceholder(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)) {}
    static execution::PlanningBorrow<const NamePlaceholder> instance();
    bool resolved() const override { return false; }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::VARCHAR; }
    std::string node_name() const override { return "NamePlaceholder"; }
    std::string pretty_name() const override { return "NamePlaceholder"; }
    std::string simple_string(int32_t = 25) const override { return pretty_name(); }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override;

};
// Spark's marker: the constructor adds no throwing kernel of its own.
// Children still determine Expression::throwable().
class NoThrow { public: virtual ~NoThrow() = default; };
// Empty-collection configuration is captured by the caller, as with SQLConf.
class CreateArray final : public Expression, public NoThrow {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, bool>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<CreateArray>;
    static Prepared prepare(PlanningOwnerAccess &, Children, bool = false);
public:
    CreateArray(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Expression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    bool use_string_type_when_empty() const { return fields_.get<1>(); }
    bool foldable() const override;
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "CreateArray"; }
    std::string pretty_name() const override { return "array"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"useStringTypeWhenEmpty", use_string_type_when_empty() ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return fields_.get<1>(); }
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Expression::Trace(v); fields_.Trace(v); }

};
// DuckDB map() is fallible (NULL/duplicate keys). Do not publish Spark's
// NoThrow marker as a backend safety proof for this native constructor.
class CreateMap final : public Expression {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, bool, std::optional<QualifiedNative<duckdb::LogicalType>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<CreateMap>;
    static Prepared prepare(PlanningOwnerAccess &, Children, bool = false);
public:
    CreateMap(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Expression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Children keys() const;
    Children values() const;
    bool use_string_type_when_empty() const { return fields_.get<1>(); }
    bool foldable() const override;
    bool nullable() const override { return false; }
    bool stateful() const override { return true; }
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "CreateMap"; }
    std::string pretty_name() const override { return "map"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"useStringTypeWhenEmpty", use_string_type_when_empty() ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return fields_.get<1>(); }
    Ptr copy_with_children(Children) const override;
private:
    mutable Fields fields_;
    mutable std::once_flag type_once_;

public:
    void Trace(cppgc::Visitor *v) const override { Expression::Trace(v); fields_.Trace(v); }

};
struct NativeNamedStructBinding {
    Expression::Children name_expressions;
    std::vector<std::optional<std::string>> names;
    std::vector<duckdb::LogicalType> value_types;
    std::optional<duckdb::LogicalType> result_type;
    // A lowered operation can preserve its public schema independently of
    // metadata inherited from value expressions. Engaged nullptr means unknown.
    std::optional<TypeAnnotationsPtr> result_annotations;
};
class CreateNamedStruct final : public Expression, public NoThrow {
    using StoredBinding = std::tuple<std::vector<cppgc::Member<const Expression>>, std::vector<std::optional<std::string>>,
        std::vector<QualifiedNative<duckdb::LogicalType>>, std::optional<QualifiedNative<duckdb::LogicalType>>,
        std::optional<QualifiedNative<TypeAnnotationsPtr>>>;
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, std::optional<StoredBinding>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<CreateNamedStruct>;
    static Prepared prepare(PlanningOwnerAccess &, Children, std::optional<NativeNamedStructBinding> = {});
public:
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    CreateNamedStruct(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Expression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Children name_exprs() const;
    Children val_exprs() const;
    const std::vector<std::optional<std::string>> &names() const;
    bool binding_matches_input() const;
    std::optional<NativeNamedStructBinding> native_binding() const;
    execution::PlanningBorrow<const CreateNamedStruct> with_native_binding(NativeNamedStructBinding) const;
    bool nullable() const override { return false; }
    bool foldable() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    std::vector<NamedExpressionPtr> flatten() const;
    std::string node_name() const override { return "CreateNamedStruct"; }
    std::string pretty_name() const override;
    std::string sql() const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CREATE_NAMED_STRUCT}; }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Expression::Trace(v); fields_.Trace(v); }
};
// Source CreateStruct factory; binding and execution remain native responsibilities.
struct CreateStruct {
    static execution::PlanningBorrow<const CreateNamedStruct> apply(Expression::Children);
    static execution::PlanningBorrow<const CreateNamedStruct> create(Expression::Children);
};
} // namespace lemo::catalyst
