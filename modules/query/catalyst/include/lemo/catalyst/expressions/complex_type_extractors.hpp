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
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/expressions/expects_input_types.hpp"
#include "lemo/catalyst/expressions/support_query_context.hpp"

namespace lemo::catalyst {
// Runtime identity of the Scala ExtractValue trait. The mixin supplies its
// Expression properties while retaining the concrete unary/binary shape.
class ExtractValue {
public:
    virtual ~ExtractValue() = default;
    using Resolver = std::function<bool(const std::string &, const std::string &)>;
    static Expression::Ptr apply(const Expression::Ptr &child, const Expression::Ptr &extraction, const Resolver &, bool array_fail_on_error = true, TypeAnnotationsPtr array_element_annotations = {});
};
template<class ExpressionBase> class ExtractValueExpression : public ExpressionBase, public ExtractValue {
public:
    bool null_intolerant() const override { return true; }
protected:
    ExtractValueExpression(PlanningOwnerAccess &access, typename ExpressionBase::PreparedOrigin &&origin,
        typename ExpressionBase::PreparedChildren &&children) noexcept
        : ExpressionBase(access, std::move(origin), std::move(children)) {}
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::EXTRACT_VALUE}; }
};
class GetStructField final : public ExtractValueExpression<UnaryExpression> {
    using Fields = PlanningFields<int32_t, std::optional<std::string>, std::optional<QualifiedNative<duckdb::LogicalType>>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<GetStructField>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, int32_t ordinal, std::optional<std::string> name = {}) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(ordinal, std::move(name), std::optional<QualifiedNative<duckdb::LogicalType>>{}))}};
    }
public:
    GetStructField(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ExtractValueExpression<UnaryExpression>(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    int32_t ordinal() const { return fields_.get<0>(); }
    const std::optional<std::string> &name() const { return fields_.get<1>(); }
    duckdb::LogicalType child_schema() const;
    TypeAnnotationsPtr type_annotations() const override;
    Metadata metadata() const;
    duckdb::LogicalType data_type() const override;
    // Native STRUCT/TUPLE types carry no per-field NOT NULL proof. A non-null
    // parent alone never proves a non-null extracted field.
    bool nullable() const override { return child()->nullable() || field_nullable(); }
    std::string extract_field_name() const;
    std::string node_name() const override { return "GetStructField"; }
    std::string arg_string(int32_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
private:
    bool field_nullable() const;
    mutable std::once_flag schema_once_;
    mutable Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { ExtractValueExpression<UnaryExpression>::Trace(v); fields_.Trace(v); }

};
class GetArrayStructFields final : public ExtractValueExpression<UnaryExpression> {
    using Fields = PlanningFields<QualifiedNative<StructField>, int32_t, int32_t, bool>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<GetArrayStructFields>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, StructField field, int32_t ordinal, int32_t num_fields, bool contains_null) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(qualify_native(std::move(field)), ordinal, num_fields, contains_null))}};
    }
public:
    GetArrayStructFields(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ExtractValueExpression<UnaryExpression>(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const StructField &field() const { return fields_.get<0>().get(); }
    TypeCheckResult check_input_data_types() const override;
    int32_t ordinal() const { return fields_.get<1>(); }
    int32_t num_fields() const { return fields_.get<2>(); }
    bool contains_null() const { return fields_.get<3>(); }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::LIST(field().data_type); }
    TypeAnnotationsPtr type_annotations() const override { return TypeAnnotations::collection(data_type(), contains_null(), field().type_annotations); }
    std::string node_name() const override { return "GetArrayStructFields"; }
    std::string arg_string(int32_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { ExtractValueExpression<UnaryExpression>::Trace(v); fields_.Trace(v); }

};
// The caller supplies its immutable ANSI policy; the fixed Spark default is true.
class GetArrayItem final : public SupportQueryContextExpression<ExtractValueExpression<InputTypesExpression<BinaryExpression>>> {
    using Fields = PlanningFields<bool>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; PreparedQueryContext context; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<GetArrayItem>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, Ptr ordinal, bool fail_on_error = true) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(child), std::move(ordinal)});
        auto context = prepare_query_context(fail_on_error);
        return {{std::move(origin), std::move(children), std::move(context), Fields(std::make_tuple(fail_on_error))}};
    }
public:
    GetArrayItem(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SupportQueryContextExpression<ExtractValueExpression<InputTypesExpression<BinaryExpression>>>(access, std::move(args.origin), std::move(args.children), std::move(args.context)), fields_(std::move(args.fields)) {}
    Ptr child() const { return left(); }
    Ptr ordinal() const { return right(); }
    bool fail_on_error() const { return fields_.get<0>(); }
    InputTypes input_types() const override { return {NativeInputType::any(), NativeInputType::integral()}; }
    // Native collection types have no element NOT NULL annotation. Constructor
    // proofs require their corresponding descriptors and native constant binding.
    bool nullable() const override { return true; }
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    std::shared_ptr<const QueryContext> init_query_context() const override {
        return fail_on_error() ? origin().context() : nullptr;
    }
    std::string node_name() const override { return "GetArrayItem"; }
    std::string arg_string(int32_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override { return child()->sql() + '[' + ordinal()->sql() + ']'; }
protected:
    bool same_parameters(const Expression &other) const override;
    size_t parameter_hash() const override { return static_cast<size_t>(fail_on_error()); }
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { SupportQueryContextExpression<ExtractValueExpression<InputTypesExpression<BinaryExpression>>>::Trace(v); fields_.Trace(v); }

};
class GetMapValue final : public ExtractValueExpression<ImplicitCastInputTypesExpression<BinaryExpression>> {
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<GetMapValue>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, Ptr key) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(child), std::move(key)});
        return {{std::move(origin), std::move(children)}};
    }
public:
    GetMapValue(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ExtractValueExpression(access, std::move(args.origin), std::move(args.children)) {}
    Ptr child() const { return left(); }
    Ptr key() const { return right(); }
    duckdb::LogicalType key_type() const;
    InputTypes input_types() const override { return {NativeInputType::any(), NativeInputType::exact(key_type())}; }
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    std::string node_name() const override { return "GetMapValue"; }
    std::string arg_string(int32_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override { return child()->sql() + '[' + key()->sql() + ']'; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override;
};
} // namespace lemo::catalyst
