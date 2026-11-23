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
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/expressions/support_query_context.hpp"

namespace cspark::catalyst {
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
    template<class... Args> explicit ExtractValueExpression(Args &&...args) : ExpressionBase(std::forward<Args>(args)...) {}
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::EXTRACT_VALUE}; }
};
class GetStructField final : public ExtractValueExpression<UnaryExpression> {
public:
    GetStructField(Ptr child, int32_t ordinal, std::optional<std::string> name = {})
        : ExtractValueExpression(std::move(child)), ordinal_(ordinal), name_(std::move(name)) {}
    int32_t ordinal() const { return ordinal_; }
    const std::optional<std::string> &name() const { return name_; }
    duckdb::LogicalType child_schema() const;
    TypeAnnotationsPtr type_annotations() const override;
    Metadata metadata() const;
    duckdb::LogicalType data_type() const override;
    // Native STRUCT/TUPLE types carry no per-field NOT NULL proof. A non-null
    // parent alone never proves a non-null extracted field.
    bool nullable() const override { return child()->nullable() || field_nullable(); }
    std::string extract_field_name() const;
    std::string node_name() const override { return "GetStructField"; }
    std::string arg_string(size_t fields) const override;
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
    const int32_t ordinal_;
    const std::optional<std::string> name_;
    mutable std::once_flag schema_once_;
    mutable std::unique_ptr<duckdb::LogicalType> schema_;
};
class GetArrayStructFields final : public ExtractValueExpression<UnaryExpression> {
public:
    GetArrayStructFields(Ptr child, StructField field, int32_t ordinal, int32_t num_fields, bool contains_null)
        : ExtractValueExpression(std::move(child)), field_(std::move(field)), ordinal_(ordinal),
          num_fields_(num_fields), contains_null_(contains_null) {}
    const StructField &field() const { return field_; }
    int32_t ordinal() const { return ordinal_; }
    int32_t num_fields() const { return num_fields_; }
    bool contains_null() const { return contains_null_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::LIST(field_.data_type); }
    TypeAnnotationsPtr type_annotations() const override { return TypeAnnotations::collection(data_type(), contains_null_, field_.type_annotations); }
    std::string node_name() const override { return "GetArrayStructFields"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children children) const override;
private:
    const StructField field_;
    const int32_t ordinal_, num_fields_;
    const bool contains_null_;
};
// The caller supplies its immutable ANSI policy; the fixed Spark default is true.
class GetArrayItem final : public SupportQueryContextExpression<ExtractValueExpression<InputTypesExpression<BinaryExpression>>> {
public:
    GetArrayItem(Ptr child, Ptr ordinal, bool fail_on_error = true)
        : SupportQueryContextExpression(std::move(child), std::move(ordinal)), fail_on_error_(fail_on_error) {
        initialize_query_context();
    }
    const Ptr &child() const { return left(); }
    const Ptr &ordinal() const { return right(); }
    bool fail_on_error() const { return fail_on_error_; }
    InputTypes input_types() const override { return {NativeInputType::any(), NativeInputType::integral()}; }
    // Native collection types have no element NOT NULL annotation. Constructor
    // proofs require their corresponding descriptors and native constant binding.
    bool nullable() const override { return true; }
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    std::shared_ptr<const QueryContext> init_query_context() const override {
        return fail_on_error_ ? origin().context() : nullptr;
    }
    std::string node_name() const override { return "GetArrayItem"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override { return child()->sql() + '[' + ordinal()->sql() + ']'; }
protected:
    bool same_parameters(const Expression &other) const override;
    size_t parameter_hash() const override { return static_cast<size_t>(fail_on_error_); }
    Ptr copy_with_children(Children) const override;
private:
    const bool fail_on_error_;
};
class GetMapValue final : public ExtractValueExpression<ImplicitCastInputTypesExpression<BinaryExpression>> {
public:
    GetMapValue(Ptr child, Ptr key) : ExtractValueExpression(std::move(child), std::move(key)) {}
    const Ptr &child() const { return left(); }
    const Ptr &key() const { return right(); }
    duckdb::LogicalType key_type() const;
    InputTypes input_types() const override { return {NativeInputType::any(), NativeInputType::exact(key_type())}; }
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    std::string node_name() const override { return "GetMapValue"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override { return child()->sql() + '[' + key()->sql() + ']'; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override;
};
} // namespace cspark::catalyst
