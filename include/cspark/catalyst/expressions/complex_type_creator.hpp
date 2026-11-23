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
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"
namespace cspark::catalyst {
// Spark case object: a name that is not available until its value resolves.
class NamePlaceholder final : public UnevaluableExpression<LeafExpression> {
public:
    static const std::shared_ptr<const NamePlaceholder> &instance();
    bool resolved() const override { return false; }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::VARCHAR; }
    std::string node_name() const override { return "NamePlaceholder"; }
    std::string pretty_name() const override { return "NamePlaceholder"; }
    std::string simple_string(size_t = 25) const override { return pretty_name(); }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override;
private:
    NamePlaceholder() = default;
};
// Spark's marker: the constructor adds no throwing kernel of its own.
// Children still determine Expression::throwable().
class NoThrow { public: virtual ~NoThrow() = default; };
// Empty-collection configuration is captured by the caller, as with SQLConf.
class CreateArray final : public Expression, public NoThrow {
public:
    explicit CreateArray(Children children, bool use_string_type_when_empty = false);
    const Children &children() const override { return children_; }
    bool use_string_type_when_empty() const { return use_string_type_when_empty_; }
    bool foldable() const override;
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "CreateArray"; }
    std::string pretty_name() const override { return "array"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"useStringTypeWhenEmpty", use_string_type_when_empty_ ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return use_string_type_when_empty_; }
    Ptr copy_with_children(Children) const override;
private:
    const Children children_;
    const bool use_string_type_when_empty_;
};
// DuckDB map() is fallible (NULL/duplicate keys). Do not publish Spark's
// NoThrow marker as a backend safety proof for this native constructor.
class CreateMap final : public Expression {
public:
    explicit CreateMap(Children children, bool use_string_type_when_empty = false);
    const Children &children() const override { return children_; }
    Children keys() const;
    Children values() const;
    bool use_string_type_when_empty() const { return use_string_type_when_empty_; }
    bool foldable() const override;
    bool nullable() const override { return false; }
    bool stateful() const override { return true; }
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "CreateMap"; }
    std::string pretty_name() const override { return "map"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"useStringTypeWhenEmpty", use_string_type_when_empty_ ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return use_string_type_when_empty_; }
    Ptr copy_with_children(Children) const override;
private:
    const Children children_;
    const bool use_string_type_when_empty_;
    mutable std::once_flag type_once_;
    mutable std::unique_ptr<duckdb::LogicalType> type_;
};
struct NativeNamedStructBinding {
    Expression::Children name_expressions;
    std::vector<std::optional<std::string>> names;
    std::vector<duckdb::LogicalType> value_types;
    std::optional<duckdb::LogicalType> result_type;
};
class CreateNamedStruct final : public Expression, public NoThrow {
public:
    inline static const TreeNodeTag<std::string> FUNC_ALIAS{"functionAliasName"};
    explicit CreateNamedStruct(Children children, std::optional<NativeNamedStructBinding> binding = {});
    const Children &children() const override { return children_; }
    Children name_exprs() const;
    Children val_exprs() const;
    const std::vector<std::optional<std::string>> &names() const;
    bool binding_matches_input() const;
    const std::optional<NativeNamedStructBinding> &native_binding() const { return binding_; }
    std::shared_ptr<const CreateNamedStruct> with_native_binding(NativeNamedStructBinding) const;
    bool nullable() const override { return false; }
    bool foldable() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    std::vector<std::shared_ptr<const NamedExpression>> flatten() const;
    std::string node_name() const override { return "CreateNamedStruct"; }
    std::string pretty_name() const override;
    std::string sql() const override;
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CREATE_NAMED_STRUCT}; }
private:
    const Children children_;
    const std::optional<NativeNamedStructBinding> binding_;
};
// Source CreateStruct factory; binding and execution remain native responsibilities.
struct CreateStruct {
    static std::shared_ptr<const CreateNamedStruct> apply(Expression::Children);
    static std::shared_ptr<const CreateNamedStruct> create(Expression::Children);
};
} // namespace cspark::catalyst
