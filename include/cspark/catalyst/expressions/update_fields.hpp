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
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"

namespace cspark::catalyst {
class StructFieldsOperation : public Unevaluable {
public:
    using FieldExprs = std::vector<std::pair<StructField, Expression::Ptr>>;
    explicit StructFieldsOperation(bool case_sensitive = false) : case_sensitive_(case_sensitive) {}
    bool case_sensitive() const { return case_sensitive_; }
    std::string normalized_name(const std::string &) const;
    duckdb::LogicalType data_type() const final { throw std::logic_error("StructFieldsOperation.dataType should not be called"); }
    bool nullable() const final { throw std::logic_error("StructFieldsOperation.nullable should not be called"); }
    virtual FieldExprs apply(const FieldExprs &) const = 0;
protected:
    bool name_equal(const std::string &, const std::string &) const;
private:
    const bool case_sensitive_;
};
class WithField final : public UnaryLike<StructFieldsOperation> {
public:
    WithField(std::string name, Ptr value, bool case_sensitive = false)
        : UnaryLike(Children{std::move(value)}, case_sensitive), name_(std::move(name)) {}
    const std::string &name() const { return name_; }
    const Ptr &val_expr() const { return child(); }
    FieldExprs apply(const FieldExprs &) const override;
    std::string node_name() const override { return "WithField"; }
    std::string pretty_name() const override { return "WithField"; }
    std::string arg_string(size_t) const override { return name_; }
    std::string code_arguments() const override { return quote_json(name_) + ',' + child()->as_code() + (case_sensitive() ? ",true" : ",false"); }
    JsonFields json_fields() const override { return {{"name", quote_json(name_)}, {"caseSensitive", case_sensitive() ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const std::string name_;
};
class DropField final : public LeafLike<StructFieldsOperation> {
public:
    explicit DropField(std::string name, bool case_sensitive = false)
        : LeafLike(Children{}, case_sensitive), name_(std::move(name)) {}
    const std::string &name() const { return name_; }
    FieldExprs apply(const FieldExprs &) const override;
    std::string node_name() const override { return "DropField"; }
    std::string arg_string(size_t) const override { return name_; }
    std::string code_arguments() const override { return quote_json(name_) + (case_sensitive() ? ",true" : ",false"); }
    JsonFields json_fields() const override { return {{"name", quote_json(name_)}, {"caseSensitive", case_sensitive() ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const std::string name_;
};
struct NativeUpdateFieldsBinding {
    std::vector<std::string> names;
    std::vector<duckdb::LogicalType> types;
    duckdb::LogicalType result_type;
    bool operator==(const NativeUpdateFieldsBinding &) const;
    size_t hash_code() const;
};
class UpdateFields final : public Unevaluable {
public:
    using Operations = std::vector<std::shared_ptr<const StructFieldsOperation>>;
    UpdateFields(Ptr struct_expr, Operations field_ops, std::optional<NativeUpdateFieldsBinding> binding = {});
    const Ptr &struct_expr() const { return struct_expr_; }
    const Operations &field_ops() const { return field_ops_; }
    const Children &children() const override { return children_; }
    const StructFieldsOperation::FieldExprs &new_field_exprs() const;
    std::vector<StructField> new_fields() const;
    Children new_exprs() const;
    Ptr eval_expr() const;
    // The frontend owns identifier parsing; each segment is already decoded.
    static std::shared_ptr<const UpdateFields> with_field(Ptr input, const std::vector<std::string> &path,
        Ptr value, bool case_sensitive = false);
    static std::shared_ptr<const UpdateFields> drop_field(Ptr input, const std::vector<std::string> &path,
        bool case_sensitive = false);
    bool nullable() const override { return struct_expr_->nullable(); }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    bool binding_matches_input() const;
    const std::optional<NativeUpdateFieldsBinding> &native_binding() const { return binding_; }
    std::shared_ptr<const UpdateFields> with_native_binding(NativeUpdateFieldsBinding) const;
    std::string node_name() const override { return "UpdateFields"; }
    std::string pretty_name() const override { return "update_fields"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override;
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UPDATE_FIELDS}; }
private:
    const Ptr struct_expr_;
    const Operations field_ops_;
    const Children children_;
    const std::optional<NativeUpdateFieldsBinding> binding_;
    mutable std::once_flag fields_once_, eval_once_;
    mutable StructFieldsOperation::FieldExprs fields_;
    mutable Ptr eval_expr_;
};
} // namespace cspark::catalyst
