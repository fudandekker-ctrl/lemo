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
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/catalyst/expressions/conditional_expression.hpp"
#include "cspark/catalyst/expressions/native_callable.hpp"

namespace cspark::catalyst {
class MapKeys final : public InputTypesExpression<UnaryExpression> {
public:
    explicit MapKeys(Ptr child) : InputTypesExpression(std::move(child)) {}
    InputTypes input_types() const override { return {NativeInputType::map()}; }
    bool null_intolerant() const override { return true; }
    // Both fixed native functions are SetFallible; no NoThrow claim.
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    std::string node_name() const override { return "MapKeys"; }
    std::string pretty_name() const override { return "map_keys"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<MapKeys>(children.at(0)); }
};
class MapValues final : public InputTypesExpression<UnaryExpression> {
public:
    explicit MapValues(Ptr child) : InputTypesExpression(std::move(child)) {}
    InputTypes input_types() const override { return {NativeInputType::map()}; }
    bool null_intolerant() const override { return true; }
    // Both fixed native functions are SetFallible; no NoThrow claim.
    bool throwable() const override { return true; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    std::string node_name() const override { return "MapValues"; }
    std::string pretty_name() const override { return "map_values"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<MapValues>(children.at(0)); }
};
class Size final : public InputTypesExpression<UnaryExpression> {
public:
    explicit Size(Ptr child, bool legacy_size_of_null = false)
        : InputTypesExpression(std::move(child)), legacy_size_of_null_(legacy_size_of_null) {}
    bool legacy_size_of_null() const { return legacy_size_of_null_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::array(), NativeInputType::map()})};
    }
    bool nullable() const override { return !legacy_size_of_null_ && child()->nullable(); }
    // Native cardinality -> INTEGER may overflow; never assert NoThrow.
    bool throwable() const override { return true; }
    std::string node_name() const override { return "Size"; }
    std::string arg_string(size_t max_fields) const override { return child()->simple_string(max_fields); }
    std::string code_arguments() const override { return child()->as_code() + (legacy_size_of_null_ ? ",true" : ",false"); }
    JsonFields json_fields() const override { return {{"legacySizeOfNull", legacy_size_of_null_ ? "true" : "false"}}; }
protected:
    bool same_parameters(const Expression &other) const override {
        return legacy_size_of_null_ == static_cast<const Size &>(other).legacy_size_of_null_;
    }
    size_t parameter_hash() const override { return legacy_size_of_null_; }
    Ptr copy_with_children(Children children) const override {
        return std::make_shared<Size>(children.at(0), legacy_size_of_null_);
    }
private:
    const bool legacy_size_of_null_;
};
enum class NativeConcatKind { Operator, Function };
class NativeConcatDefinition : public NativeScalarFunction {
public:
    virtual NativeConcatKind kind() const = 0;
    virtual bool propagates_any_null() const = 0;
};
class Concat final : public ComplexTypeMergingExpression<> {
public:
    using Definition = std::shared_ptr<const NativeConcatDefinition>;
    explicit Concat(Children children, Definition function = {});
    const Children &children() const override { return children_; }
    const Definition &function() const { return function_; }
    bool binding_matches_input() const;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    std::string node_name() const override { return "Concat"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Concat>(std::move(children),function_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function_ ? function_->hash_code() : 0; }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::CONCAT}; }
private:
    const Children children_;
    const Definition function_;
};
} // namespace cspark::catalyst
