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

namespace cspark::catalyst {
enum class NativeMapFunctionKind { Sort, FromArrays };
class NativeMapFunctionDefinition : public NativeScalarFunction {
public:
    virtual NativeMapFunctionKind kind() const = 0;
};
class MapSort final : public InputTypesExpression<UnaryExpression> {
public:
    using Definition = std::shared_ptr<const NativeMapFunctionDefinition>;
    explicit MapSort(Ptr base, Definition definition = {})
        : InputTypesExpression(std::move(base)), definition_(std::move(definition)) {}
    const Ptr &base() const { return child(); }
    const Definition &definition() const { return definition_; }
    InputTypes input_types() const override { return {NativeInputType::map()}; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool binding_matches_input() const;
    bool resolved() const override { return binding_matches_input(); }
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override;
    bool foldable() const override;
    bool deterministic() const override;
    bool throwable() const override;
    bool null_intolerant() const override { return true; }
    std::string node_name() const override { return "MapSort"; }
    std::string pretty_name() const override { return "map_sort"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<MapSort>(children.at(0), definition_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return definition_ ? definition_->hash_code() : 0; }
private:
    const Definition definition_;
};
class MapFromArrays final : public InputTypesExpression<BinaryExpression> {
public:
    using Definition = std::shared_ptr<const NativeMapFunctionDefinition>;
    MapFromArrays(Ptr left, Ptr right, Definition definition = {})
        : InputTypesExpression(std::move(left), std::move(right)), definition_(std::move(definition)) {}
    const Definition &definition() const { return definition_; }
    InputTypes input_types() const override { return {NativeInputType::array(), NativeInputType::array()}; }
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool binding_matches_input() const;
    bool resolved() const override { return binding_matches_input(); }
    TypeCheckResult check_input_data_types() const override;
    bool nullable() const override;
    bool foldable() const override;
    bool deterministic() const override;
    bool throwable() const override;
    bool null_intolerant() const override { return true; }
    std::string node_name() const override { return "MapFromArrays"; }
    std::string pretty_name() const override { return "map_from_arrays"; }
    std::string arg_string(size_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<MapFromArrays>(children.at(0), children.at(1), definition_); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return definition_ ? definition_->hash_code() : 0; }
private:
    const Definition definition_;
};
// Query-owned native type semantics and expression construction. The decision
// covers the whole annotated type: native ordered MAP must not be normalized
// using Spark's unordered-MAP equivalence. Unknown domains must throw.
class MapSortBackend {
public:
    virtual ~MapSortBackend() = default;
    virtual bool requires_map_sort(const AnnotatedType &) const = 0;
    virtual Expression::Ptr map_sort(Expression::Ptr) const = 0;
    virtual Expression::Ptr map_from_arrays(Expression::Ptr keys, Expression::Ptr values) const = 0;
    virtual Expression::Ptr create_struct(Expression::Children name_value_pairs) const = 0;
};
} // namespace cspark::catalyst
