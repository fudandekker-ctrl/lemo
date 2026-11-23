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

namespace cspark::catalyst {
class CollectionGenerator : public Generator {
public:
    virtual bool position() const = 0;
    virtual bool is_inline() const = 0;
    virtual duckdb::LogicalType collection_type() const { return data_type(); }
};
class ExplodeBase : public UnaryLike<CollectionGenerator> {
public:
    bool is_inline() const final { return false; }
    duckdb::LogicalType collection_type() const override { return child()->data_type(); }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType element_schema() const override;
    TypeAnnotationsPtr element_schema_annotations() const override;
    std::string arg_string(size_t max_fields) const override { return child()->simple_string(max_fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    explicit ExplodeBase(Ptr child) : UnaryLike<CollectionGenerator>(Children{std::move(child)}) {}
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class Explode final : public ExplodeBase {
public:
    explicit Explode(Ptr child) : ExplodeBase(std::move(child)) {}
    bool position() const final { return false; }
    std::string node_name() const override { return "Explode"; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Explode>(children.at(0)); }
};
class PosExplode final : public ExplodeBase {
public:
    explicit PosExplode(Ptr child) : ExplodeBase(std::move(child)) {}
    bool position() const final { return true; }
    std::string node_name() const override { return "PosExplode"; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<PosExplode>(children.at(0)); }
};
class Inline final : public UnaryLike<CollectionGenerator> {
public:
    explicit Inline(Ptr child) : UnaryLike<CollectionGenerator>(Children{std::move(child)}) {}
    bool position() const final { return false; }
    bool is_inline() const final { return true; }
    duckdb::LogicalType collection_type() const override { return child()->data_type(); }
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType element_schema() const override;
    TypeAnnotationsPtr element_schema_annotations() const override;
    std::string node_name() const override { return "Inline"; }
    std::string arg_string(size_t max_fields) const override { return child()->simple_string(max_fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Inline>(children.at(0)); }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
// Owned analysis facts only: no evaluator/connection retained in the LP.
struct NativeStackBinding {
    Expression::Ptr row_expression;
    int32_t num_rows;
};
class Stack final : public Generator {
public:
    explicit Stack(Children children, std::optional<NativeStackBinding> binding = {});
    const Children &children() const override { return children_; }
    bool has_foldable_num_rows() const;
    bool binding_matches_input() const;
    const std::optional<NativeStackBinding> &native_binding() const { return binding_; }
    std::shared_ptr<const Stack> with_native_binding(NativeStackBinding) const;
    int32_t num_rows() const;
    int32_t num_fields() const;
    AnnotatedType find_data_type(size_t index) const;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType element_schema() const override;
    TypeAnnotationsPtr element_schema_annotations() const override;
    std::string node_name() const override { return "Stack"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(children_.size()); }
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Children children_; const std::optional<NativeStackBinding> binding_;
};
class GeneratorOuter final : public UnaryLike<Generator> {
public:
    using GeneratorPtr = std::shared_ptr<const Generator>;
    explicit GeneratorOuter(GeneratorPtr child) : UnaryLike(Children{std::move(child)}) {}
    GeneratorPtr generator() const { return std::static_pointer_cast<const Generator>(child()); }
    duckdb::LogicalType element_schema() const override { return generator()->element_schema(); }
    TypeAnnotationsPtr element_schema_annotations() const override { return generator()->element_schema_annotations(); }
    bool resolved() const override { return false; }
    std::string node_name() const override { return "GeneratorOuter"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("GeneratorOuter child arity");
        auto generator = std::dynamic_pointer_cast<const Generator>(children[0]);
        if (!generator) throw std::invalid_argument("GeneratorOuter requires Generator");
        return std::make_shared<GeneratorOuter>(std::move(generator));
    }
};
} // namespace cspark::catalyst
