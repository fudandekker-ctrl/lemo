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
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"

namespace cspark::catalyst {
class UnresolvedNamedLambdaVariable final : public LeafLike<NamedExpression>, public LeafExpressionMarker, public detail::UnevaluableMarker {
public:
    explicit UnresolvedNamedLambdaVariable(std::vector<std::string> name_parts);
    const auto &name_parts() const { return parts_; }
    const std::string &name() const override { return name_; }
    ExprId expr_id() const override;
    duckdb::LogicalType data_type() const override;
    bool nullable() const override;
    const std::vector<std::string> &qualifier() const override;
    AttributePtr to_attribute() const override;
    std::shared_ptr<const NamedExpression> new_instance() const override;
    bool resolved() const override { return false; }
    std::string node_name() const override { return "UnresolvedNamedLambdaVariable"; }
    std::string simple_string(size_t = 25) const override { return "lambda '" + name_; }
    std::string sql() const override { return name_; }
    std::string arg_string(size_t) const override { return name_; }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    static std::string fresh_var_name(const std::string &);
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LAMBDA_VARIABLE}; }
private:
    const std::vector<std::string> parts_;
    const std::string name_;
};
// Source AtomicReference's identity only. Execution values never live here.
struct LambdaVariableIdentity final {};
class NamedLambdaVariable final : public LeafLike<NamedExpression>, public LeafExpressionMarker {
public:
    using Identity = std::shared_ptr<const LambdaVariableIdentity>;
    NamedLambdaVariable(std::string name, duckdb::LogicalType type, bool nullable,
        ExprId id = ExprId::new_expr_id(), Identity identity = std::make_shared<LambdaVariableIdentity>(),
        TypeAnnotationsPtr annotations = {});
    const std::string &name() const override { return name_; }
    ExprId expr_id() const override { return id_; }
    duckdb::LogicalType data_type() const override { return type_; }
    TypeAnnotationsPtr type_annotations() const override { return annotations_; }
    bool nullable() const override { return nullable_; }
    const std::vector<std::string> &qualifier() const override { return qualifier_; }
    const Identity &value_identity() const { return identity_; }
    AttributePtr to_attribute() const override;
    AttributeSet references() const override;
    std::shared_ptr<const NamedExpression> new_instance() const override;
    std::string node_name() const override { return "NamedLambdaVariable"; }
    std::string simple_string(size_t = 25) const override;
    std::string arg_string(size_t fields) const override { return simple_string(fields); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const std::string name_;
    const duckdb::LogicalType type_;
    const bool nullable_;
    const ExprId id_;
    const Identity identity_;
    const TypeAnnotationsPtr annotations_;
    const std::vector<std::string> qualifier_;
};
class LambdaFunction final : public Expression {
public:
    using Arguments = std::vector<std::shared_ptr<const NamedExpression>>;
    LambdaFunction(Ptr function, Arguments arguments, bool hidden = false);
    const Ptr &function() const { return children_[0]; }
    const Arguments &arguments() const { return arguments_; }
    bool hidden() const { return hidden_; }
    bool bound() const;
    const Children &children() const override { return children_; }
    duckdb::LogicalType data_type() const override { return function()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return function()->type_annotations(); }
    bool nullable() const override { return function()->nullable(); }
    AttributeSet references() const override;
    std::string node_name() const override { return "LambdaFunction"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    static const std::shared_ptr<const LambdaFunction> &identity();
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return hidden_; }
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LAMBDA_FUNCTION}; }
private:
    const Arguments arguments_;
    const bool hidden_;
    const Children children_;
};
} // namespace cspark::catalyst
