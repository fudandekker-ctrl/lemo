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
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/expressions/expr_id.hpp"
#include "cspark/catalyst/expressions/metadata.hpp"
#include <type_traits>

namespace cspark::catalyst {
class Attribute;
using AttributePtr = std::shared_ptr<const Attribute>;
class NamedExpression : public Expression {
public:
    bool foldable() const override { return false; }
    virtual const std::string &name() const = 0;
    virtual ExprId expr_id() const = 0;
    virtual const std::vector<std::string> &qualifier() const = 0;
    std::string qualified_name() const;
    virtual AttributePtr to_attribute() const = 0;
    virtual Metadata metadata() const { return {}; }
    virtual std::shared_ptr<const NamedExpression> new_instance() const = 0;
protected:
    NamedExpression() = default;
    explicit NamedExpression(PreparedOrigin &&origin) noexcept : Expression(std::move(origin)) {}
};
class Attribute : public NamedExpression, public LeafExpressionMarker {
public:
    const Children &children() const final { return no_children_; }
    bool null_intolerant() const override { return true; }
    AttributeSet references() const override;
    AttributePtr to_attribute() const final;
    virtual AttributePtr with_nullability(bool) const = 0;
    virtual AttributePtr with_name(std::string) const = 0;
    virtual AttributePtr with_qualifier(std::vector<std::string>) const = 0;
    virtual AttributePtr with_metadata(Metadata) const = 0;
    virtual AttributePtr with_expr_id(ExprId) const = 0;
    virtual AttributePtr with_data_type(duckdb::LogicalType) const = 0;
protected:
    Attribute() = default;
    explicit Attribute(PreparedOrigin &&origin) noexcept : NamedExpression(std::move(origin)) {
        static_assert(std::is_nothrow_default_constructible_v<Children>);
    }
private:
    const Children no_children_;
};
class AttributeReference final : public Attribute, public detail::UnevaluableMarker {
public:
    AttributeReference(std::string name, duckdb::LogicalType type, bool nullable = true,
        Metadata metadata = {}, ExprId id = ExprId::new_expr_id(), std::vector<std::string> qualifier = {},
        std::optional<TypeAnnotationsPtr> annotations = {});
    const std::string &name() const override { return name_; }
    ExprId expr_id() const override { return id_; }
    const std::vector<std::string> &qualifier() const override { return qualifier_; }
    Metadata metadata() const override { return metadata_; }
    bool nullable() const override { return nullable_; }
    duckdb::LogicalType data_type() const override { return type_; }
    TypeAnnotationsPtr type_annotations() const override { return annotations_; }
    AttributePtr with_type_annotations(TypeAnnotationsPtr) const;
    bool same_ref(const AttributeReference &other) const { return id_ == other.id_; }
    size_t semantic_hash() const override { return id_.hash_code(); }
    std::shared_ptr<const NamedExpression> new_instance() const override;
    AttributePtr with_nullability(bool) const override;
    AttributePtr with_name(std::string) const override;
    AttributePtr with_qualifier(std::vector<std::string>) const override;
    AttributePtr with_metadata(Metadata) const override;
    AttributePtr with_expr_id(ExprId) const override;
    AttributePtr with_data_type(duckdb::LogicalType) const override;
    std::string node_name() const override { return "AttributeReference"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override { return qualified_name(); }
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::ATTRIBUTE_REFERENCE}; }
private:
    // Internal preparation still owns legacy shared/native values. Only the
    // public constructor creates and consumes this payload, exactly once.
    struct Prepared {
        PreparedOrigin origin;
        std::string name;
        duckdb::LogicalType type;
        TypeAnnotationsPtr annotations;
        bool nullable;
        Metadata metadata;
        ExprId id;
        std::vector<std::string> qualifier;
    };
    static Prepared prepare(std::string &&, duckdb::LogicalType &&, bool, Metadata &&, ExprId,
        std::vector<std::string> &&, std::optional<TypeAnnotationsPtr> &&);
    explicit AttributeReference(Prepared &&) noexcept;
    const std::string name_;
    const duckdb::LogicalType type_;
    const TypeAnnotationsPtr annotations_;
    const bool nullable_;
    const Metadata metadata_;
    const ExprId id_;
    const std::vector<std::string> qualifier_;
};
// Printing placeholder only: it deliberately cannot participate in binding.
class PrettyAttribute final : public Attribute, public detail::UnevaluableMarker {
public:
    explicit PrettyAttribute(std::string name, duckdb::LogicalType type = duckdb::LogicalType::SQLNULL)
        : name_(std::move(name)), type_(std::move(type)) {}
    explicit PrettyAttribute(const Attribute &);
    const std::string &name() const override { return name_; }
    duckdb::LogicalType data_type() const override { return type_; }
    bool nullable() const override { return true; }
    ExprId expr_id() const override;
    const std::vector<std::string> &qualifier() const override;
    std::shared_ptr<const NamedExpression> new_instance() const override;
    AttributePtr with_nullability(bool) const override;
    AttributePtr with_name(std::string) const override;
    AttributePtr with_qualifier(std::vector<std::string>) const override;
    AttributePtr with_metadata(Metadata) const override;
    AttributePtr with_expr_id(ExprId) const override;
    AttributePtr with_data_type(duckdb::LogicalType) const override;
    std::string node_name() const override { return "PrettyAttribute"; }
    std::string simple_string(size_t = 25) const override { return name_; }
    std::string sql() const override { return name_; }
    std::string arg_string(size_t) const override { return name_; }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const std::string name_;
    const duckdb::LogicalType type_;
};
class Alias final : public NamedExpression {
public:
    Alias(Ptr child, std::string name, ExprId id = ExprId::new_expr_id(), std::vector<std::string> qualifier = {},
        std::optional<Metadata> explicit_metadata = {}, std::vector<std::string> non_inheritable_metadata_keys = {});
    const Children &children() const override { return children_; }
    const Ptr &child() const { return children_[0]; }
    const auto &explicit_metadata() const { return explicit_metadata_; }
    const auto &non_inheritable_metadata_keys() const { return non_inheritable_metadata_keys_; }
    const std::string &name() const override { return name_; }
    ExprId expr_id() const override { return id_; }
    const std::vector<std::string> &qualifier() const override { return qualifier_; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    bool resolved() const override;
    Metadata metadata() const override;
    AttributePtr to_attribute() const override;
    std::shared_ptr<const NamedExpression> new_instance() const override;
    std::shared_ptr<const NamedExpression> with_name(std::string) const;
    std::string node_name() const override { return "Alias"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::ALIAS}; }
private:
    struct Prepared {
        PreparedOrigin origin;
        Children children;
        std::string name;
        ExprId id;
        std::vector<std::string> qualifier;
        std::optional<Metadata> explicit_metadata;
        std::vector<std::string> non_inheritable_metadata_keys;
    };
    static Prepared prepare(Ptr &&, std::string &&, ExprId, std::vector<std::string> &&,
        std::optional<Metadata> &&, std::vector<std::string> &&);
    explicit Alias(Prepared &&) noexcept;
    const Children children_;
    const std::string name_;
    const ExprId id_;
    const std::vector<std::string> qualifier_;
    const std::optional<Metadata> explicit_metadata_;
    const std::vector<std::string> non_inheritable_metadata_keys_;
};
class OuterReference final : public NamedExpression, public LeafExpressionMarker, public detail::UnevaluableMarker {
public:
    explicit OuterReference(std::shared_ptr<const NamedExpression> expression) : expression_(std::move(expression)) {
        if (!expression_) throw std::invalid_argument("null OuterReference expression");
    }
    const auto &expression() const { return expression_; }
    const Children &children() const override { return no_children_; }
    const std::string &name() const override { return expression_->name(); }
    ExprId expr_id() const override { return expression_->expr_id(); }
    const std::vector<std::string> &qualifier() const override { return expression_->qualifier(); }
    duckdb::LogicalType data_type() const override { return expression_->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return expression_->type_annotations(); }
    bool nullable() const override { return expression_->nullable(); }
    AttributePtr to_attribute() const override { return expression_->to_attribute(); }
    std::shared_ptr<const NamedExpression> new_instance() const override { return std::make_shared<OuterReference>(expression_->new_instance()); }
    std::string node_name() const override { return "OuterReference"; }
    std::string pretty_name() const override { return "outer"; }
    std::string arg_string(size_t) const override { return expression_->simple_string(); }
    std::string code_arguments() const override { return expression_->as_code(); }
    JsonFields json_fields() const override { return {{"e", expression_->to_json()}}; }
    std::string sql() const override { return "outer(" + expression_->sql() + ')'; }
protected:
    bool same_parameters(const Expression &other) const override { return expression_->fast_equals(*dynamic_cast<const OuterReference &>(other).expression_); }
    size_t parameter_hash() const override { return expression_->hash_code(); }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("OuterReference arity");
        return std::make_shared<OuterReference>(expression_);
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::OUTER_REFERENCE}; }
private:
    const std::shared_ptr<const NamedExpression> expression_;
    const Children no_children_;
};
} // namespace cspark::catalyst
