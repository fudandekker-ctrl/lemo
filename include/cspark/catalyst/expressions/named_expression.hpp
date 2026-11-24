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
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include "cspark/catalyst/expressions/expr_id.hpp"
#include "cspark/catalyst/expressions/metadata.hpp"
#include <type_traits>
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/trees/planning_native.hpp"

namespace cspark::catalyst {
class Attribute;
class NamedExpression;
using AttributePtr = execution::PlanningBorrow<const Attribute>;
using NamedExpressionPtr = execution::PlanningBorrow<const NamedExpression>;
class NamedExpression : public Expression {
public:
    bool foldable() const override { return false; }
    virtual const std::string &name() const = 0;
    virtual ExprId expr_id() const = 0;
    virtual const std::vector<std::string> &qualifier() const = 0;
    std::string qualified_name() const;
    virtual AttributePtr to_attribute() const = 0;
    virtual Metadata metadata() const { return {}; }
    virtual NamedExpressionPtr new_instance() const = 0;
protected:
    NamedExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : Expression(access, std::move(origin)) {}
};
class Attribute : public NamedExpression, public LeafExpressionMarker {
public:
    PlanningChildrenView<const Expression> children() const final { return member_view(leaf_children_.get<0>()); }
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
    Attribute(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : NamedExpression(access, std::move(origin)), leaf_children_(std::make_tuple(std::vector<cppgc::Member<const Expression>>{})) {}
private:
    const PlanningFields<std::vector<cppgc::Member<const Expression>>> leaf_children_;
public:
    void Trace(cppgc::Visitor *visitor) const override { NamedExpression::Trace(visitor); leaf_children_.Trace(visitor); }

};
class AttributeReference final : public Attribute, public detail::UnevaluableMarker {
private:
    struct GCArgs;
public:
    AttributeReference(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const std::string &name() const override { return stored_name(); }
    ExprId expr_id() const override { return stored_id(); }
    const std::vector<std::string> &qualifier() const override { return stored_qualifier(); }
    Metadata metadata() const override { return stored_metadata(); }
    bool nullable() const override { return stored_nullable(); }
    duckdb::LogicalType data_type() const override { return stored_type(); }
    TypeAnnotationsPtr type_annotations() const override { return stored_annotations(); }
    AttributePtr with_type_annotations(TypeAnnotationsPtr) const;
    bool same_ref(const AttributeReference &other) const { return stored_id() == other.stored_id(); }
    size_t semantic_hash() const override { return stored_id().hash_code(); }
    NamedExpressionPtr new_instance() const override;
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
    using Fields = PlanningFields<std::string, QualifiedNative<duckdb::LogicalType>,
        QualifiedNative<TypeAnnotationsPtr>, bool, QualifiedNative<Metadata>, ExprId, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend class NodeFactory<AttributeReference>;
    static Prepared prepare(PlanningOwnerAccess &, std::string, duckdb::LogicalType, bool = true, Metadata = {},
        ExprId = ExprId::new_expr_id(), std::vector<std::string> = {}, std::optional<TypeAnnotationsPtr> = {});
    const Fields fields_;
    const std::string &stored_name() const { return fields_.get<0>(); }
    const duckdb::LogicalType &stored_type() const { return fields_.get<1>().get(); }
    const TypeAnnotationsPtr &stored_annotations() const { return fields_.get<2>().get(); }
    bool stored_nullable() const { return fields_.get<3>(); }
    const Metadata &stored_metadata() const { return fields_.get<4>().get(); }
    ExprId stored_id() const { return fields_.get<5>(); }
    const std::vector<std::string> &stored_qualifier() const { return fields_.get<6>(); }
public:
    void Trace(cppgc::Visitor *visitor) const override { Attribute::Trace(visitor); fields_.Trace(visitor); }

};
// Printing placeholder only: it deliberately cannot participate in binding.
class PrettyAttribute final : public Attribute, public detail::UnevaluableMarker {
private:
    struct GCArgs;
public:
    PrettyAttribute(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const std::string &name() const override { return stored_name(); }
    duckdb::LogicalType data_type() const override { return stored_type(); }
    bool nullable() const override { return true; }
    ExprId expr_id() const override;
    const std::vector<std::string> &qualifier() const override;
    NamedExpressionPtr new_instance() const override;
    AttributePtr with_nullability(bool) const override;
    AttributePtr with_name(std::string) const override;
    AttributePtr with_qualifier(std::vector<std::string>) const override;
    AttributePtr with_metadata(Metadata) const override;
    AttributePtr with_expr_id(ExprId) const override;
    AttributePtr with_data_type(duckdb::LogicalType) const override;
    std::string node_name() const override { return "PrettyAttribute"; }
    std::string simple_string(size_t = 25) const override { return stored_name(); }
    std::string sql() const override { return stored_name(); }
    std::string arg_string(size_t) const override { return stored_name(); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    using Fields = PlanningFields<std::string, QualifiedNative<duckdb::LogicalType>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend class NodeFactory<PrettyAttribute>;
    static Prepared prepare(PlanningOwnerAccess &, std::string, duckdb::LogicalType = duckdb::LogicalType::SQLNULL);
    static Prepared prepare(PlanningOwnerAccess &, const Attribute &);
    const Fields fields_;
    const std::string &stored_name() const { return fields_.get<0>(); }
    const duckdb::LogicalType &stored_type() const { return fields_.get<1>().get(); }
public:
    void Trace(cppgc::Visitor *visitor) const override { Attribute::Trace(visitor); fields_.Trace(visitor); }

};
class Alias final : public NamedExpression {
private:
    struct GCArgs;
public:
    Alias(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningChildrenView<const Expression> children() const override;
    Ptr child() const;
    std::optional<Metadata> explicit_metadata() const { return stored_explicit_metadata(); }
    const auto &non_inheritable_metadata_keys() const { return stored_non_inheritable_metadata_keys(); }
    const std::string &name() const override { return stored_name(); }
    ExprId expr_id() const override { return stored_id(); }
    const std::vector<std::string> &qualifier() const override { return stored_qualifier(); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    bool resolved() const override;
    Metadata metadata() const override;
    AttributePtr to_attribute() const override;
    NamedExpressionPtr new_instance() const override;
    NamedExpressionPtr with_name(std::string) const;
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
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, std::string, ExprId,
        std::vector<std::string>, std::optional<QualifiedNative<Metadata>>, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend class NodeFactory<Alias>;
    static Prepared prepare(PlanningOwnerAccess &, Ptr, std::string, ExprId = ExprId::new_expr_id(),
        std::vector<std::string> = {}, std::optional<Metadata> = {}, std::vector<std::string> = {});
    const Fields fields_;
    const std::string &stored_name() const { return fields_.get<1>(); }
    ExprId stored_id() const { return fields_.get<2>(); }
    const std::vector<std::string> &stored_qualifier() const { return fields_.get<3>(); }
    std::optional<Metadata> stored_explicit_metadata() const;
    const std::vector<std::string> &stored_non_inheritable_metadata_keys() const { return fields_.get<5>(); }
public:
    void Trace(cppgc::Visitor *visitor) const override { NamedExpression::Trace(visitor); fields_.Trace(visitor); }

};
class OuterReference final : public NamedExpression, public LeafExpressionMarker, public detail::UnevaluableMarker {
private:
    struct GCArgs;
public:
    OuterReference(PlanningOwnerAccess &, GCArgs &&) noexcept;
    NamedExpressionPtr expression() const;
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<1>()); }
    const std::string &name() const override { return expression()->name(); }
    ExprId expr_id() const override { return expression()->expr_id(); }
    const std::vector<std::string> &qualifier() const override { return expression()->qualifier(); }
    duckdb::LogicalType data_type() const override { return expression()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return expression()->type_annotations(); }
    bool nullable() const override { return expression()->nullable(); }
    AttributePtr to_attribute() const override { return expression()->to_attribute(); }
    NamedExpressionPtr new_instance() const override;
    std::string node_name() const override { return "OuterReference"; }
    std::string pretty_name() const override { return "outer"; }
    std::string arg_string(size_t) const override { return expression()->simple_string(); }
    std::string code_arguments() const override { return expression()->as_code(); }
    JsonFields json_fields() const override { return {{"e", expression()->to_json()}}; }
    std::string sql() const override { return "outer(" + expression()->sql() + ')'; }
protected:
    bool same_parameters(const Expression &other) const override { return expression()->fast_equals(*dynamic_cast<const OuterReference &>(other).expression()); }
    size_t parameter_hash() const override { return expression()->hash_code(); }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("OuterReference arity");
        auto access = execution::CurrentAccess::get(); return access.cast<const Expression>(NodeFactory<OuterReference>::make(access, expression()));
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::OUTER_REFERENCE}; }
private:
    using Fields = PlanningFields<cppgc::Member<const NamedExpression>, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend class NodeFactory<OuterReference>;
    static Prepared prepare(PlanningOwnerAccess &, NamedExpressionPtr);
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *visitor) const override { NamedExpression::Trace(visitor); fields_.Trace(visitor); }

};
} // namespace cspark::catalyst
