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
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/trees/tree_node.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <duckdb/common/types.hpp>

namespace lemo::catalyst {
class AttributeSet;
class AttributeSetStored;
// This exact native owner contains a traced AttributeSet, never an opaque leaf.
template<> struct PlanningFieldTraits<std::unique_ptr<AttributeSetStored>> {
    static constexpr bool allowed = true;
    static constexpr bool graph_free = false;
    static void trace(cppgc::Visitor *, const std::unique_ptr<AttributeSetStored> &);
    static void pin_into(PlanningOwnerAccess &, const std::unique_ptr<AttributeSetStored> &);
};
struct TypeCheckResult {
    enum class Kind { Success, Failure, DataTypeMismatch, InvalidFormat };
    Kind kind = Kind::Success;
    std::string message;
    std::map<std::string, std::string> parameters;
    bool is_success() const { return kind == Kind::Success; }
    bool is_failure() const { return !is_success(); }
};
class Expression : public TreeNode<Expression> {
public:
    ~Expression() override;
    Ptr self() const { return TreeNode<Expression>::self(); }
    void Trace(cppgc::Visitor *) const override;
    virtual bool foldable() const { return false; }
    virtual bool deterministic() const;
    virtual bool nullable() const = 0;
    virtual bool stateful() const { return false; }
    virtual bool null_intolerant() const { return false; }
    virtual bool throwable() const;
    virtual bool resolved() const;
    bool children_resolved() const;
    virtual duckdb::LogicalType data_type() const = 0;
    virtual TypeAnnotationsPtr type_annotations() const { return {}; }
    // Compare the bound value domain, independently of top-level nullability.
    bool same_annotated_type(const Expression &other) const;
    // Substitution without a cast. Callers still establish slot identity or
    // position. A non-null producer may satisfy a nullable consumer.
    bool can_supply_type(const Expression &required) const;
    virtual AttributeSet references() const;
    virtual TypeCheckResult check_input_data_types() const { return {}; }
    Ptr canonicalized() const;
    bool semantic_equals(const Expression &other) const;
    virtual size_t semantic_hash() const;
    Ptr fresh_copy_if_contains_stateful_expression() const;
    virtual std::string pretty_name() const;
    virtual std::string sql() const;
    std::string verbose_string(int32_t fields) const final { return simple_string(fields); }
protected:
    Expression(PlanningOwnerAccess &, PreparedOrigin &&) noexcept;
    virtual Ptr compute_canonicalized() const;
private:
    mutable std::once_flag deterministic_once_, throwable_once_, resolved_once_, references_once_, canonical_once_;
    mutable bool deterministic_ = false, throwable_ = false, resolved_ = false;
    // Construct and destroy the cache out of line where AttributeSetStored is
    // complete, including cleanup of the constructor's temporary tuple.
    mutable PlanningFields<std::unique_ptr<AttributeSetStored>, std::optional<cppgc::Member<const Expression>>> graph_cache_;
};
// Scala LeafExpression trait identity, including named leaf expressions.
// LeafLike alone (e.g. DropField) deliberately does not implement this marker.
class LeafExpressionMarker {
public:
    virtual ~LeafExpressionMarker() = default;
};
class LeafExpression : public LeafLike<Expression>, public LeafExpressionMarker {
protected:
    LeafExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin, LeafLike<Expression>::PreparedChildren &&children) noexcept
        : LeafLike(access, std::move(origin), std::move(children)) {}
};
class UnaryExpression : public UnaryLike<Expression> {
public:
    bool foldable() const override { return child()->foldable(); }
    bool nullable() const override { return child()->nullable(); }
protected:
    UnaryExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin, UnaryLike<Expression>::PreparedChildren &&children) noexcept
        : UnaryLike(access, std::move(origin), std::move(children)) {}
};
class BinaryExpression : public BinaryLike<Expression> {
public:
    bool foldable() const override { return left()->foldable() && right()->foldable(); }
    bool nullable() const override { return left()->nullable() || right()->nullable(); }
protected:
    BinaryExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin, BinaryLike<Expression>::PreparedChildren &&children) noexcept
        : BinaryLike(access, std::move(origin), std::move(children)) {}
};
class TernaryExpression : public TernaryLike<Expression> {
public:
    bool foldable() const override { return std::all_of(children().begin(), children().end(), [](const auto &c) { return c->foldable(); }); }
    bool nullable() const override { return std::any_of(children().begin(), children().end(), [](const auto &c) { return c->nullable(); }); }
protected:
    TernaryExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin, TernaryLike<Expression>::PreparedChildren &&children) noexcept
        : TernaryLike(access, std::move(origin), std::move(children)) {}
};
class QuaternaryExpression : public QuaternaryLike<Expression> {
public:
    bool foldable() const override { return std::all_of(children().begin(), children().end(), [](const auto &c) { return c->foldable(); }); }
    bool nullable() const override { return std::any_of(children().begin(), children().end(), [](const auto &c) { return c->nullable(); }); }
protected:
    QuaternaryExpression(PlanningOwnerAccess &access, PreparedOrigin &&origin, QuaternaryLike<Expression>::PreparedChildren &&children) noexcept
        : QuaternaryLike(access, std::move(origin), std::move(children)) {}
};
// Generator's planning contract; actual row production and termination belong
// to the DuckDB task backend, as do eval/codegen for every expression.
class Generator : public Expression {
public:
    bool foldable() const override { return false; }
    bool nullable() const override { return false; }
    virtual duckdb::LogicalType element_schema() const = 0;
    virtual TypeAnnotationsPtr element_schema_annotations() const;
    TypeAnnotationsPtr type_annotations() const override;
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::LIST(element_schema()); }
protected:
    Generator(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : Expression(access, std::move(origin)) {}
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::GENERATOR}; }
};
} // namespace lemo::catalyst
