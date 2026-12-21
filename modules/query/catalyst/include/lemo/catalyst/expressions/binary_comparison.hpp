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
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/catalyst/expressions/predicates.hpp"
#include "lemo/catalyst/expressions/binary_operator.hpp"

namespace lemo::catalyst {
// Type-only facts shared within equality or ordering comparison families. This is not a
// computation definition or a replacement for BindingEnvironment identity.
struct NativeComparisonBinding {
    duckdb::LogicalType input_type;
    bool consistent = false, volatile_expression = true, can_throw = true;
    bool null_intolerant = false, substitution_safe = false;
    bool ordering = false;
    // Reverse implication is independent of NULL propagation (notably native UNION).
    bool non_null_inputs_produce_non_null = false;
    bool operator==(const NativeComparisonBinding &) const;
    size_t hash_code() const;
};
template<> struct NativeQualification<NativeComparisonBinding> {
    static NativeComparisonBinding prepare(NativeComparisonBinding value) {
        validate(value);
        value.input_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.input_type));
        return value;
    }
    static void validate(const NativeComparisonBinding &value) {
        NativeQualification<duckdb::LogicalType>::validate(value.input_type);
    }
};
class BinaryComparison : public Predicate<BinaryOperator> {
public:
    virtual bool null_safe() const { return false; }
    bool is_ordering_comparison() const;
    NativeInputType input_type() const override { return NativeInputType::any(); }
    std::optional<NativeComparisonBinding> native_binding() const {
        const auto &binding = fields_.get<0>();
        return binding ? std::optional<NativeComparisonBinding>(binding->get()) : std::nullopt;
    }
    bool binding_matches_input() const;
    bool supports_constraint_substitution() const { return !is_ordering_comparison() && binding_matches_input() && native_binding()->substitution_safe; }
    TypeCheckResult check_input_data_types() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    bool null_intolerant() const override { return !null_safe() && binding_matches_input() && native_binding()->null_intolerant; }
    bool nullable() const override { return !null_safe() && BinaryExpression::nullable(); }
    execution::PlanningBorrow<const BinaryComparison> with_native_binding(NativeComparisonBinding) const;
    std::string sql() const override { return '(' + left()->sql() + ' ' + symbol() + ' ' + right()->sql() + ')'; }
    std::string arg_string(int32_t fields) const override { return left()->simple_string(fields) + ' ' + symbol() + ' ' + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + ',' + right()->as_code(); }
    JsonFields json_fields() const override;
protected:
    using Fields = PlanningFields<std::optional<QualifiedNative<NativeComparisonBinding>>>;
    struct PreparedBase {
        PreparedOrigin origin;
        BinaryLike<Expression>::PreparedChildren children;
        Fields fields;
    };
    static PreparedBase prepare_base(execution::PlanningOwnerAccess &access, const Children &pins,
                                    std::optional<NativeComparisonBinding> binding) {
        auto origin = capture_origin();
        auto children = BinaryLike<Expression>::prepare_children(access, pins);
        std::optional<QualifiedNative<NativeComparisonBinding>> native;
        if (binding) native.emplace(qualify_native(std::move(*binding)));
        return {std::move(origin), std::move(children), Fields(std::make_tuple(std::move(native)))};
    }
    BinaryComparison(execution::PlanningOwnerAccess &access, PreparedBase &&args) noexcept
        : Predicate(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    virtual execution::PlanningBorrow<const BinaryComparison> rebuild(Ptr, Ptr, std::optional<NativeComparisonBinding>) const = 0;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::BINARY_COMPARISON}; }
private:
    const Fields fields_;
    // A rebuilt node starts unchecked, even when it retains the same native binding.
    mutable uint64_t binding_verified_in_ = 0;
public:
    void Trace(cppgc::Visitor *v) const override { Predicate<BinaryOperator>::Trace(v); fields_.Trace(v); }
};
class EqualTo final : public BinaryComparison {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<EqualTo>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr left, Ptr right,
                            std::optional<NativeComparisonBinding> binding = {}) {
        Children pins{std::move(left), std::move(right)};
        auto base = prepare_base(access, pins, std::move(binding));
        return {{std::move(base)}, std::move(pins)};
    }
public:
    EqualTo(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryComparison(access, std::move(args.base)) {}
    std::string symbol() const override { return "="; }
    std::string node_name() const override { return "EqualTo"; }
protected:
    execution::PlanningBorrow<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<EqualTo>::make(access, std::move(left), std::move(right), std::move(binding));
    }
};
class EqualNullSafe final : public BinaryComparison {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<EqualNullSafe>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr left, Ptr right,
                            std::optional<NativeComparisonBinding> binding = {}) {
        Children pins{std::move(left), std::move(right)};
        auto base = prepare_base(access, pins, std::move(binding));
        return {{std::move(base)}, std::move(pins)};
    }
public:
    EqualNullSafe(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryComparison(access, std::move(args.base)) {}
    bool null_safe() const override { return true; }
    std::string symbol() const override { return "<=>"; }
    std::string node_name() const override { return "EqualNullSafe"; }
protected:
    execution::PlanningBorrow<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<EqualNullSafe>::make(access, std::move(left), std::move(right), std::move(binding));
    }
};
class LessThan final : public BinaryComparison {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<LessThan>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr left, Ptr right,
                            std::optional<NativeComparisonBinding> binding = {}) {
        Children pins{std::move(left), std::move(right)};
        auto base = prepare_base(access, pins, std::move(binding));
        return {{std::move(base)}, std::move(pins)};
    }
public:
    LessThan(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryComparison(access, std::move(args.base)) {}
    std::string symbol() const override { return "<"; }
    std::string node_name() const override { return "LessThan"; }
protected:
    execution::PlanningBorrow<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<LessThan>::make(access, std::move(left), std::move(right), std::move(binding));
    }
};
class LessThanOrEqual final : public BinaryComparison {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<LessThanOrEqual>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr left, Ptr right,
                            std::optional<NativeComparisonBinding> binding = {}) {
        Children pins{std::move(left), std::move(right)};
        auto base = prepare_base(access, pins, std::move(binding));
        return {{std::move(base)}, std::move(pins)};
    }
public:
    LessThanOrEqual(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryComparison(access, std::move(args.base)) {}
    std::string symbol() const override { return "<="; }
    std::string node_name() const override { return "LessThanOrEqual"; }
protected:
    execution::PlanningBorrow<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<LessThanOrEqual>::make(access, std::move(left), std::move(right), std::move(binding));
    }
};
class GreaterThan final : public BinaryComparison {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<GreaterThan>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr left, Ptr right,
                            std::optional<NativeComparisonBinding> binding = {}) {
        Children pins{std::move(left), std::move(right)};
        auto base = prepare_base(access, pins, std::move(binding));
        return {{std::move(base)}, std::move(pins)};
    }
public:
    GreaterThan(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryComparison(access, std::move(args.base)) {}
    std::string symbol() const override { return ">"; }
    std::string node_name() const override { return "GreaterThan"; }
protected:
    execution::PlanningBorrow<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<GreaterThan>::make(access, std::move(left), std::move(right), std::move(binding));
    }
};
class GreaterThanOrEqual final : public BinaryComparison {
    struct GCArgs { PreparedBase base; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<GreaterThanOrEqual>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr left, Ptr right,
                            std::optional<NativeComparisonBinding> binding = {}) {
        Children pins{std::move(left), std::move(right)};
        auto base = prepare_base(access, pins, std::move(binding));
        return {{std::move(base)}, std::move(pins)};
    }
public:
    GreaterThanOrEqual(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryComparison(access, std::move(args.base)) {}
    std::string symbol() const override { return ">="; }
    std::string node_name() const override { return "GreaterThanOrEqual"; }
protected:
    execution::PlanningBorrow<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<GreaterThanOrEqual>::make(access, std::move(left), std::move(right), std::move(binding));
    }
};
// predicates.scala's Equality extractor, distinct from arbitrary comparisons.
struct Equality {
    static std::optional<std::pair<Expression::Ptr, Expression::Ptr>> unapply(const Expression &);
};
} // namespace lemo::catalyst
