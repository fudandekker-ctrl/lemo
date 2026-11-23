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
#include "cspark/catalyst/expressions/predicates.hpp"
#include "cspark/catalyst/expressions/binary_operator.hpp"

namespace cspark::catalyst {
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
class BinaryComparison : public Predicate<BinaryOperator> {
public:
    virtual bool null_safe() const { return false; }
    bool is_ordering_comparison() const;
    NativeInputType input_type() const override { return NativeInputType::any(); }
    const std::optional<NativeComparisonBinding> &native_binding() const { return binding_; }
    bool binding_matches_input() const;
    bool supports_constraint_substitution() const { return !is_ordering_comparison() && binding_matches_input() && binding_->substitution_safe; }
    TypeCheckResult check_input_data_types() const override;
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    bool null_intolerant() const override { return !null_safe() && binding_matches_input() && binding_->null_intolerant; }
    bool nullable() const override { return !null_safe() && BinaryExpression::nullable(); }
    std::shared_ptr<const BinaryComparison> with_native_binding(NativeComparisonBinding) const;
    std::string sql() const override { return '(' + left()->sql() + ' ' + symbol() + ' ' + right()->sql() + ')'; }
    std::string arg_string(size_t fields) const override { return left()->simple_string(fields) + ' ' + symbol() + ' ' + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + ',' + right()->as_code(); }
    JsonFields json_fields() const override;
protected:
    BinaryComparison(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding)
        : Predicate(std::move(left), std::move(right)), binding_(std::move(binding)) {}
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    virtual std::shared_ptr<const BinaryComparison> rebuild(Ptr, Ptr, std::optional<NativeComparisonBinding>) const = 0;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::BINARY_COMPARISON}; }
private:
    const std::optional<NativeComparisonBinding> binding_;
};
class EqualTo final : public BinaryComparison {
public:
    EqualTo(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding = {})
        : BinaryComparison(std::move(left), std::move(right), std::move(binding)) {}
    std::string symbol() const override { return "="; }
    std::string node_name() const override { return "EqualTo"; }
protected:
    std::shared_ptr<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        return std::make_shared<EqualTo>(std::move(left), std::move(right), std::move(binding));
    }
};
class EqualNullSafe final : public BinaryComparison {
public:
    EqualNullSafe(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding = {})
        : BinaryComparison(std::move(left), std::move(right), std::move(binding)) {}
    bool null_safe() const override { return true; }
    std::string symbol() const override { return "<=>"; }
    std::string node_name() const override { return "EqualNullSafe"; }
protected:
    std::shared_ptr<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        return std::make_shared<EqualNullSafe>(std::move(left), std::move(right), std::move(binding));
    }
};
class LessThan final : public BinaryComparison {
public:
    LessThan(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding = {})
        : BinaryComparison(std::move(left), std::move(right), std::move(binding)) {}
    std::string symbol() const override { return "<"; }
    std::string node_name() const override { return "LessThan"; }
protected:
    std::shared_ptr<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        return std::make_shared<LessThan>(std::move(left), std::move(right), std::move(binding));
    }
};
class LessThanOrEqual final : public BinaryComparison {
public:
    LessThanOrEqual(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding = {})
        : BinaryComparison(std::move(left), std::move(right), std::move(binding)) {}
    std::string symbol() const override { return "<="; }
    std::string node_name() const override { return "LessThanOrEqual"; }
protected:
    std::shared_ptr<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        return std::make_shared<LessThanOrEqual>(std::move(left), std::move(right), std::move(binding));
    }
};
class GreaterThan final : public BinaryComparison {
public:
    GreaterThan(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding = {})
        : BinaryComparison(std::move(left), std::move(right), std::move(binding)) {}
    std::string symbol() const override { return ">"; }
    std::string node_name() const override { return "GreaterThan"; }
protected:
    std::shared_ptr<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        return std::make_shared<GreaterThan>(std::move(left), std::move(right), std::move(binding));
    }
};
class GreaterThanOrEqual final : public BinaryComparison {
public:
    GreaterThanOrEqual(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding = {})
        : BinaryComparison(std::move(left), std::move(right), std::move(binding)) {}
    std::string symbol() const override { return ">="; }
    std::string node_name() const override { return "GreaterThanOrEqual"; }
protected:
    std::shared_ptr<const BinaryComparison> rebuild(Ptr left, Ptr right, std::optional<NativeComparisonBinding> binding) const override {
        return std::make_shared<GreaterThanOrEqual>(std::move(left), std::move(right), std::move(binding));
    }
};
// predicates.scala's Equality extractor, distinct from arbitrary comparisons.
struct Equality {
    static std::optional<std::pair<Expression::Ptr, Expression::Ptr>> unapply(const Expression &);
};
} // namespace cspark::catalyst
