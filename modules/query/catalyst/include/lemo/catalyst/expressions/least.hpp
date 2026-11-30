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
#include "lemo/catalyst/expressions/conditional_expression.hpp"
#include "lemo/catalyst/expressions/commutative_expression.hpp"

namespace lemo::catalyst {
// Type-only builtin facts, independent of n-ary grouping/arity. No callable,
// evaluator, connection or execution state; the native compiler revalidates.
struct NativeLeastBinding {
    duckdb::LogicalType input_type;
    bool consistent = false, volatile_expression = true, can_throw = true;
    bool operator==(const NativeLeastBinding &) const;
    size_t hash_code() const;
};
template<> struct NativeQualification<NativeLeastBinding> {
    static NativeLeastBinding prepare(NativeLeastBinding value) {
        validate(value);
        value.input_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(value.input_type));
        return value;
    }
    static void validate(const NativeLeastBinding &value) {
        NativeQualification<duckdb::LogicalType>::validate(value.input_type);
    }
};
class Least final : public ComplexTypeMergingExpression<>, public CommutativeExpression {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>,
        std::optional<QualifiedNative<NativeLeastBinding>>>;
    struct GCArgs {
        PreparedOrigin origin; Fields fields;
        GCArgs(PreparedOrigin &&o, Fields &&f) noexcept : origin(std::move(o)), fields(std::move(f)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<Least>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Children, std::optional<NativeLeastBinding> = {});
public:
    Least(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ComplexTypeMergingExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    std::optional<NativeLeastBinding> native_binding() const { const auto &b = fields_.get<1>(); return b ? std::optional<NativeLeastBinding>(b->get()) : std::nullopt; }
    void Trace(cppgc::Visitor *v) const override { ComplexTypeMergingExpression::Trace(v); fields_.Trace(v); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const Least> with_native_binding(NativeLeastBinding) const;
    bool nullable() const override;
    bool foldable() const override;
    bool deterministic() const override;
    bool throwable() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "Least"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<Least>::make(access, std::move(children), native_binding()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return native_binding() ? native_binding()->hash_code() ^ 1 : 0; }
    Ptr compute_canonicalized() const override;
private:
    const Fields fields_;
};
// Both source nodes retain the same type-only facts; their concrete class
// selects the separately authenticated builtin and canonical family.
using NativeGreatestBinding = NativeLeastBinding;
class Greatest final : public ComplexTypeMergingExpression<>, public CommutativeExpression {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>,
        std::optional<QualifiedNative<NativeGreatestBinding>>>;
    struct GCArgs {
        PreparedOrigin origin; Fields fields;
        GCArgs(PreparedOrigin &&o, Fields &&f) noexcept : origin(std::move(o)), fields(std::move(f)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<Greatest>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Children, std::optional<NativeGreatestBinding> = {});
public:
    Greatest(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ComplexTypeMergingExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    std::optional<NativeGreatestBinding> native_binding() const { const auto &b = fields_.get<1>(); return b ? std::optional<NativeGreatestBinding>(b->get()) : std::nullopt; }
    void Trace(cppgc::Visitor *v) const override { ComplexTypeMergingExpression::Trace(v); fields_.Trace(v); }
    bool binding_matches_input() const;
    execution::PlanningBorrow<const Greatest> with_native_binding(NativeGreatestBinding) const;
    bool nullable() const override;
    bool foldable() const override;
    bool deterministic() const override;
    bool throwable() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "Greatest"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<Greatest>::make(access, std::move(children), native_binding()); }
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return native_binding() ? native_binding()->hash_code() ^ 1 : 0; }
    Ptr compute_canonicalized() const override;
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
