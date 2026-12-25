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
#include "lemo/catalyst/expressions/expr_id.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/catalyst/expressions/native_function_definition.hpp"
namespace lemo::catalyst {
// Backend-owned unary calculation definition. The planner has no invocation
// API, connection, function pointer or row/value serialization implementation.
class NativeScalarFunction : public NativeFunctionDefinition {
public:
    virtual ~NativeScalarFunction() = default;
    virtual std::vector<AnnotatedType> input_types() const = 0;
    virtual const AnnotatedType &result_type() const = 0;
    virtual const std::string &debug_name() const = 0;
    virtual bool result_nullable() const { return true; }
    // Function-level permissions. A call must also qualify its actual
    // arguments. Existing definitions retain their prior folding rule.
    virtual bool propagates_null_arguments() const { return false; }
    virtual bool allows_constant_folding() const { return true; }
    virtual bool deterministic() const = 0;
    virtual bool throwable() const = 0;
    bool equals(const NativeFunctionDefinition &other) const final {
        const auto *scalar = dynamic_cast<const NativeScalarFunction *>(&other);
        return scalar && equals(*scalar);
    }
    virtual bool equals(const NativeScalarFunction &) const = 0;
    virtual size_t hash_code() const = 0;
protected:
    explicit NativeScalarFunction(PlanningOwnerAccess &access) noexcept : NativeFunctionDefinition(access) {}
};
class NativeScalarCallable : public NativeScalarFunction {
public:
    virtual ~NativeScalarCallable() = default;
    std::vector<AnnotatedType> input_types() const final { return {argument_type()}; }
    bool equals(const NativeScalarFunction &other) const final {
        const auto *unary = dynamic_cast<const NativeScalarCallable *>(&other);
        return unary && equals(*unary);
    }
    virtual ExprId identity() const = 0;
    virtual const AnnotatedType &argument_type() const = 0;
    virtual const AnnotatedType &result_type() const = 0;
    virtual const std::string &debug_name() const = 0;
    virtual bool deterministic() const = 0;
    virtual bool throwable() const = 0;
    virtual bool equals(const NativeScalarCallable &) const = 0;
    virtual size_t hash_code() const = 0;
protected:
    explicit NativeScalarCallable(PlanningOwnerAccess &access) noexcept : NativeScalarFunction(access) {}
};
using NativeCallablePtr = PlanningBorrow<const NativeScalarCallable>;
// Source CombineTypedFilters composition. This is an immutable planning recipe,
// never a C++ row evaluator. The native owner restores it as scoped invoke +
// selected CASE branches, preserving exceptions and non-NULL filter results.
class OrderedFilterCallable final : public NativeScalarCallable {
    using Fields = PlanningFields<ExprId, cppgc::Member<const NativeScalarCallable>,
        cppgc::Member<const NativeScalarCallable>, std::string>;
    struct GCArgs { Fields fields; };
    friend struct NodeFactory<OrderedFilterCallable>;
    static GCArgs prepare(PlanningOwnerAccess &access, NativeCallablePtr inner, NativeCallablePtr outer) {
        if (!inner || !outer || !(inner->argument_type() == outer->argument_type()) ||
                inner->result_type().native_type.id() != duckdb::LogicalTypeId::BOOLEAN ||
                outer->result_type().native_type.id() != duckdb::LogicalTypeId::BOOLEAN)
            throw std::invalid_argument("ordered filter composition requires two Boolean functions of the same native input");
        return {Fields(std::make_tuple(ExprId::new_expr_id(), access.member(inner), access.member(outer),
            std::string("ordered_filter_and")))};
    }
public:
    OrderedFilterCallable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NativeScalarCallable(access), fields_(std::move(args.fields)) {}
    NativeCallablePtr inner() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    NativeCallablePtr outer() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<2>()); }
    ExprId identity() const override { return fields_.get<0>(); }
    const AnnotatedType &argument_type() const override { return inner()->argument_type(); }
    const AnnotatedType &result_type() const override { return outer()->result_type(); }
    const std::string &debug_name() const override { return fields_.get<3>(); }
    bool result_nullable() const override { return false; }
    bool deterministic() const override { return inner()->deterministic() && outer()->deterministic(); }
    bool throwable() const override { return inner()->throwable() || outer()->throwable(); }
    bool equals(const NativeScalarCallable &other) const override {
        const auto *recipe = dynamic_cast<const OrderedFilterCallable *>(&other);
        return recipe && identity() == recipe->identity();
    }
    size_t hash_code() const override { return identity().hash_code(); }
    void Trace(cppgc::Visitor *visitor) const override { NativeScalarCallable::Trace(visitor); fields_.Trace(visitor); }
private:
    const Fields fields_;
};

} // namespace lemo::catalyst
