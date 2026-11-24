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
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/analysis/unresolved_seed.hpp"
namespace cspark::catalyst {
// C++ role + shape mixin keeps exactly one Expression base for seeded families.
class ExpressionWithRandomSeed {
public:
    virtual ~ExpressionWithRandomSeed() = default;
    virtual Expression::Ptr seed_expression() const = 0;
    virtual Expression::Ptr with_new_seed(int64_t) const = 0;
};
template<class Base> class RandomSeedExpression : public Base, public ExpressionWithRandomSeed {
public:
    using Base::Base;
protected:
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::EXPRESSION_WITH_RANDOM_SEED}; }
};
class RDG : public RandomSeedExpression<Expression> {
public:
    bool stateful() const override { return true; }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DOUBLE; }
protected:
    RDG(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : RandomSeedExpression<Expression>(access, std::move(origin)) {}
};
class NondeterministicUnaryRDG : public NondeterministicExpression<InputTypesExpression<UnaryLike<RDG>>> {
public:
    Ptr seed_expression() const override { return child(); }
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::INTEGER), NativeInputType::exact(duckdb::LogicalType::BIGINT)})};
    }
protected:
    NondeterministicUnaryRDG(PlanningOwnerAccess &access, PreparedOrigin &&origin, UnaryLike<RDG>::PreparedChildren &&children) noexcept
        : NondeterministicExpression(access, std::move(origin), std::move(children)) {}
};
class Rand final : public NondeterministicUnaryRDG {
    struct GCArgs { PreparedOrigin origin; UnaryLike<RDG>::PreparedChildren children; PlanningFields<bool> fields; };
    friend struct NodeFactory<Rand>;
    static GCArgs prepare(PlanningOwnerAccess &access) { return prepare(access, UnresolvedSeed::instance(), true); }
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr seed, bool hide_seed = false) {
        Children raw{std::move(seed)}; auto origin = capture_origin();
        auto children = UnaryLike<RDG>::prepare_children(access, std::move(raw));
        return {std::move(origin), std::move(children), PlanningFields<bool>(std::make_tuple(hide_seed))};
    }
public:
    Rand(PlanningOwnerAccess &access, GCArgs &&args) noexcept : NondeterministicUnaryRDG(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { NondeterministicUnaryRDG::Trace(visitor); fields_.Trace(visitor); }
    static PlanningBorrow<const Rand> from_seed(int64_t);
    bool hide_seed() const { return fields_.get<0>(); }
    Ptr with_new_seed(int64_t) const override;
    std::string node_name() const override { return "Rand"; }
    std::string pretty_name() const override { return "rand"; }
    std::string sql() const override { return "rand(" + (fields_.get<0>() ? std::string() : child()->sql()) + ')'; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code() + ',' + (fields_.get<0>() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"hideSeed", fields_.get<0>() ? "true" : "false"}}; }
protected:
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<Rand>::make(access, children.at(0), fields_.get<0>()); }
    bool same_parameters(const Expression &e) const override { return fields_.get<0>() == static_cast<const Rand &>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return fields_.get<0>(); }
private:
    const PlanningFields<bool> fields_;
};
class Randn final : public NondeterministicUnaryRDG {
    struct GCArgs { PreparedOrigin origin; UnaryLike<RDG>::PreparedChildren children; PlanningFields<bool> fields; };
    friend struct NodeFactory<Randn>;
    static GCArgs prepare(PlanningOwnerAccess &access) { return prepare(access, UnresolvedSeed::instance(), true); }
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr seed, bool hide_seed = false) {
        Children raw{std::move(seed)}; auto origin = capture_origin();
        auto children = UnaryLike<RDG>::prepare_children(access, std::move(raw));
        return {std::move(origin), std::move(children), PlanningFields<bool>(std::make_tuple(hide_seed))};
    }
public:
    Randn(PlanningOwnerAccess &access, GCArgs &&args) noexcept : NondeterministicUnaryRDG(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { NondeterministicUnaryRDG::Trace(visitor); fields_.Trace(visitor); }
    bool hide_seed() const { return fields_.get<0>(); }
    Ptr with_new_seed(int64_t) const override;
    std::string node_name() const override { return "Randn"; }
    std::string pretty_name() const override { return "randn"; }
    std::string sql() const override { return "randn(" + (fields_.get<0>() ? std::string() : child()->sql()) + ')'; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code() + ',' + (fields_.get<0>() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"hideSeed", fields_.get<0>() ? "true" : "false"}}; }
protected:
    Ptr copy_with_children(Children children) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<Randn>::make(access, children.at(0), fields_.get<0>()); }
    bool same_parameters(const Expression &e) const override { return fields_.get<0>() == static_cast<const Randn &>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return fields_.get<0>(); }
private:
    const PlanningFields<bool> fields_;
};
} // namespace cspark::catalyst
