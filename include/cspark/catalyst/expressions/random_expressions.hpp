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
};
class NondeterministicUnaryRDG : public NondeterministicExpression<InputTypesExpression<UnaryLike<RDG>>> {
public:
    Ptr seed_expression() const override { return child(); }
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::INTEGER), NativeInputType::exact(duckdb::LogicalType::BIGINT)})};
    }
protected:
    explicit NondeterministicUnaryRDG(Ptr seed)
        : NondeterministicExpression(Children{std::move(seed)}) {}
};
class Rand final : public NondeterministicUnaryRDG {
public:
    Rand();
    explicit Rand(Ptr seed, bool hide_seed = false) : NondeterministicUnaryRDG(std::move(seed)), hide_seed_(hide_seed) {}
    static std::shared_ptr<const Rand> from_seed(int64_t);
    bool hide_seed() const { return hide_seed_; }
    Ptr with_new_seed(int64_t) const override;
    std::string node_name() const override { return "Rand"; }
    std::string pretty_name() const override { return "rand"; }
    std::string sql() const override { return "rand(" + (hide_seed_ ? std::string() : child()->sql()) + ')'; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code() + ',' + (hide_seed_ ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"hideSeed", hide_seed_ ? "true" : "false"}}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Rand>(children.at(0), hide_seed_); }
    bool same_parameters(const Expression &e) const override { return hide_seed_ == static_cast<const Rand &>(e).hide_seed_; }
    size_t parameter_hash() const override { return hide_seed_; }
private:
    const bool hide_seed_;
};
class Randn final : public NondeterministicUnaryRDG {
public:
    Randn();
    explicit Randn(Ptr seed, bool hide_seed = false) : NondeterministicUnaryRDG(std::move(seed)), hide_seed_(hide_seed) {}
    bool hide_seed() const { return hide_seed_; }
    Ptr with_new_seed(int64_t) const override;
    std::string node_name() const override { return "Randn"; }
    std::string pretty_name() const override { return "randn"; }
    std::string sql() const override { return "randn(" + (hide_seed_ ? std::string() : child()->sql()) + ')'; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code() + ',' + (hide_seed_ ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"hideSeed", hide_seed_ ? "true" : "false"}}; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Randn>(children.at(0), hide_seed_); }
    bool same_parameters(const Expression &e) const override { return hide_seed_ == static_cast<const Randn &>(e).hide_seed_; }
    size_t parameter_hash() const override { return hide_seed_; }
private:
    const bool hide_seed_;
};
} // namespace cspark::catalyst
