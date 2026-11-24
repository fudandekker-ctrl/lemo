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

namespace cspark::catalyst {
class IsNull final : public Predicate<UnaryExpression> {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<IsNull>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        Children pins{std::move(child)};
        auto children = UnaryLike<Expression>::prepare_children(access, pins);
        return {{std::move(origin), std::move(children)}, std::move(pins)};
    }
public:
    IsNull(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Predicate<UnaryExpression>(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable() const override { return false; }
    std::string sql() const override { return '(' + child()->sql() + " IS NULL)"; }
    std::string node_name() const override { return "IsNull"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if (children.size() != 1) throw std::invalid_argument("IsNull arity");
        return NodeFactory<IsNull>::make(access, children[0]);
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::NULL_CHECK}; }
};
class IsNotNull final : public Predicate<UnaryExpression> {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<IsNotNull>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        Children pins{std::move(child)};
        auto children = UnaryLike<Expression>::prepare_children(access, pins);
        return {{std::move(origin), std::move(children)}, std::move(pins)};
    }
public:
    IsNotNull(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Predicate<UnaryExpression>(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable() const override { return false; }
    std::string sql() const override { return '(' + child()->sql() + " IS NOT NULL)"; }
    std::string node_name() const override { return "IsNotNull"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        if (children.size() != 1) throw std::invalid_argument("IsNotNull arity");
        return NodeFactory<IsNotNull>::make(access, children[0]);
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::NULL_CHECK}; }
};
} // namespace cspark::catalyst
