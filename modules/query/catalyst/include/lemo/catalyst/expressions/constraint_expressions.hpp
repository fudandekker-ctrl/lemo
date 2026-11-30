/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// constraintExpressions.scala:24-30,66-69. No value normalization is performed here.
#pragma once
#include "lemo/catalyst/expressions/expression.hpp"

namespace lemo::catalyst {
class TaggingExpression : public UnaryExpression {
public:
    bool nullable() const override { return child()->nullable(); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
protected:
    TaggingExpression(execution::PlanningOwnerAccess &access, PreparedOrigin &&origin, UnaryLike<Expression>::PreparedChildren &&children) noexcept
        : UnaryExpression(access, std::move(origin), std::move(children)) {}
};

class KnownFloatingPointNormalized final : public TaggingExpression {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<KnownFloatingPointNormalized>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        Children pins{std::move(child)};
        auto children = UnaryLike<Expression>::prepare_children(access, pins);
        return {{std::move(origin), std::move(children)}, std::move(pins)};
    }
public:
    KnownFloatingPointNormalized(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TaggingExpression(access, std::move(args.origin), std::move(args.children)) {}
    std::string node_name() const override { return "KnownFloatingPointNormalized"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class KnownNotNull final : public TaggingExpression {
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<KnownNotNull>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children)};
    }
public:
    KnownNotNull(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : TaggingExpression(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable() const override { return false; }
    std::string node_name() const override { return "KnownNotNull"; }
    std::string arg_string(int32_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("KnownNotNull arity");
        auto access = CurrentAccess::get();
        return NodeFactory<KnownNotNull>::make(access, children[0]);
    }
};
} // namespace lemo::catalyst
