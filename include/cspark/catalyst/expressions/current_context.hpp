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
#include "cspark/catalyst/expressions/default_string_producing_expression.hpp"
#include "cspark/catalyst/expressions/function_alias.hpp"
namespace cspark::catalyst {
class CurrentDatabase final : public UnevaluableExpression<LeafExpression>, public DefaultStringProducingExpression {
    using Shape = UnevaluableExpression<LeafExpression>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<CurrentDatabase>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children)};
    }
public:
    CurrentDatabase(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::VARCHAR; }
    std::string node_name() const override { return "CurrentDatabase"; }
    std::string pretty_name() const override { return "current_schema"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CurrentDatabase is a leaf");
        auto access = execution::CurrentAccess::get(); return NodeFactory<CurrentDatabase>::make(access);
    }
};
class CurrentCatalog final : public UnevaluableExpression<LeafExpression>, public DefaultStringProducingExpression {
    using Shape = UnevaluableExpression<LeafExpression>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<CurrentCatalog>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children)};
    }
public:
    CurrentCatalog(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::VARCHAR; }
    std::string node_name() const override { return "CurrentCatalog"; }
    std::string pretty_name() const override { return "current_catalog"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CurrentCatalog is a leaf");
        auto access = execution::CurrentAccess::get(); return NodeFactory<CurrentCatalog>::make(access);
    }
};
class CurrentUser final : public UnevaluableExpression<LeafExpression>, public DefaultStringProducingExpression {
    using Shape = UnevaluableExpression<LeafExpression>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<CurrentUser>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children)};
    }
public:
    CurrentUser(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::VARCHAR; }
    std::string node_name() const override { return "CurrentUser"; }
    std::string pretty_name() const override { return get_tag_value(function_alias_tag).value_or("current_user"); }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CurrentUser is a leaf");
        auto access = execution::CurrentAccess::get(); return NodeFactory<CurrentUser>::make(access);
    }
};
} // namespace cspark::catalyst
