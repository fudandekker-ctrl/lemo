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
#include "cspark/catalyst/expressions/time_zone_aware_expression.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/expressions/default_string_producing_expression.hpp"
namespace cspark::catalyst {
class CurrentTimestampLike : public FoldableUnevaluableExpression<LeafExpression> {
public:
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::TIMESTAMP_TZ; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    CurrentTimestampLike(PlanningOwnerAccess &access, PreparedOrigin &&origin, LeafLike<Expression>::PreparedChildren &&children) noexcept
        : FoldableUnevaluableExpression<LeafExpression>(access, std::move(origin), std::move(children)) {}
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class CurrentTimestamp final : public CurrentTimestampLike {
    using Shape = CurrentTimestampLike;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<CurrentTimestamp>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children)};
    }
public:
    CurrentTimestamp(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    std::string node_name() const override { return "CurrentTimestamp"; }
    std::string pretty_name() const override { return "current_timestamp"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CurrentTimestamp is a leaf");
        auto access = execution::CurrentAccess::get(); return NodeFactory<CurrentTimestamp>::make(access);
    }
};
class Now final : public CurrentTimestampLike {
    using Shape = CurrentTimestampLike;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<Now>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children)};
    }
public:
    Now(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    std::string node_name() const override { return "Now"; }
    std::string pretty_name() const override { return "now"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("Now is a leaf");
        auto access = execution::CurrentAccess::get(); return NodeFactory<Now>::make(access);
    }
};
class CurrentTimeZone final : public UnevaluableExpression<LeafExpression>, public DefaultStringProducingExpression {
    using Shape = UnevaluableExpression<LeafExpression>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<CurrentTimeZone>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children)};
    }
public:
    CurrentTimeZone(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::VARCHAR; }
    std::string node_name() const override { return "CurrentTimeZone"; }
    std::string pretty_name() const override { return "current_timezone"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CurrentTimeZone is a leaf");
        auto access = execution::CurrentAccess::get(); return NodeFactory<CurrentTimeZone>::make(access);
    }
};
class CurrentDate final : public TimeZoneAwareExpressionNode<FoldableUnevaluableExpression<LeafExpression>> {
    using Shape = TimeZoneAwareExpressionNode<FoldableUnevaluableExpression<LeafExpression>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; PlanningFields<std::optional<std::string>> fields; };
    friend struct NodeFactory<CurrentDate>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> zone = {}) {
        auto origin = capture_origin(); auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children), PlanningFields<std::optional<std::string>>(std::make_tuple(std::move(zone)))};
    }
public:
    CurrentDate(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DATE; }
    const std::optional<std::string> &time_zone_id() const override { return fields_.get<0>(); }
    Ptr with_time_zone(std::string zone) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<CurrentDate>::make(access, std::move(zone)); }
    std::string node_name() const override { return "CurrentDate"; }
    std::string pretty_name() const override { return "current_date"; }
    std::string arg_string(size_t) const override { return fields_.get<0>().value_or(""); }
    std::string code_arguments() const override { return fields_.get<0>() ? quote_json(*fields_.get<0>()) : "None"; }
    JsonFields json_fields() const override { return {{"timeZoneId",fields_.get<0>()?quote_json(*fields_.get<0>()):"null"}}; }
protected:
    std::vector<TreePattern> node_patterns_internal() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &e) const override { return fields_.get<0>()==static_cast<const CurrentDate&>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return fields_.get<0>()?std::hash<std::string>{}(*fields_.get<0>()):0; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CurrentDate is a leaf");
        auto access = execution::CurrentAccess::get(); return NodeFactory<CurrentDate>::make(access, fields_.get<0>());
    }
private:
    const PlanningFields<std::optional<std::string>> fields_;
};
class LocalTimestamp final : public TimeZoneAwareExpressionNode<FoldableUnevaluableExpression<LeafExpression>> {
    using Shape = TimeZoneAwareExpressionNode<FoldableUnevaluableExpression<LeafExpression>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; PlanningFields<std::optional<std::string>> fields; };
    friend struct NodeFactory<LocalTimestamp>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::optional<std::string> zone = {}) {
        auto origin = capture_origin(); auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children), PlanningFields<std::optional<std::string>>(std::make_tuple(std::move(zone)))};
    }
public:
    LocalTimestamp(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::TIMESTAMP; }
    const std::optional<std::string> &time_zone_id() const override { return fields_.get<0>(); }
    Ptr with_time_zone(std::string zone) const override { auto access = execution::CurrentAccess::get(); return NodeFactory<LocalTimestamp>::make(access, std::move(zone)); }
    std::string node_name() const override { return "LocalTimestamp"; }
    std::string pretty_name() const override { return "localtimestamp"; }
    std::string arg_string(size_t) const override { return fields_.get<0>().value_or(""); }
    std::string code_arguments() const override { return fields_.get<0>() ? quote_json(*fields_.get<0>()) : "None"; }
    JsonFields json_fields() const override { return {{"timeZoneId",fields_.get<0>()?quote_json(*fields_.get<0>()):"null"}}; }
protected:
    std::vector<TreePattern> node_patterns_internal() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &e) const override { return fields_.get<0>()==static_cast<const LocalTimestamp&>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return fields_.get<0>()?std::hash<std::string>{}(*fields_.get<0>()):0; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("LocalTimestamp is a leaf");
        auto access = execution::CurrentAccess::get(); return NodeFactory<LocalTimestamp>::make(access, fields_.get<0>());
    }
private:
    const PlanningFields<std::optional<std::string>> fields_;
};
} // namespace cspark::catalyst
