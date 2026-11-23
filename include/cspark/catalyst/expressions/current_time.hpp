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
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
class CurrentTimestamp final : public CurrentTimestampLike {
public:
    std::string node_name() const override { return "CurrentTimestamp"; }
    std::string pretty_name() const override { return "current_timestamp"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CurrentTimestamp is a leaf");
        return std::make_shared<CurrentTimestamp>();
    }
};
class Now final : public CurrentTimestampLike {
public:
    std::string node_name() const override { return "Now"; }
    std::string pretty_name() const override { return "now"; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("Now is a leaf");
        return std::make_shared<Now>();
    }
};
class CurrentTimeZone final : public UnevaluableExpression<LeafExpression>, public DefaultStringProducingExpression {
public:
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
        return std::make_shared<CurrentTimeZone>();
    }
};
class CurrentDate final : public TimeZoneAwareExpressionNode<FoldableUnevaluableExpression<LeafExpression>> {
public:
    explicit CurrentDate(std::optional<std::string> zone={}) : zone_(std::move(zone)) {}
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DATE; }
    const std::optional<std::string> &time_zone_id() const override { return zone_; }
    Ptr with_time_zone(std::string zone) const override { return std::make_shared<CurrentDate>(std::move(zone)); }
    std::string node_name() const override { return "CurrentDate"; }
    std::string pretty_name() const override { return "current_date"; }
    std::string arg_string(size_t) const override { return zone_.value_or(""); }
    std::string code_arguments() const override { return zone_ ? quote_json(*zone_) : "None"; }
    JsonFields json_fields() const override { return {{"timeZoneId",zone_?quote_json(*zone_):"null"}}; }
protected:
    std::vector<TreePattern> node_patterns_internal() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &e) const override { return zone_==static_cast<const CurrentDate&>(e).zone_; }
    size_t parameter_hash() const override { return zone_?std::hash<std::string>{}(*zone_):0; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CurrentDate is a leaf");
        return std::make_shared<CurrentDate>(zone_);
    }
private:
    const std::optional<std::string> zone_;
};
class LocalTimestamp final : public TimeZoneAwareExpressionNode<FoldableUnevaluableExpression<LeafExpression>> {
public:
    explicit LocalTimestamp(std::optional<std::string> zone={}) : zone_(std::move(zone)) {}
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::TIMESTAMP; }
    const std::optional<std::string> &time_zone_id() const override { return zone_; }
    Ptr with_time_zone(std::string zone) const override { return std::make_shared<LocalTimestamp>(std::move(zone)); }
    std::string node_name() const override { return "LocalTimestamp"; }
    std::string pretty_name() const override { return "localtimestamp"; }
    std::string arg_string(size_t) const override { return zone_.value_or(""); }
    std::string code_arguments() const override { return zone_ ? quote_json(*zone_) : "None"; }
    JsonFields json_fields() const override { return {{"timeZoneId",zone_?quote_json(*zone_):"null"}}; }
protected:
    std::vector<TreePattern> node_patterns_internal() const final { return {TreePattern::CURRENT_LIKE}; }
    bool same_parameters(const Expression &e) const override { return zone_==static_cast<const LocalTimestamp&>(e).zone_; }
    size_t parameter_hash() const override { return zone_?std::hash<std::string>{}(*zone_):0; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("LocalTimestamp is a leaf");
        return std::make_shared<LocalTimestamp>(zone_);
    }
private:
    const std::optional<std::string> zone_;
};
} // namespace cspark::catalyst
