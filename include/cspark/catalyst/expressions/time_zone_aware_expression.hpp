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
#include "cspark/catalyst/expressions/expression.hpp"
namespace cspark::catalyst {
class TimeZoneAwareExpression {
public:
    virtual ~TimeZoneAwareExpression() = default;
    virtual const std::optional<std::string> &time_zone_id() const = 0;
    virtual Expression::Ptr with_time_zone(std::string) const = 0;
    const std::string &zone_id() const {
        if (!time_zone_id()) throw std::invalid_argument("time zone not resolved");
        return *time_zone_id();
    }
    std::string zone_id_for_type(const duckdb::LogicalType &type) const {
        return type.id() == duckdb::LogicalTypeId::TIMESTAMP ? "UTC" : zone_id();
    }
};
template<class Base> class TimeZoneAwareExpressionNode : public Base, public TimeZoneAwareExpression {
public:
    bool resolved() const override { return this->children_resolved() && this->check_input_data_types().is_success() && this->time_zone_id().has_value(); }
protected:
    using Base::Base;
    virtual std::vector<TreePattern> node_patterns_internal() const { return {}; }
    std::vector<TreePattern> node_patterns() const final {
        auto patterns=node_patterns_internal(); patterns.insert(patterns.begin(),TreePattern::TIME_ZONE_AWARE_EXPRESSION); return patterns;
    }
};
} // namespace cspark::catalyst
