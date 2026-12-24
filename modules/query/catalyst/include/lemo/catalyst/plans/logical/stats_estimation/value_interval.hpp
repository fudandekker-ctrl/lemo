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
#include "lemo/catalyst/plans/logical/statistics.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
namespace lemo::catalyst {
class ValueInterval {
public:
    using Ptr = std::shared_ptr<const ValueInterval>;
    using Bounds = std::pair<std::optional<duckdb::Value>, std::optional<duckdb::Value>>;
    virtual ~ValueInterval() = default;
    virtual bool contains(const Literal &) const = 0;
    static Ptr create(const std::optional<duckdb::Value> &min, const std::optional<duckdb::Value> &max,
        const duckdb::LogicalType &);
    static Ptr for_estimation(const ColumnStat &column, const duckdb::LogicalType &type);
    static bool is_intersected(const ValueInterval &, const ValueInterval &);
    static Bounds intersect(const ValueInterval &, const ValueInterval &, const duckdb::LogicalType &);
};
class NumericValueInterval : public ValueInterval {
public:
    NumericValueInterval(double min, double max) : min_(min), max_(max) {}
    double min() const { return min_; }
    double max() const { return max_; }
    bool contains(const Literal &) const override;
private:
    const double min_, max_;
};
class DefaultValueInterval : public ValueInterval {
public:
    bool contains(const Literal &) const override { return true; }
};
class NullValueInterval : public ValueInterval {
public:
    bool contains(const Literal &) const override { return false; }
};
} // namespace lemo::catalyst
