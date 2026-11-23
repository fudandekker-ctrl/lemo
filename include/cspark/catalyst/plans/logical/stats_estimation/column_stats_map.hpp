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
#include "cspark/catalyst/plans/logical/statistics.hpp"
namespace cspark::catalyst {
// FilterEstimation.scala's original facts plus mutable per-estimation overlay.
class ColumnStatsMap {
public:
    explicit ColumnStatsMap(AttributeMap<ColumnStat> original) : original_(std::move(original)) {}
    bool contains(const Attribute &) const;
    std::optional<ColumnStat> get(const Attribute &) const;
    ColumnStat at(const Attribute &) const;
    bool has_count_stats(const Attribute &) const;
    bool has_distinct_count(const Attribute &) const;
    bool has_min_max_stats(const Attribute &) const;
    void update(AttributePtr, ColumnStat);
    AttributeMap<ColumnStat> output_column_stats(const BigInt &rows_before, const BigInt &rows_after) const;
private:
    const AttributeMap<ColumnStat> original_;
    std::unordered_map<ExprId, std::pair<AttributePtr, ColumnStat>, ExprIdHash> updated_;
};
} // namespace cspark::catalyst
