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
#include "cspark/catalyst/plans/logical/stats_estimation/union_estimation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::catalyst {
namespace {
using Columns = std::vector<LogicalPlan::Attributes>;
bool type_supported(const duckdb::LogicalType &type) {
    using Id = duckdb::LogicalTypeId;
    // Source's numerical/date/timestamp/ANSI-interval family, expressed in
    // native types. Strings/Boolean/collections are not silently added.
    switch (type.id()) {
    case Id::TINYINT: case Id::SMALLINT: case Id::INTEGER: case Id::BIGINT:
    case Id::UTINYINT: case Id::USMALLINT: case Id::UINTEGER: case Id::UBIGINT:
    case Id::HUGEINT: case Id::UHUGEINT: case Id::FLOAT: case Id::DOUBLE:
    case Id::DECIMAL: case Id::DATE: case Id::TIMESTAMP: case Id::TIMESTAMP_SEC:
    case Id::TIMESTAMP_MS: case Id::TIMESTAMP_NS: case Id::TIMESTAMP_TZ:
    case Id::TIMESTAMP_TZ_NS: case Id::INTERVAL: return true;
    default: return false;
    }
}
Columns transposed_outputs(const Union &plan) {
    std::vector<LogicalPlan::Attributes> outputs;
    for (const auto &child : plan.children()) outputs.push_back(child->output());
    Columns columns;
    if (outputs.empty()) return columns;
    columns.resize(outputs.front().size());
    for (const auto &output : outputs) {
        if (output.size() != columns.size()) throw std::invalid_argument("UnionEstimation requires position-aligned outputs");
        for (size_t i = 0; i < output.size(); ++i) columns[i].push_back(output[i]);
    }
    return columns;
}

bool native_less_than(const duckdb::Value &left, const duckdb::Value &right, const duckdb::LogicalType &type) {
    // ValueOperations otherwise force-casts differing types. Planning facts
    // must already be bound; statistics are not a second coercion boundary.
    if (!left.type().EqualsIncludingCollation(type) || !right.type().EqualsIncludingCollation(type))
        throw std::invalid_argument("UnionEstimation bound value type differs from its native output type");
    return left < right;
}
AttributeMap<ColumnStat>::Entries min_max_stats(const Union &plan, const StatisticsOptions &options) {
    const auto output = plan.output();
    const auto columns = transposed_outputs(plan);
    std::vector<size_t> eligible;
    // Source filters every column first, then computes every selected column.
    for (size_t position = 0; position < columns.size(); ++position) {
        if (!type_supported(output.at(position)->data_type())) continue;
        bool complete = true;
        for (size_t child = 0; child < columns[position].size(); ++child) {
            const auto stats = plan.children()[child]->stats(options).attribute_stats;
            const auto column = stats.get(*columns[position][child]);
            if (!column || !column->has_min_max_stats()) { complete = false; break; }
        }
        if (complete) eligible.push_back(position);
    }
    AttributeMap<ColumnStat>::Entries result;
    for (const auto position : eligible) {
        const auto type = output[position]->data_type();
        std::optional<duckdb::Value> min, max;
        for (size_t child = 0; child < columns[position].size(); ++child) {
            const auto stats = plan.children()[child]->stats(options).attribute_stats;
            const auto column = stats.get(*columns[position][child]).value();
            if (!min || native_less_than(column.min.value(), *min, type)) min = column.min;
            if (!max || native_less_than(*max, column.max.value(), type)) max = column.max;
        }
        ColumnStat column;
        column.min = std::move(min); column.max = std::move(max);
        result.emplace_back(output[position], std::move(column));
    }
    return result;
}
AttributeMap<ColumnStat>::Entries null_count_stats(const Union &plan, const StatisticsOptions &options) {
    const auto output = plan.output();
    const auto columns = transposed_outputs(plan);
    std::vector<size_t> eligible;
    for (size_t position = 0; position < columns.size(); ++position) {
        bool complete = true;
        for (size_t child = 0; child < columns[position].size(); ++child) {
            const auto stats = plan.children()[child]->stats(options).attribute_stats;
            const auto column = stats.get(*columns[position][child]);
            if (!column || !column->null_count) { complete = false; break; }
        }
        if (complete) eligible.push_back(position);
    }
    AttributeMap<ColumnStat>::Entries result;
    for (const auto position : eligible) {
        const auto first = plan.children().front()->stats(options).attribute_stats.get(*columns[position].front()).value();
        BigInt nulls = first.null_count.value();
        for (size_t child = 1; child < columns[position].size(); ++child) {
            const auto column = plan.children()[child]->stats(options).attribute_stats.get(*columns[position][child]).value();
            nulls += column.null_count.value();
        }
        ColumnStat column; column.null_count = std::move(nulls);
        result.emplace_back(output[position], std::move(column));
    }
    return result;
}
}
std::optional<Statistics> UnionEstimation::estimate(const Union &plan, const StatisticsOptions &options) {
    BigInt bytes = 0;
    for (const auto &child : plan.children()) bytes += child->stats(options).size_in_bytes;
    std::optional<BigInt> rows;
    if (EstimationUtils::row_counts_exist(plan.children().to_vector(), options)) {
        rows = 0;
        for (const auto &child : plan.children()) *rows += child->stats(options).row_count.value();
    }
    auto min_max = min_max_stats(plan, options);
    const auto null_counts = null_count_stats(plan, options);
    const AttributeMap<ColumnStat> base(min_max);
    for (const auto &entry : null_counts) {
        if (auto column = base.get(*entry.first)) {
            column->null_count = entry.second.null_count;
            min_max.emplace_back(entry.first, std::move(*column));
        } else min_max.push_back(entry);
    }
    return Statistics(std::move(bytes), std::move(rows), AttributeMap<ColumnStat>(std::move(min_max)));
}
} // namespace cspark::catalyst
