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
#include <cstdint>
#include <optional>
#include <map>
#include <string>
#include <vector>
#include "lemo/catalyst/expressions/planning_native_values.hpp"

namespace lemo::catalyst {
// ColumnStatistics/Histogram/HistogramBin.java: immutable provider snapshots.
// Endpoints retain the native computation type, not a JVM Object conversion.
struct ScanHistogramBin { double lo, hi; int64_t ndv; };
struct ScanHistogram { double height; std::vector<ScanHistogramBin> bins; };
struct ScanColumnStatistics {
    std::optional<int64_t> distinct_count;
    std::optional<duckdb::Value> min, max;
    std::optional<int64_t> null_count, avg_len, max_len;
    std::optional<ScanHistogram> histogram;
};
// Statistics.java: independent OptionalLong facts for this exact Scan. A key
// snapshots NamedReference.fieldNames, keeping literal dots and nested paths
// distinct without retaining a provider graph or parsing a displayed name.
struct ScanStatistics {
    std::optional<int64_t> size_in_bytes;
    std::optional<int64_t> num_rows;
    std::map<std::vector<std::string>, ScanColumnStatistics> column_stats;
};
template<> struct NativeQualification<ScanColumnStatistics> {
    static ScanColumnStatistics prepare(ScanColumnStatistics value) {
        if (value.min) value.min = NativeQualification<duckdb::Value>::prepare(std::move(*value.min));
        if (value.max) value.max = NativeQualification<duckdb::Value>::prepare(std::move(*value.max));
        return value;
    }
    static void validate(const ScanColumnStatistics &value) {
        if (value.min) NativeQualification<duckdb::Value>::validate(*value.min);
        if (value.max) NativeQualification<duckdb::Value>::validate(*value.max);
    }
};
} // namespace lemo::catalyst
