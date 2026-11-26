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
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include <boost/multiprecision/cpp_int.hpp>
#include <duckdb/common/types/value.hpp>
#include "lemo/catalyst/expressions/constant_evaluation.hpp"

namespace lemo::catalyst {
struct CatalogColumnStat;
// Planning cardinalities/byte estimates only, never a computational SQL type.
using BigInt = boost::multiprecision::cpp_int;
struct HistogramBin {
    double lo, hi;
    int64_t ndv;
    bool operator==(const HistogramBin &other) const { return lo == other.lo && hi == other.hi && ndv == other.ndv; }
};
struct Histogram {
    double height;
    std::vector<HistogramBin> bins;
    bool operator==(const Histogram &other) const { return height == other.height && bins == other.bins; }
    size_t hash_code() const;
};
struct ColumnStat {
    std::optional<BigInt> distinct_count;
    std::optional<duckdb::Value> min, max;
    std::optional<BigInt> null_count;
    std::optional<int64_t> avg_len, max_len;
    std::optional<Histogram> histogram;
    int version = 2; // Pinned CatalogColumnStat.VERSION.
    CatalogColumnStat to_catalog_column_stat(const std::string &, const duckdb::LogicalType &) const;
    bool has_count_stats() const { return distinct_count.has_value() && null_count.has_value(); }
    bool has_min_max_stats() const { return min.has_value() && max.has_value(); }
    bool has_len_stats() const { return avg_len.has_value() && max_len.has_value(); }
    ColumnStat update_count_stats(const BigInt &old_num_rows, const BigInt &new_num_rows,
        const ColumnStat *updated = nullptr) const;
    bool operator==(const ColumnStat &) const;
};
// Native metadata has no callback or graph field; Value qualification retains
// the native type domain rather than accepting unknown extension payloads.
template<> struct NativeQualification<BigInt> {
    static BigInt prepare(BigInt value) { return value; }
    static void validate(const BigInt &) {}
};
template<> struct NativeQualification<ColumnStat> {
    static ColumnStat prepare(ColumnStat value) {
        if (value.min) value.min = NativeQualification<duckdb::Value>::prepare(std::move(*value.min));
        if (value.max) value.max = NativeQualification<duckdb::Value>::prepare(std::move(*value.max));
        return value;
    }
    static void validate(const ColumnStat &value) {
        if (value.min) NativeQualification<duckdb::Value>::validate(*value.min);
        if (value.max) NativeQualification<duckdb::Value>::validate(*value.max);
    }
};
template<> struct FieldCodec<ColumnStat> {
    using Stored = QualifiedNative<ColumnStat>;
    static Stored store(PlanningOwnerAccess &, ColumnStat value) { return qualify_native(std::move(value)); }
};
template<> struct FieldRead<QualifiedNative<ColumnStat>> {
    using Local = ColumnStat;
    static Local read(PlanningOwnerAccess &, const QualifiedNative<ColumnStat> &value) { return value.get(); }
};
struct Statistics {
    BigInt size_in_bytes;
    std::optional<BigInt> row_count;
    AttributeMap<ColumnStat> attribute_stats;
    bool is_runtime = false;
    explicit Statistics(BigInt bytes, std::optional<BigInt> rows = {}, AttributeMap<ColumnStat> attributes = {}, bool runtime = false)
        : size_in_bytes(std::move(bytes)), row_count(std::move(rows)), attribute_stats(std::move(attributes)), is_runtime(runtime) {}
    static Statistics dummy();
    std::string simple_string() const;
    std::string to_string() const { return "Statistics(" + simple_string() + ')'; }
    bool operator==(const Statistics &) const;
};
class StatisticsStored {
    using Fields = PlanningFields<QualifiedNative<BigInt>, std::optional<QualifiedNative<BigInt>>,
        AttributeMapStored<ColumnStat>, bool>;
    friend struct FieldCodec<Statistics>;
    friend struct FieldRead<StatisticsStored>;
    explicit StatisticsStored(std::tuple<QualifiedNative<BigInt>, std::optional<QualifiedNative<BigInt>>,
        AttributeMapStored<ColumnStat>, bool> &&values) noexcept : fields_(std::move(values)) {}
public:
    StatisticsStored(StatisticsStored &&) noexcept = default;
    StatisticsStored(const StatisticsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<Fields>::pin_into(access, fields_); }
private:
    Fields fields_;
};
template<> struct PlanningFieldTraits<StatisticsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const StatisticsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const StatisticsStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<Statistics> {
    using Stored = StatisticsStored;
    static Stored store(PlanningOwnerAccess &access, Statistics value) {
        std::optional<QualifiedNative<BigInt>> rows;
        if (value.row_count) rows.emplace(qualify_native(std::move(*value.row_count)));
        auto attrs = FieldCodec<AttributeMap<ColumnStat>>::store(access, std::move(value.attribute_stats));
        return Stored({qualify_native(std::move(value.size_in_bytes)), std::move(rows), std::move(attrs), value.is_runtime});
    }
};
template<> struct FieldRead<StatisticsStored> {
    using Local = Statistics;
    static Local read(PlanningOwnerAccess &access, const StatisticsStored &value) {
        value.pin_into(access);
        const auto &rows = value.fields_.get<1>();
        return Statistics(value.fields_.get<0>().get(), rows ? std::optional<BigInt>(rows->get()) : std::nullopt,
            FieldRead<AttributeMapStored<ColumnStat>>::read(access, value.fields_.get<2>()), value.fields_.get<3>());
    }
};
class LogicalPlan;
struct StatisticsOptions;
class EstimationUtils {
public:
    struct OverlappedRange {
        double lo, hi, left_ndv, right_ndv, left_num_rows, right_num_rows;
        bool operator==(const OverlappedRange &other) const {
            return lo == other.lo && hi == other.hi && left_ndv == other.left_ndv && right_ndv == other.right_ndv &&
                left_num_rows == other.left_num_rows && right_num_rows == other.right_num_rows;
        }
    };
    static double num_bins_holding_range(double upper, bool upper_inclusive, double lower, bool lower_inclusive,
        const std::vector<HistogramBin> &);
    static std::pair<HistogramBin, double> trim_bin(const HistogramBin &, double height, double lower, double upper);
    static std::vector<OverlappedRange> get_overlapped_ranges(const Histogram &left, const Histogram &right,
        double lower, double upper);
    static double to_double(const duckdb::Value &, const duckdb::LogicalType &);
    static duckdb::Value from_double(double, const duckdb::LogicalType &);
    static bool row_counts_exist(const std::vector<PlanningBorrow<const LogicalPlan>> &, const StatisticsOptions &);
    static AttributeMap<ColumnStat>::Entries get_alias_stats(const Expression::Children &,
        const AttributeMap<ColumnStat> &, const BigInt &rows, const ConstantEvaluator & = {});
    // Language/backend adaptation of ceil(BigDecimal(count) * Double ratio).
    // The ratio uses native DuckDB decimal text; counts never pass through Double.
    static BigInt ceil_count_product(const BigInt &count, double ratio);
    static double decimal_ratio_to_double(const BigInt &numerator, const BigInt &denominator);
    static BigInt ceil_count_ratio(const BigInt &numerator, const BigInt &denominator);
    // Scala BigDecimal(0)'s fixed 34-digit HALF_EVEN context for statistics.
    // Metadata only: this is not a computational SQL decimal type.
    class DecimalSum {
    public:
        void add(double value);
        BigInt ceil() const;
    private:
        BigInt coefficient_ = 0;
        int scale_ = 0;
    };
    static ColumnStat null_column_stat(const duckdb::LogicalType &, const BigInt &rows);

    static BigInt get_output_size(const std::vector<AttributePtr> &, const BigInt &rows,
        const AttributeMap<ColumnStat> &attribute_stats = {});
    static BigInt get_size_per_row(const std::vector<AttributePtr> &,
        const AttributeMap<ColumnStat> &attribute_stats = {});
    static std::optional<BigInt> update_stat(const BigInt &old_num_rows, const BigInt &new_num_rows,
        const std::optional<BigInt> &old_stat, const std::optional<BigInt> &updated_stat);
    static AttributeMap<ColumnStat> get_output_map(const AttributeMap<ColumnStat> &input,
        const std::vector<AttributePtr> &output);
};
} // namespace lemo::catalyst
