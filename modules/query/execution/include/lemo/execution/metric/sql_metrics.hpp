// C++ adaptation of Apache Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/rdd/accumulator.hpp"
#include "lemo/rdd/spark_listener.hpp"
#include "lemo/catalyst/trees/planning_native.hpp"
#include <map>
namespace lemo::catalyst::connector { class CustomMetric; }
namespace lemo::execution { class MetricsAggregateKernel; class MetricsAggregateKernelAttachment; }
namespace lemo::execution::ui {
// SQLListener.scala:94-96. Observation snapshot on the existing listener bus.
class SparkListenerDriverAccumUpdates final : public scheduler::SparkListenerEvent {
public:
    SparkListenerDriverAccumUpdates(int64_t execution, std::vector<std::pair<int64_t,int64_t>> updates)
        : execution_id(execution), accum_updates(std::move(updates)) {}
    const int64_t execution_id;
    const std::vector<std::pair<int64_t,int64_t>> accum_updates;
};
}
namespace lemo::execution::metric {
// No planning pointers, callbacks or roots are retained by this final native accumulator.
class SQLMetric final : public util::AccumulatorV2<int64_t,int64_t> {
public:
    using Ptr = std::shared_ptr<SQLMetric>;
    explicit SQLMetric(std::string metric_type, int64_t init_value = 0);
    // Canonical native control block: caller alias/deleter wrappers are never retained by plans.
    static Ptr create_native(std::string metric_type, int64_t init_value = 0);
    Ptr sealed_handle() const;
    const std::string &metric_type() const { return metric_type_; }
    bool is_zero() const override;
    util::AccumulatorV2<int64_t,int64_t>::Ptr copy() const override;
    void reset() override;
    void add(int64_t) noexcept override;
    void merge(const util::AccumulatorV2<int64_t,int64_t> &) override;
    int64_t value() const override;
    void set(int64_t);
    void set(int32_t value) { set(int64_t(value)); }
    SQLMetric &operator+=(int64_t value) { add(value); return *this; }
    void set(double);
    scheduler::AccumulableInfo to_info(std::optional<std::any>, std::optional<std::any>) const override;
    scheduler::AccumulableInfo to_info_update() const override;
    // Immutable native COUNT state decoder; the registered SQLMetric remains
    // the sole numeric value. Task/Attempt selection belongs to completion.
    void bind_native_row_count(MetricsAggregateKernelAttachment);
    const std::string &native_row_count_identity() const;
    std::shared_ptr<const duckdb::DataChunk> read_native_row_count_state(const std::string &) const;
    std::vector<int64_t> prepare_native_row_counts(const std::string &,
        const std::vector<std::shared_ptr<const duckdb::DataChunk>> &) const;
    util::AccumulatorV2Node::Ptr native_metric_update(const std::string &,
        const std::shared_ptr<const NativeMetricsStateData> &) const override;
private:
    int64_t decode_native_row_count(const duckdb::DataChunk &) const;
    const std::string metric_type_;
    const int64_t init_value_;
    uint64_t raw_value_;
    std::weak_ptr<SQLMetric> sealed_owner_;
    std::shared_ptr<const MetricsAggregateKernel> native_row_count_;
};
using SQLMetricMap = std::map<std::string,SQLMetric::Ptr>;
// Rebuild the map and strip caller shared_ptr control blocks through sealed_handle().
// The canonical factory metric (and its AccumulatorContext identity) remains unchanged.
class SQLMetricMapLease final {
public:
    static SQLMetricMapLease acquire(const SQLMetricMap &);
    const SQLMetricMap &get() const { return metrics_; }
    void validate() const;
private:
    explicit SQLMetricMapLease(SQLMetricMap metrics) : metrics_(std::move(metrics)) {}
    SQLMetricMap metrics_;
};
class SQLMetrics final {
public:
    // Definition-only until the CustomMetrics JVM type-name/plugin adapter exists.
    static SQLMetric::Ptr create_v2_custom_metric(SparkContext &, const catalyst::connector::CustomMetric &);
    static SQLMetric::Ptr create_metric(SparkContext &, const std::string &);
    static SQLMetric::Ptr create_size_metric(SparkContext &, const std::string &, int64_t init = -1);
    static SQLMetric::Ptr create_timing_metric(SparkContext &, const std::string &, int64_t init = -1);
    static SQLMetric::Ptr create_nano_timing_metric(SparkContext &, const std::string &, int64_t init = -1);
    static SQLMetric::Ptr create_average_metric(SparkContext &, const std::string &);
    static void set_double_for_average_metrics(SQLMetric &, double);
    static void post_driver_metrics_updated_by_value(SparkContext &, const std::optional<std::string> &,
        const std::vector<std::pair<int64_t,int64_t>> &);
    static void post_driver_metric_updates(SparkContext &, const std::optional<std::string> &, const SQLMetricMap &);
    static void post_driver_metric_updates(SparkContext &, const std::optional<std::string> &,
        const std::vector<SQLMetric::Ptr> &);
    // CustomMetric type-name/plugin loading and metric presentation belong to their source modules.
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<execution::metric::SQLMetricMapLease> {
    static execution::metric::SQLMetricMapLease prepare(execution::metric::SQLMetricMapLease lease) {
        lease.validate(); return lease;
    }
    static void validate(const execution::metric::SQLMetricMapLease &lease) { lease.validate(); }
};
}
