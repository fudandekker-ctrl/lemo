#pragma once
#include "lemo/protocol/metrics.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/operator/logical_filter.hpp>
#include <memory>
namespace lemo {
// Planning-only subtype. It serializes as an ordinary TRUE filter;
// its exact path and typed source binding are frozen alongside the native plan.
class LogicalMetricsFilter final : public duckdb::LogicalFilter {
public:
    LogicalMetricsFilter(TaskMetricsBinding, duckdb::unique_ptr<duckdb::LogicalOperator>);
    const TaskMetricsBinding &metrics_binding() const { return binding_; }
private:
    TaskMetricsBinding binding_;
};
std::vector<NativeMetricsMarker> native_metrics_markers(duckdb::LogicalOperator &);
void validate_native_metrics_markers(duckdb::LogicalOperator &, const std::vector<NativeMetricsMarker> &);
// Before local optimization, restore the marked filters as native batch
// operators. They retain all metric inputs and preserve the business stream.
struct NativeTaskFragment;
void install_native_metrics(duckdb::Connection &, duckdb::unique_ptr<duckdb::LogicalOperator> &, const NativeTaskFragment &);
class NativeMetricsState final {
    friend class NativeMetricsAggregation;
    struct Impl;
    explicit NativeMetricsState(std::shared_ptr<Impl>);
    std::shared_ptr<Impl> impl_;
};
// Fixed-engine aggregation adapter shared by the driver accumulator and the
// Task-local native pipeline. No planning graph, scheduler or data codec owner.
class NativeMetricsAggregation final {
public:
    using Buffer = std::shared_ptr<NativeMetricsState>;
    using Row = std::shared_ptr<const duckdb::DataChunk>;
    NativeMetricsAggregation(MetricsAggregationDefinition, duckdb::shared_ptr<duckdb::DatabaseInstance>);
    ~NativeMetricsAggregation();
    const std::string &identity() const;
    Buffer create_buffer() const;
    Buffer copy_buffer(const Buffer &) const;
    void update(Buffer &, const duckdb::DataChunk &) const;
    void merge(Buffer &, const Buffer &) const;
    Row value(const Buffer &) const;
    Row export_state(const Buffer &) const;
    Buffer import_state(const duckdb::DataChunk &) const;
    Row read_state_file(const std::string &) const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo
