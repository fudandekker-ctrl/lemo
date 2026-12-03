// C++ adaptation of Apache Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#include "lemo/execution/metric/sql_metrics.hpp"
#include "lemo/execution/aggregating_accumulator.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include <cmath>
#include <limits>
namespace lemo::execution::metric {
SQLMetric::Ptr SQLMetrics::create_v2_custom_metric(SparkContext &, const catalyst::connector::CustomMetric &) {
    throw std::logic_error("SQLMetrics.createV2CustomMetric is not implemented (definition-only translation; JVM class-name/plugin adapter unavailable)");
}

namespace {
int64_t source_long(uint64_t value) {
    return value <= uint64_t(std::numeric_limits<int64_t>::max()) ? int64_t(value) : -int64_t(~value)-1;
}
SQLMetric::Ptr registered_metric(SparkContext &context, const std::string &name,
        const std::string &type, int64_t init) {
    auto metric = SQLMetric::create_native(type, init);
    metric->register_accumulator(context, name, false);
    return metric;
}
int64_t execution_number(const std::string &value) {
    // java.lang.Long.parseLong: optional sign, ASCII digits, no whitespace/trailing text.
    size_t start = !value.empty() && (value.front() == '-' || value.front() == '+') ? 1 : 0;
    if (start == value.size()) throw std::invalid_argument("invalid SQL execution ID");
    for (size_t i=start; i<value.size(); ++i)
        if (value[i] < '0' || value[i] > '9') throw std::invalid_argument("invalid SQL execution ID");
    size_t end = 0;
    auto result = std::stoll(value, &end);
    if (end != value.size()) throw std::invalid_argument("invalid SQL execution ID");
    return result;
}
}
SQLMetric::SQLMetric(std::string type, int64_t init)
    : metric_type_(std::move(type)), init_value_(init), raw_value_(uint64_t(init)) {
    if (init > 0) throw std::invalid_argument("SQLMetric initial value must be non-positive");
}
SQLMetric::Ptr SQLMetric::create_native(std::string type, int64_t init) {
    auto result = std::make_shared<SQLMetric>(std::move(type), init);
    result->sealed_owner_ = result; return result;
}
SQLMetric::Ptr SQLMetric::sealed_handle() const {
    auto original = sealed_owner_.lock();
    if (!original || original.get() != this) throw std::invalid_argument("SQLMetric lacks canonical native factory provenance");
    return original;
}
bool SQLMetric::is_zero() const { return raw_value_ == uint64_t(init_value_); }
util::AccumulatorV2<int64_t,int64_t>::Ptr SQLMetric::copy() const {
    auto result = create_native(metric_type_, init_value_);
    result->raw_value_ = raw_value_; result->native_row_count_ = native_row_count_; return result;
}
void SQLMetric::reset() { raw_value_ = uint64_t(init_value_); }
void SQLMetric::add(int64_t value) noexcept {
    if (value >= 0) { if (is_zero()) raw_value_ = 0; raw_value_ += uint64_t(value); }
}
void SQLMetric::merge(const util::AccumulatorV2<int64_t,int64_t> &other) {
    const auto *metric = dynamic_cast<const SQLMetric *>(&other);
    if (!metric) throw std::invalid_argument("Cannot merge SQLMetric with another accumulator class");
    if (!metric->is_zero()) { if (is_zero()) raw_value_ = 0; raw_value_ += uint64_t(metric->value()); }
}
int64_t SQLMetric::value() const { return is_zero() ? 0 : source_long(raw_value_); }
void SQLMetric::set(int64_t value) { if (value >= 0) raw_value_ = uint64_t(value); }
void SQLMetric::set(double value) { if (value >= 0) SQLMetrics::set_double_for_average_metrics(*this, value); }
scheduler::AccumulableInfo SQLMetric::to_info(std::optional<std::any> update, std::optional<std::any> value) const {
    return {id(), name(), std::move(update), std::move(value), true, true, util::AccumulatorContext::sql_accum_identifier};
}
scheduler::AccumulableInfo SQLMetric::to_info_update() const {
    return {id(), name(), std::any(source_long(raw_value_)), {}, true, true, util::AccumulatorContext::sql_accum_identifier};
}
void SQLMetric::bind_native_row_count(MetricsAggregateKernelAttachment kernel) {
    (void)sealed_handle();
    if (metric_type_ != "sum" || init_value_ != 0 || !is_registered() || !is_at_driver_side())
        throw std::invalid_argument("native row count requires its registered driver sum SQLMetric");
    if (native_row_count_ && native_row_count_->identity() != kernel.get()->identity())
        throw std::invalid_argument("native SQLMetric row-count definition changed");
    if (!native_row_count_) native_row_count_ = kernel.get();
}
const std::string &SQLMetric::native_row_count_identity() const {
    if (!native_row_count_) throw std::logic_error("SQLMetric has no native row-count binding");
    return native_row_count_->identity();
}
std::shared_ptr<const duckdb::DataChunk> SQLMetric::read_native_row_count_state(const std::string &path) const {
    (void)native_row_count_identity(); return native_row_count_->read_state_file(path);
}
int64_t SQLMetric::decode_native_row_count(const duckdb::DataChunk &state) const {
    (void)native_row_count_identity();
    auto buffer = native_row_count_->import_state(state);
    auto value = native_row_count_->value(buffer);
    if (!value || value->ColumnCount() != 1 || value->size() != 1 ||
            value->data[0].GetType() != duckdb::LogicalType::BIGINT)
        throw std::invalid_argument("native SQLMetric state is not one BIGINT row count");
    const auto count = value->GetValue(0, 0);
    if (count.IsNull() || count.GetValue<int64_t>() < 0)
        throw std::invalid_argument("native SQLMetric row count must be nonnegative and non-NULL");
    return count.GetValue<int64_t>();
}
std::vector<int64_t> SQLMetric::prepare_native_row_counts(const std::string &definition,
        const std::vector<std::shared_ptr<const duckdb::DataChunk>> &states) const {
    if (definition != native_row_count_identity())
        throw std::invalid_argument("native SQLMetric receipt definition mismatch");
    std::vector<int64_t> counts; counts.reserve(states.size());
    for (const auto &state : states) if (state) counts.push_back(decode_native_row_count(*state));
    return counts;
}
util::AccumulatorV2Node::Ptr SQLMetric::native_metric_update(const std::string &definition,
        const std::shared_ptr<const NativeMetricsStateData> &state) const {
    if (definition != native_row_count_identity())
        throw std::invalid_argument("native Task SQLMetric definition mismatch");
    auto update = create_native(metric_type_, init_value_);
    update->set_metadata(metadata()); update->mark_native_executor_update();
    if (state) update->add(decode_native_row_count(state->batch()));
    return update;
}
SQLMetricMapLease SQLMetricMapLease::acquire(const SQLMetricMap &metrics) {
    SQLMetricMap sealed;
    for (const auto &item : metrics) {
        if (!item.second) throw std::invalid_argument("null SQLMetric in metric map");
        sealed.emplace(item.first,item.second->sealed_handle());
    }
    SQLMetricMapLease lease(std::move(sealed)); lease.validate(); return lease;
}
void SQLMetricMapLease::validate() const {
    for (const auto &item : metrics_) {
        if (!item.second) throw std::invalid_argument("null SQLMetric in metric map");
        auto original=item.second->sealed_handle();
        if (original.owner_before(item.second) || item.second.owner_before(original))
            throw std::invalid_argument("SQLMetric map retains a foreign control block");
    }
}
SQLMetric::Ptr SQLMetrics::create_metric(SparkContext &c, const std::string &n) { return registered_metric(c,n,"sum",0); }
SQLMetric::Ptr SQLMetrics::create_size_metric(SparkContext &c, const std::string &n, int64_t init) { return registered_metric(c,n,"size",init); }
SQLMetric::Ptr SQLMetrics::create_timing_metric(SparkContext &c, const std::string &n, int64_t init) { return registered_metric(c,n,"timing",init); }
SQLMetric::Ptr SQLMetrics::create_nano_timing_metric(SparkContext &c, const std::string &n, int64_t init) { return registered_metric(c,n,"nsTiming",init); }
SQLMetric::Ptr SQLMetrics::create_average_metric(SparkContext &c, const std::string &n) { return registered_metric(c,n,"average",0); }
void SQLMetrics::set_double_for_average_metrics(SQLMetric &metric, double value) {
    if (metric.metric_type() != "average") throw std::invalid_argument("double value requires average SQLMetric");
    const auto scaled = value * 10;
    // JVM Double.toLong saturates infinities and out-of-range finite values.
    const auto integer = std::isnan(scaled) ? int64_t(0) :
        scaled >= double(std::numeric_limits<int64_t>::max()) ? std::numeric_limits<int64_t>::max() :
        scaled <= double(std::numeric_limits<int64_t>::min()) ? std::numeric_limits<int64_t>::min() : int64_t(scaled);
    metric.set(integer);
}
void SQLMetrics::post_driver_metrics_updated_by_value(SparkContext &context, const std::optional<std::string> &execution,
        const std::vector<std::pair<int64_t,int64_t>> &updates) {
    if (!execution) return;
    auto bus = context.listener_bus();
    if (!bus) throw std::logic_error("SQL metrics require the actual Context listener bus");
    bus->post(std::make_shared<ui::SparkListenerDriverAccumUpdates>(execution_number(*execution), updates));
}
void SQLMetrics::post_driver_metric_updates(SparkContext &context, const std::optional<std::string> &execution,
        const SQLMetricMap &metrics) {
    if (!execution) return;
    std::vector<std::pair<int64_t,int64_t>> updates;
    for (const auto &item : metrics) {
        if (!item.second) throw std::invalid_argument("null driver SQLMetric");
        updates.emplace_back(item.second->id(), item.second->value());
    }
    post_driver_metrics_updated_by_value(context, execution, updates);
}
void SQLMetrics::post_driver_metric_updates(SparkContext &context, const std::optional<std::string> &execution,
        const std::vector<SQLMetric::Ptr> &metrics) {
    if (!execution) return;
    std::vector<std::pair<int64_t,int64_t>> updates;
    for (const auto &metric : metrics) {
        if (!metric) throw std::invalid_argument("null driver SQLMetric");
        updates.emplace_back(metric->id(), metric->value());
    }
    post_driver_metrics_updated_by_value(context, execution, updates);
}
}
