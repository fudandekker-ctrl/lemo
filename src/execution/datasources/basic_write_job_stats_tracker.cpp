// C++ adaptation of Apache Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#include "lemo/execution/datasources/basic_write_job_stats_tracker.hpp"
#include "lemo/execution/sql_execution.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include <limits>
#include <algorithm>
namespace lemo::execution::datasources {
namespace {
int64_t source_long(uint64_t n) {
    return n <= uint64_t(std::numeric_limits<int64_t>::max()) ? int64_t(n) : -int64_t(~n)-1;
}
int32_t source_int(uint32_t n) {
    return n <= uint32_t(std::numeric_limits<int32_t>::max()) ? int32_t(n) : -int32_t(~n)-1;
}
struct PartitionHash {
    size_t operator()(const WritePartition &values) const {
        size_t hash = 0;
        for (const auto &value : values) hash ^= size_t(value.Hash()) + size_t(0x9e3779b9) + (hash << 6) + (hash >> 2);
        return hash;
    }
};
struct PartitionEqual {
    bool operator()(const WritePartition &left, const WritePartition &right) const {
        if (left.size() != right.size()) return false;
        for (size_t i=0; i<left.size(); ++i)
            if (left[i].type() != right[i].type() || !duckdb::Value::NotDistinctFrom(left[i],right[i])) return false;
        return true;
    }
};
std::optional<int64_t> positive_length(const std::string &value) {
    size_t start = !value.empty() && (value[0] == '+' || value[0] == '-') ? 1 : 0;
    if (start == value.size()) return {};
    for (size_t i=start; i<value.size(); ++i) if (value[i] < '0' || value[i] > '9') return {};
    size_t used=0; const auto result=std::stoll(value,&used);
    return used == value.size() && result > 0 ? std::optional<int64_t>(result) : std::nullopt;
}
metric::SQLMetric::Ptr required_metric(const metric::SQLMetricMap &metrics, const char *key) {
    auto metric = metrics.at(key);
    if (!metric) throw std::invalid_argument(std::string("missing write SQLMetric: ") + key);
    return metric;
}
}
BasicWriteTaskStatsTracker::BasicWriteTaskStatsTracker(std::shared_ptr<const WriteFileStatsSource> source,
        metric::SQLMetric::Ptr commit) : files_(std::move(source)), task_commit_time_(std::move(commit)) {
    if (!files_) throw std::invalid_argument("write statistics require the actual storage status source");
    if (task_commit_time_) {
        auto *task = TaskContext::get();
        if (!task || task_commit_time_->is_at_driver_side())
            throw std::invalid_argument("write Task commit metric requires an actual task-side attachment");
        const auto metrics = task->task_metrics();
        if (!metrics) throw std::invalid_argument("write Task commit metric requires actual TaskMetrics");
        const auto accumulators = metrics->accumulators();
        if (std::find(accumulators.begin(), accumulators.end(), task_commit_time_) == accumulators.end())
            throw std::invalid_argument("write Task commit metric is not attached to this TaskMetrics");
        attached_task_ = task->shared_from_this();
    }
}
std::optional<int64_t> BasicWriteTaskStatsTracker::get_file_size(const std::string &path) const {
    auto size = files_->file_size(path);
    if (!size) return {};
    if (*size > 0) return size;
    try {
        const auto attr = files_->file_length_xattr(path, BasicWriteJobStatsTracker::FILE_LENGTH_XATTR);
        if (attr) { auto length=positive_length(*attr); if (length) return length; }
    } catch (const std::bad_alloc &) { throw;
    } catch (const std::exception &) {
        // Source deliberately tolerates unsupported, malformed and failed XAttr reads.
    }
    return int64_t(0);
}
void BasicWriteTaskStatsTracker::new_partition(const WritePartition &partition) { partitions_.push_back(partition); }
void BasicWriteTaskStatsTracker::new_file(const std::string &path) { submitted_files_.insert(path); ++num_submitted_files_; }
void BasicWriteTaskStatsTracker::close_file(const std::string &path) {
    if (auto size=get_file_size(path)) { num_bytes_ += uint64_t(*size); ++num_files_; }
    submitted_files_.erase(path);
}
void BasicWriteTaskStatsTracker::new_row() { ++num_rows_; }
int32_t BasicWriteTaskStatsTracker::num_submitted_files() const { return source_int(num_submitted_files_); }
std::shared_ptr<WriteTaskStats> BasicWriteTaskStatsTracker::get_final_stats(int64_t commit_time) {
    if (task_commit_time_) {
        const auto task = attached_task_.lock();
        if (!task || task.get() != TaskContext::get())
            throw std::logic_error("write Task statistics must finalize in their actual attached TaskContext");
    }
    if (auto *task=TaskContext::get()) {
        auto metrics=task->task_metrics();
        if (!metrics || !metrics->output_metrics) throw std::logic_error("write Task requires actual output metrics");
        metrics->output_metrics->set_bytes_written(source_long(num_bytes_));
        metrics->output_metrics->set_records_written(source_long(num_rows_));
    }
    // A submitted/visible file-count mismatch is diagnostic only in the source.
    // No retry, synthesized file, or write-publication decision is made here.
    if (task_commit_time_) task_commit_time_->add(commit_time);
    auto result=std::make_shared<BasicWriteTaskStats>();
    result->partitions=partitions_; result->num_files=source_int(num_files_);
    result->num_bytes=source_long(num_bytes_); result->num_rows=source_long(num_rows_); return result;
}
metric::SQLMetricMap BasicWriteJobStatsTracker::metrics(SparkContext &context) {
    using metric::SQLMetrics;
    return {{NUM_FILES_KEY,SQLMetrics::create_metric(context,"number of written files")},
        {NUM_OUTPUT_BYTES_KEY,SQLMetrics::create_size_metric(context,"written output")},
        {NUM_OUTPUT_ROWS_KEY,SQLMetrics::create_metric(context,"number of output rows")},
        {NUM_PARTS_KEY,SQLMetrics::create_metric(context,"number of dynamic part")},
        {TASK_COMMIT_TIME,SQLMetrics::create_timing_metric(context,"task commit time")},
        {JOB_COMMIT_TIME,SQLMetrics::create_timing_metric(context,"job commit time")}};
}
BasicWriteJobStatsTracker::BasicWriteJobStatsTracker(std::shared_ptr<const WriteFileStatsSource> source,
        const metric::SQLMetricMap &metrics)
    : BasicWriteJobStatsTracker(std::move(source), [&] { auto result=metrics; result.erase(TASK_COMMIT_TIME); return result; }(),
        required_metric(metrics,TASK_COMMIT_TIME)) {}
BasicWriteJobStatsTracker::BasicWriteJobStatsTracker(std::shared_ptr<const WriteFileStatsSource> source,
        metric::SQLMetricMap metrics, metric::SQLMetric::Ptr commit)
    : files_(std::move(source)), driver_side_metrics_(std::move(metrics)), task_commit_time_(std::move(commit)) {
    if (!files_ || !task_commit_time_) throw std::invalid_argument("write job statistics dependencies are missing");
    for (const auto *key : {NUM_FILES_KEY,NUM_OUTPUT_BYTES_KEY,NUM_OUTPUT_ROWS_KEY,NUM_PARTS_KEY,JOB_COMMIT_TIME})
        (void)required_metric(driver_side_metrics_,key);
}
std::unique_ptr<WriteTaskStatsTracker> BasicWriteJobStatsTracker::new_task_instance() const {
    auto *task = TaskContext::get();
    if (!task) throw std::logic_error("write statistics task attachment requires an actual TaskContext");
    return new_task_instance(*task);
}
std::unique_ptr<WriteTaskStatsTracker> BasicWriteJobStatsTracker::new_task_instance(TaskContext &task) const {
    // BasicWriteJobStatsTracker.scala's Serializable closure transports its
    // SQLMetric through AccumulatorV2.scala:175-216. Native calls perform that
    // same boundary explicitly; no C++ thread implies JVM serialization.
    if (!task.task_metrics()) throw std::logic_error("write statistics task attachment requires actual TaskMetrics");
    if (!task_commit_time_->is_at_driver_side())
        throw std::logic_error("write Job statistics must retain the original driver commit accumulator");
    auto local = std::dynamic_pointer_cast<metric::SQLMetric>(task_commit_time_->write_replace());
    if (!local || local == task_commit_time_ || !local->is_zero() || local->id() != task_commit_time_->id())
        throw std::logic_error("write statistics task copy lost source identity or reset");
    TaskContextScope active(task.shared_from_this());
    local->read_object();
    return std::make_unique<BasicWriteTaskStatsTracker>(files_, std::move(local));
}
void BasicWriteJobStatsTracker::process_stats(SparkContext &context,
        const std::vector<std::shared_ptr<WriteTaskStats>> &stats, int64_t commit_time) {
    std::unordered_set<WritePartition,PartitionHash,PartitionEqual> partitions;
    uint64_t files=0,bytes=0,rows=0;
    for (const auto &item : stats) {
        const auto *summary=dynamic_cast<const BasicWriteTaskStats *>(item.get());
        if (!summary) throw std::invalid_argument("write job received a different task statistics class");
        partitions.insert(summary->partitions.begin(),summary->partitions.end());
        files+=uint64_t(summary->num_files); bytes+=uint64_t(summary->num_bytes); rows+=uint64_t(summary->num_rows);
    }
    driver_side_metrics_.at(JOB_COMMIT_TIME)->add(commit_time);
    driver_side_metrics_.at(NUM_FILES_KEY)->add(source_long(files));
    driver_side_metrics_.at(NUM_OUTPUT_BYTES_KEY)->add(source_long(bytes));
    driver_side_metrics_.at(NUM_OUTPUT_ROWS_KEY)->add(source_long(rows));
    driver_side_metrics_.at(NUM_PARTS_KEY)->add(int64_t(partitions.size()));
    metric::SQLMetrics::post_driver_metric_updates(context,context.get_local_property(SQLExecution::EXECUTION_ID_KEY),driver_side_metrics_);
}
}
