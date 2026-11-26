// C++ adaptation of Apache Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/metric/sql_metrics.hpp"
#include <duckdb/common/types/value.hpp>
#include <unordered_set>
namespace lemo { class TaskContext; }
namespace lemo::execution::datasources {
// Partition metadata only, evaluated by DuckDB and copied at a partition transition.
// No data rows, per-row values, file payloads or value codec are accumulated here.
using WritePartition = std::vector<duckdb::Value>;
struct WriteTaskStats { virtual ~WriteTaskStats() = default; };
struct BasicWriteTaskStats final : WriteTaskStats {
    std::vector<WritePartition> partitions;
    int32_t num_files = 0;
    int64_t num_bytes = 0;
    int64_t num_rows = 0;
};
// The storage owner supplies the original filesystem's status/XAttr facts.
// nullopt is specifically FileNotFound; other status errors propagate.
class WriteFileStatsSource {
public:
    virtual ~WriteFileStatsSource() = default;
    virtual std::optional<int64_t> file_size(const std::string &) const = 0;
    virtual std::optional<std::string> file_length_xattr(const std::string &, const std::string &) const = 0;
};
class WriteTaskStatsTracker {
public:
    virtual ~WriteTaskStatsTracker() = default;
    virtual void new_partition(const WritePartition &) = 0;
    virtual void new_file(const std::string &) = 0;
    virtual void close_file(const std::string &) = 0;
    // Source newRow's path/row are unused; native writers report its occurrence.
    virtual void new_row() = 0;
    virtual std::shared_ptr<WriteTaskStats> get_final_stats(int64_t task_commit_time) = 0;
};
class WriteJobStatsTracker {
public:
    virtual ~WriteJobStatsTracker() = default;
    virtual std::unique_ptr<WriteTaskStatsTracker> new_task_instance() const = 0;
    virtual std::unique_ptr<WriteTaskStatsTracker> new_task_instance(TaskContext &) const = 0;
    virtual void process_stats(SparkContext &, const std::vector<std::shared_ptr<WriteTaskStats>> &, int64_t job_commit_time) = 0;
};
class BasicWriteTaskStatsTracker final : public WriteTaskStatsTracker {
public:
    BasicWriteTaskStatsTracker(std::shared_ptr<const WriteFileStatsSource>, metric::SQLMetric::Ptr task_commit_time = {});
    void new_partition(const WritePartition &) override;
    void new_file(const std::string &) override;
    void close_file(const std::string &) override;
    void new_row() override;
    std::shared_ptr<WriteTaskStats> get_final_stats(int64_t) override;
    std::optional<int64_t> get_file_size(const std::string &) const;
    int32_t num_submitted_files() const;
private:
    std::shared_ptr<const WriteFileStatsSource> files_;
    metric::SQLMetric::Ptr task_commit_time_;
    std::weak_ptr<TaskContext> attached_task_;
    std::vector<WritePartition> partitions_;
    uint32_t num_files_ = 0, num_submitted_files_ = 0;
    uint64_t num_bytes_ = 0, num_rows_ = 0;
    std::unordered_set<std::string> submitted_files_;
};
class BasicWriteJobStatsTracker final : public WriteJobStatsTracker {
public:
    inline static constexpr const char *NUM_FILES_KEY = "numFiles";
    inline static constexpr const char *NUM_OUTPUT_BYTES_KEY = "numOutputBytes";
    inline static constexpr const char *NUM_OUTPUT_ROWS_KEY = "numOutputRows";
    inline static constexpr const char *NUM_PARTS_KEY = "numParts";
    inline static constexpr const char *TASK_COMMIT_TIME = "taskCommitTime";
    inline static constexpr const char *JOB_COMMIT_TIME = "jobCommitTime";
    inline static constexpr const char *FILE_LENGTH_XATTR = "header.x-hadoop-s3a-magic-data-length";
    static metric::SQLMetricMap metrics(SparkContext &);
    BasicWriteJobStatsTracker(std::shared_ptr<const WriteFileStatsSource>, const metric::SQLMetricMap &);
    BasicWriteJobStatsTracker(std::shared_ptr<const WriteFileStatsSource>, metric::SQLMetricMap driver_side_metrics,
        metric::SQLMetric::Ptr task_commit_time);
    const metric::SQLMetricMap &driver_side_metrics() const { return driver_side_metrics_; }
    // Source closure serialization is explicit at this native Task attachment boundary.
    // The no-argument entry requires an already active actual TaskContext.
    std::unique_ptr<WriteTaskStatsTracker> new_task_instance() const override;
    std::unique_ptr<WriteTaskStatsTracker> new_task_instance(TaskContext &) const override;
    void process_stats(SparkContext &, const std::vector<std::shared_ptr<WriteTaskStats>> &, int64_t job_commit_time) override;
private:
    std::shared_ptr<const WriteFileStatsSource> files_;
    metric::SQLMetricMap driver_side_metrics_;
    metric::SQLMetric::Ptr task_commit_time_;
};
}
