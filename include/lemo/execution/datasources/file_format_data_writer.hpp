// Apache Spark 4.0.1 FileFormatWriter/FileFormatDataWriter, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/datasources/write_job_description.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/common/native_batch_iterator.hpp"
#include <duckdb/common/types/data_chunk.hpp>
namespace lemo::execution::datasources {
struct SourceFileWriteTaskIdentity { int32_t stage, partition, attempt; };
struct FileWriteTaskIdentity {
    TaskContextDomain domain;
    std::string job_tracker_id;
    std::optional<SourceFileWriteTaskIdentity> source;
    std::optional<NativeExecutionIdentity> native;
    static FileWriteTaskIdentity capture(TaskContext &,std::string job_tracker_id);
};
struct NativeConcurrentOutputWriterSpec { int32_t max_writers; NativeFileWriteProgram native_sorter; };
struct NativeWriteBatch {
    // Native projection groups are contiguous and cover the ORIGINAL input in
    // order. Only partition/bucket metadata may be copied into the writer map.
    size_t input_offset = 0;
    std::shared_ptr<duckdb::DataChunk> data;
    WritePartition partition_values;
    std::optional<std::string> partition_path;
    TablePartitionSpec partition_spec;
    std::optional<int32_t> bucket_id;
};
class NativeFileOutputWriter {
public:
    virtual ~NativeFileOutputWriter() = default;
    virtual const std::string &path() const = 0;
    virtual void append(const duckdb::DataChunk &,size_t offset,size_t count) = 0;
    virtual void close() = 0;
};
// Borrowed ONLY inside the actual Task call. Implementations belong to the
// TaskServices/Worker owner and must authenticate the existing TaskSpec/Attempt.
// No default filesystem, selected output, or table snapshot is manufactured.
class FileWriteTaskHost {
public:
    virtual ~FileWriteTaskHost() = default;
    // Validate opaque native programs using the ORIGINAL compiler/recipe and
    // actual TaskSpec/Attempt. Restore/old Task-codec work stays in that native
    // provider; the pure execution writer never decodes an EP Task envelope.
    virtual void validate_attempt(TaskContext &,const FileWriteTaskIdentity &,const NativeWriteJobDescription &) = 0;
    virtual uint32_t partition_index(const FileWriteTaskIdentity &) const = 0;
    virtual void setup_task(const FileWriteTaskIdentity &,const NativeWriteJobDescription &) = 0;
    virtual TaskCommitMessage commit_task(const FileWriteTaskIdentity &,const NativeWriteJobDescription &) = 0;
    virtual void abort_task(const FileWriteTaskIdentity &,const NativeWriteJobDescription &) = 0;
    virtual std::string new_task_temp_file(const FileWriteTaskIdentity &,const NativeWriteJobDescription &,
        const std::optional<std::string> &partition,const std::optional<std::string> &absolute_location,const FileNameSpec &) = 0;
    virtual std::string file_extension(const NativeWriteJobDescription &,const FileWriteTaskIdentity &) const = 0;
    virtual std::unique_ptr<NativeFileOutputWriter> new_output_writer(const NativeWriteJobDescription &,
        const FileWriteTaskIdentity &,const std::string &path) = 0;
    virtual std::vector<NativeWriteBatch> project_and_route(const NativeWriteJobDescription &,duckdb::DataChunk &) = 0;
    virtual NativeBatchIteratorPtr sort_remaining(const NativeWriteJobDescription &,const NativeConcurrentOutputWriterSpec &,
        NativeBatchIteratorPtr original_input) = 0;
    virtual const WriteFileStatsSource &file_stats_source() const = 0;
    // NativeExecution does not masquerade as a SourceTask with fabricated IDs
    // or SQL accumulators. Its actual runtime must supply its telemetry bridge.
    virtual std::vector<std::unique_ptr<WriteTaskStatsTracker>> native_task_stats(TaskContext &,
        const FileWriteTaskIdentity &,const std::vector<NativeWriteStatsSpec> &) = 0;
    // Preserve FetchFailed; map fast-fail file-exists and all other write
    // failures through the actual native error owner with the original cause.
    [[noreturn]] virtual void rethrow_write_error(const std::string &path,std::exception_ptr) = 0;
    virtual void update_custom_metrics() = 0;
    virtual int64_t monotonic_time_ms() const = 0;
    virtual void record_secondary_failure(std::exception_ptr primary,std::exception_ptr cleanup) noexcept = 0;
};
using FileWriteTaskHostLookup = FileWriteTaskHost &(*)(TaskContext &);
class FileFormatDataWriter {
public:
    FileFormatDataWriter(const NativeWriteJobDescription &,const FileWriteTaskIdentity &,FileWriteTaskHost &,TaskContext &);
    virtual ~FileFormatDataWriter() = default;
    virtual void write_with_iterator(NativeBatchIteratorPtr);
    std::shared_ptr<WriteTaskResult> commit();
    void abort();
    virtual void close() final {} // Original final DataWriter.close: no extra cleanup after commit/abort.
protected:
    static constexpr uint32_t MAX_FILE_COUNTER = 1000000;
    const NativeWriteJobDescription &description_;
    const FileWriteTaskIdentity &identity_;
    FileWriteTaskHost &host_;
    std::vector<std::unique_ptr<WriteTaskStatsTracker>> stats_;
    std::set<std::string> updated_partitions_;
    std::unique_ptr<NativeFileOutputWriter> current_writer_;
    uint64_t records_in_file_ = 0, metrics_rows_ = 0;
    uint32_t file_counter_ = 0;
    virtual void release_resources();
    void release_current_writer();
    virtual size_t write_group(const NativeWriteBatch &,size_t offset,size_t count) = 0;
    virtual bool needs_sort_fallback() const { return false; }
    virtual void start_sort_fallback() {}
    virtual const NativeConcurrentOutputWriterSpec *concurrent_spec() const { return nullptr; }
    void append_rows(const NativeWriteBatch &,size_t offset,size_t count);
    void open_writer(const std::optional<NativeWriteBatch> &group,bool close_current);
    void renew_for_record_limit(const std::optional<NativeWriteBatch> &group);
};
class EmptyDirectoryDataWriter final : public FileFormatDataWriter {
public:
    using FileFormatDataWriter::FileFormatDataWriter;
protected:
    size_t write_group(const NativeWriteBatch &,size_t,size_t count) override { return count; }
};
class SingleDirectoryDataWriter final : public FileFormatDataWriter {
public:
    SingleDirectoryDataWriter(const NativeWriteJobDescription &,const FileWriteTaskIdentity &,FileWriteTaskHost &,TaskContext &);
protected:
    size_t write_group(const NativeWriteBatch &,size_t,size_t) override;
};
class BaseDynamicPartitionDataWriter : public FileFormatDataWriter {
public:
    BaseDynamicPartitionDataWriter(const NativeWriteJobDescription &,const FileWriteTaskIdentity &,FileWriteTaskHost &,TaskContext &);
protected:
    struct WriterKey { WritePartition partition; std::optional<int32_t> bucket; };
    static bool same_key(const WriterKey &,const WriterKey &);
    static WriterKey key(const NativeWriteBatch &);
    void validate_group(const NativeWriteBatch &) const;
};
class DynamicPartitionDataSingleWriter final : public BaseDynamicPartitionDataWriter {
public:
    using BaseDynamicPartitionDataWriter::BaseDynamicPartitionDataWriter;
protected:
    size_t write_group(const NativeWriteBatch &,size_t,size_t) override;
private:
    std::optional<WriterKey> current_key_;
};
class DynamicPartitionDataConcurrentWriter final : public BaseDynamicPartitionDataWriter {
public:
    DynamicPartitionDataConcurrentWriter(const NativeWriteJobDescription &,const FileWriteTaskIdentity &,FileWriteTaskHost &,
        TaskContext &,NativeConcurrentOutputWriterSpec);
protected:
    size_t write_group(const NativeWriteBatch &,size_t,size_t) override;
    void release_resources() override;
    bool needs_sort_fallback() const override { return sorted_ && !fallback_started_; }
    void start_sort_fallback() override;
    const NativeConcurrentOutputWriterSpec *concurrent_spec() const override { return &spec_; }
private:
    struct WriterStatus { WriterKey key; std::unique_ptr<NativeFileOutputWriter> writer; uint64_t records; uint32_t counter; };
    NativeConcurrentOutputWriterSpec spec_;
    bool sorted_ = false, fallback_started_ = false;
    std::vector<WriterStatus> writers_;
    std::optional<WriterKey> current_key_;
    size_t find(const WriterKey &) const;
    void save_current();
};
}
