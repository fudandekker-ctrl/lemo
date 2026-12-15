// Apache Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/datasources/file_commit_protocol.hpp"
#include "lemo/execution/datasources/file_write_support.hpp"
#include "lemo/execution/datasources/basic_write_job_stats_tracker.hpp"
#include <set>
namespace lemo::execution::datasources {
class OutputWriterFactory;
class FileFormatWriterRuntime;
class WriteJobStatsTrackerPlan;
struct NativeWriteStatsSpec {
    std::string implementation;
    metric::SQLMetricMapLease metrics;
    std::map<std::string,std::string> configuration;
};
// Opaque definition produced by the actual pinned native engine compiler.
// This is file-write program metadata, NOT a new planner IR, row codec or an
// EP Task envelope. Only the original native provider may decode/restore it.
struct NativeFileWriteProgram {
    std::string implementation, build_id, definition;
    catalyst::PlanSchema input_schema, output_schema;
};
struct NativeWriteJobDescription {
    std::string uuid, path, time_zone_id, format;
    FileWriteJobContext job;
    WriteOptions options;
    catalyst::PlanSchema all_schema, data_schema, partition_schema;
    std::vector<catalyst::ExprId> all_column_ids;
    std::vector<size_t> data_ordinals, partition_ordinals;
    bool bucketed = false, hive_compatible_bucket_names = false;
    int64_t max_records_per_file = 0;
    std::map<TablePartitionSpec,std::string> custom_partition_locations;
    // Actual DuckDB-bound projection/routing recipe, never source text or a C++ evaluator.
    std::optional<NativeFileWriteProgram> native_preparation;
    std::vector<NativeWriteStatsSpec> stats;
};
struct ExecutedWriteSummary {
    std::set<std::string> updated_partitions;
    std::vector<std::shared_ptr<WriteTaskStats>> stats;
};
class WriteTaskResult final : public connector::WriterCommitMessage {
public:
    WriteTaskResult(TaskCommitMessage message, ExecutedWriteSummary value)
        : commit_message(std::move(message)), summary(std::move(value)) {}
    const TaskCommitMessage commit_message;
    const ExecutedWriteSummary summary;
};
// Source Serializable description. Only Members and closed native metadata
// persist here; native Task export is a separate explicit freeze boundary.
class WriteJobDescription final : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const WriteJobDescription>;
    using Attributes = catalyst::LogicalPlan::Attributes;
    struct Values {
        std::string uuid;
        FileWriteJobContext job;
        PlanningBorrow<const OutputWriterFactory> output_writer_factory;
        Attributes all_columns, data_columns, partition_columns;
        WriterBucketSpec::Ptr bucket_spec;
        std::string path;
        std::map<TablePartitionSpec,std::string> custom_partition_locations;
        int64_t max_records_per_file = 0;
        std::string time_zone_id;
        std::vector<PlanningBorrow<const WriteJobStatsTrackerPlan>> stats_trackers;
        PlanningBorrow<const FileFormatWriterRuntime> runtime;
    };
private:
    using StoredAttributes = typename catalyst::FieldCodec<Attributes>::Stored;
    using StoredStats = std::vector<cppgc::Member<const WriteJobStatsTrackerPlan>>;
    using StoredLocations = std::vector<std::pair<TablePartitionSpec,std::string>>;
    using Fields = catalyst::PlanningFields<std::string,catalyst::QualifiedNative<FileWriteJobContext>,
        cppgc::Member<const OutputWriterFactory>,StoredAttributes,StoredAttributes,StoredAttributes,
        cppgc::Member<const WriterBucketSpec>,std::string,StoredLocations,int64_t,std::string,StoredStats,
        cppgc::Member<const FileFormatWriterRuntime>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<WriteJobDescription>;
    static GCArgs prepare(PlanningOwnerAccess &, Values);
public:
    WriteJobDescription(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    const std::string &uuid() const { return fields_.get<0>(); }
    const FileWriteJobContext &job() const { return fields_.get<1>().get(); }
    PlanningBorrow<const OutputWriterFactory> output_writer_factory() const;
    Attributes all_columns() const;
    Attributes data_columns() const;
    Attributes partition_columns() const;
    WriterBucketSpec::Ptr bucket_spec() const;
    const std::string &path() const { return fields_.get<7>(); }
    std::map<TablePartitionSpec,std::string> custom_partition_locations() const;
    int64_t max_records_per_file() const { return fields_.get<9>(); }
    const std::string &time_zone_id() const { return fields_.get<10>(); }
    std::vector<PlanningBorrow<const WriteJobStatsTrackerPlan>> stats_trackers() const;
    PlanningBorrow<const FileFormatWriterRuntime> runtime() const;
    void Trace(cppgc::Visitor *) const override;
private:
    Fields fields_;
};
}
