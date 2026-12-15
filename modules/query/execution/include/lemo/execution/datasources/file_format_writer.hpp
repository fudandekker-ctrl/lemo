// Apache Spark 4.0.1 FileFormatWriter/FileFormatDataWriter, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/datasources/file_format.hpp"
#include "lemo/execution/datasources/file_format_data_writer.hpp"
#include "lemo/execution/sort_exec.hpp"
namespace lemo::execution { class WriteFilesSpec; namespace adaptive { class AdaptiveSparkPlanExec; } }
namespace lemo::execution::datasources {
struct ConcurrentOutputWriterSpec {
    int32_t max_writers;
    PlanningBorrow<const SortExec> sort_plan;
};
class NativeWriteTaskRole final {
public:
    static NativeWriteTaskRole create(NativeWriteJobDescription,FileWriteTaskHostLookup,
        std::optional<NativeConcurrentOutputWriterSpec>,std::string job_tracker_id);
    std::shared_ptr<WriteTaskResult> execute_task(TaskContext &,NativeBatchIteratorPtr) const;
    void validate() const;
private:
    NativeWriteTaskRole(NativeWriteJobDescription value,FileWriteTaskHostLookup lookup,
        std::optional<NativeConcurrentOutputWriterSpec> concurrent,std::string tracker)
        : description_(std::move(value)),lookup_(lookup),concurrent_(std::move(concurrent)),job_tracker_id_(std::move(tracker)) {}
    NativeWriteJobDescription description_;
    FileWriteTaskHostLookup lookup_;
    std::optional<NativeConcurrentOutputWriterSpec> concurrent_;
    std::string job_tracker_id_;
};
class WriteJobStatsTrackerPlan : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const WriteJobStatsTrackerPlan>;
    virtual NativeWriteStatsSpec freeze() const = 0;
    virtual void process_stats(QueryExecutionSession::Ptr,const std::vector<std::shared_ptr<WriteTaskStats>> &,int64_t) const = 0;
protected:
    explicit WriteJobStatsTrackerPlan(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
// Only actual engine/filesystem/job submission services are supplied here.
// Source preparation, writer choice and lifecycle ordering stay in this module.
class FileFormatWriterRuntime : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const FileFormatWriterRuntime>;
    using Attributes = catalyst::LogicalPlan::Attributes;
    // Reject before setupJob if synchronous completion would wait for owner
    // dispatch/callbacks. No background launch, polling cell or fake completion.
    virtual void require_synchronous_driver_scope(QueryExecutionSession::Ptr) const = 0;
    virtual void prepare_job(QueryExecutionSession::Ptr,FileWriteJobContext &,const std::string &output_path) const = 0;
    virtual SparkPlan::Ptr materialize_adaptive_plan(PlanningBorrow<const adaptive::AdaptiveSparkPlanExec>) const = 0;
    virtual std::string create_job_tracker_id() const = 0;
    virtual std::string create_write_uuid() const = 0;
    virtual int64_t max_records_per_file(QueryExecutionSession::Ptr) const = 0;
    virtual Attributes cleanup_file_source_metadata(const Attributes &) const = 0;
    virtual FileBucketExpressionFactory::Ptr bucket_expression_factory() const = 0;
    virtual NativeWriteJobDescription freeze_description(WriteJobDescription::Ptr,FileCommitProtocol::Ptr) const = 0;
    virtual std::optional<NativeConcurrentOutputWriterSpec> freeze_concurrent(
        WriteJobDescription::Ptr,const std::optional<ConcurrentOutputWriterSpec> &) const = 0;
    virtual FileWriteTaskHostLookup task_host_lookup() const = 0;
    // Must return only the ORIGINAL scheduler/OutputTracker-selected result per
    // RDD partition; these calls do not establish a second Attempt selector.
    // They MUST defer final metadata publication until the source commit_job.
    // Do not call an existing coordinator entry that already finalizes the
    // table and then replay on_task_commit/commit_job. Without a compatible
    // deferred-commit adapter, reject before setupJob; do not change wire or
    // establish a second snapshot/commit authority.
    using TaskResultHandler = std::function<void(size_t,std::shared_ptr<WriteTaskResult>)>;
    using WriteMessagesHandler = std::function<void(size_t,const std::vector<std::shared_ptr<connector::WriterCommitMessage>> &)>;
    // Handlers are synchronous driver-stack callbacks on this same planning
    // owner. Never retain them or invoke them on a Task/completion thread.
    virtual void execute_job(QueryExecutionSession::Ptr,PlanningRDD::Ptr,const NativeWriteTaskRole &,
        bool force_one_empty_partition,const TaskResultHandler &) const = 0;
    virtual void execute_write_job(QueryExecutionSession::Ptr,const SparkPlan::WriteRDDPtr &,
        const WriteMessagesHandler &) const = 0;
    virtual const WriteFileStatsSource &driver_file_stats_source() const = 0;
    virtual int64_t monotonic_time_ms() const = 0;
protected:
    explicit FileFormatWriterRuntime(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class BasicWriteJobStatsTrackerPlan final : public WriteJobStatsTrackerPlan {
    struct GCArgs { std::tuple<catalyst::QualifiedNative<metric::SQLMetricMapLease>,cppgc::Member<const FileFormatWriterRuntime>> fields; };
    friend struct catalyst::NodeFactory<BasicWriteJobStatsTrackerPlan>;
    static GCArgs prepare(PlanningOwnerAccess &,const metric::SQLMetricMap &,FileFormatWriterRuntime::Ptr);
public:
    BasicWriteJobStatsTrackerPlan(PlanningOwnerAccess &access,GCArgs &&args) noexcept : WriteJobStatsTrackerPlan(access),fields_(std::move(args.fields)) {}
    NativeWriteStatsSpec freeze() const override;
    void process_stats(QueryExecutionSession::Ptr,const std::vector<std::shared_ptr<WriteTaskStats>> &,int64_t) const override;
    void Trace(cppgc::Visitor *v) const override { WriteJobStatsTrackerPlan::Trace(v);fields_.Trace(v); }
private:
    catalyst::PlanningFields<catalyst::QualifiedNative<metric::SQLMetricMapLease>,cppgc::Member<const FileFormatWriterRuntime>> fields_;
};
struct FileFormatOutputSpec {
    std::string output_path;
    std::map<TablePartitionSpec,std::string> custom_partition_locations;
    catalyst::LogicalPlan::Attributes output_columns;
};
class FileFormatWriter final {
public:
    using Attributes = catalyst::LogicalPlan::Attributes;
    static NativeWriteTaskRole prepare_task(PlanningOwnerAccess &,WriteJobDescription::Ptr,FileCommitProtocol::Ptr,
        const std::optional<ConcurrentOutputWriterSpec> &,std::string job_tracker_id);
    static std::set<std::string> write(PlanningOwnerAccess &,QueryExecutionSession::Ptr,SparkPlan::Ptr,FileFormat::Ptr,
        FileCommitProtocol::Ptr,FileFormatOutputSpec,FileWriteJobContext,Attributes partition_columns,
        const std::optional<catalyst::BucketSpec> &,const std::vector<WriteJobStatsTrackerPlan::Ptr> &,WriteOptions,
        FileFormatWriterRuntime::Ptr,int32_t num_static_partition_columns = 0);
    static std::shared_ptr<WriteTaskResult> execute_task(const NativeWriteJobDescription &,const FileWriteTaskIdentity &,
        FileWriteTaskHost &,TaskContext &,NativeBatchIteratorPtr,const std::optional<NativeConcurrentOutputWriterSpec> &);
    static void process_stats(QueryExecutionSession::Ptr,const std::vector<WriteJobStatsTrackerPlan::Ptr> &,
        const std::vector<ExecutedWriteSummary> &,int64_t job_commit_duration);
    static PlanningBorrow<const SortExec> create_sort_plan(PlanningOwnerAccess &,SparkPlan::Ptr,
        const catalyst::Expression::Children &required_ordering,const Attributes &output_columns);
};
}
namespace lemo::catalyst {
template<> struct FieldCodec<execution::datasources::ConcurrentOutputWriterSpec> {
    using Stored = std::tuple<int32_t,cppgc::Member<const execution::SortExec>>;
    static Stored store(PlanningOwnerAccess &a,const execution::datasources::ConcurrentOutputWriterSpec &v) { return {v.max_writers,a.member(v.sort_plan)}; }
};
template<> struct FieldRead<std::tuple<int32_t,cppgc::Member<const execution::SortExec>>> {
    using Local = execution::datasources::ConcurrentOutputWriterSpec;
    static Local read(PlanningOwnerAccess &a,const std::tuple<int32_t,cppgc::Member<const execution::SortExec>> &v) { return {std::get<0>(v),a.local(std::get<1>(v))}; }
};
template<> struct NativeQualification<execution::datasources::NativeWriteTaskRole> {
    static execution::datasources::NativeWriteTaskRole prepare(execution::datasources::NativeWriteTaskRole v) { v.validate();return v; }
    static void validate(const execution::datasources::NativeWriteTaskRole &v) { v.validate(); }
};
}
