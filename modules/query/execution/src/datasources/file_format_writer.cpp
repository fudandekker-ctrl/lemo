// Spark 4.0.1 FileFormatWriter.scala. Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#include "lemo/execution/datasources/file_format_writer.hpp"
#include "lemo/execution/datasources/write_files.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/execution/sql_execution.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include <algorithm>
#include <thread>
#include "lemo/rdd/rdd.hpp"
namespace lemo::execution::datasources {
namespace c=catalyst;
namespace {
class ActualRows final : public NativeBatchIterator {
public:
    explicit ActualRows(NativeBatchIteratorPtr input) : input_(std::move(input)) {
        if (!input_) throw std::invalid_argument("write Task requires its actual native cursor");
    }
    bool has_next() override {
        if (closed_) return false;
        while (!next_ && input_->has_next()) {
            auto batch=input_->next();if (!batch) throw std::logic_error("write input returned no actual batch");
            if (batch->size()) next_=std::move(batch);
        }
        return bool(next_);
    }
    std::shared_ptr<duckdb::DataChunk> next() override {
        if (!has_next()) throw std::out_of_range("write native iterator exhausted");
        auto batch=std::move(next_);return batch;
    }
    void close() override {
        if (closed_) return;closed_=true;next_.reset();auto input=std::move(input_);input->close();
    }
private:
    NativeBatchIteratorPtr input_;
    std::shared_ptr<duckdb::DataChunk> next_;
    bool closed_=false;
};
c::PlanSchema schema(const FileFormatWriter::Attributes &attributes) {
    c::PlanSchema result;
    for (const auto &attribute:attributes) {
        if (!attribute) throw std::invalid_argument("null write Attribute");
        result.fields.push_back({attribute->name(),attribute->data_type(),attribute->nullable(),attribute->metadata(),attribute->type_annotations()});
    }
    return result;
}
void validate_ordinals(const NativeWriteJobDescription &value,const std::vector<size_t> &ordinals,const c::PlanSchema &selected) {
    if (ordinals.size()!=selected.fields.size()) throw std::invalid_argument("native write projection width differs");
    for (size_t i=0;i<ordinals.size();++i) {
        if (ordinals[i]>=value.all_schema.fields.size() || !value.all_schema.fields[ordinals[i]].data_type.EqualsIncludingCollation(selected.fields[i].data_type))
            throw std::invalid_argument("native write projection position/type differs");
    }
}
NativeFileWriteProgram normalize_program(NativeFileWriteProgram value) {
    value.input_schema=c::NativeQualification<c::PlanSchema>::prepare(std::move(value.input_schema));
    value.output_schema=c::NativeQualification<c::PlanSchema>::prepare(std::move(value.output_schema));return value;
}
void validate_program(const NativeFileWriteProgram &value) {
    if (value.implementation.empty() || value.build_id.empty() || value.definition.empty())
        throw UnsupportedQueryExecutionPath("actual bound native file-write program definition is unavailable");
    c::NativeQualification<c::PlanSchema>::validate(value.input_schema);
    c::NativeQualification<c::PlanSchema>::validate(value.output_schema);
    // Deliberately opaque. The actual native Task provider must authenticate
    // this implementation/build/definition against its original compiled recipe.
}
std::optional<ConcurrentOutputWriterSpec> concurrent_spec(QueryExecutionSession::Ptr session,
        PlanningBorrow<const SortExec> sort,const FileFormatWriter::Attributes &sort_columns) {
    const auto conf=session->sql_conf();if (!conf) throw UnsupportedQueryExecutionPath("write concurrency requires actual SQLConf");
    const auto writers=conf->max_concurrent_output_file_writers();
    if (writers>0 && sort_columns.empty()) return ConcurrentOutputWriterSpec{writers,sort};
    return {};
}
SparkPlan::Ptr materialize_plan(SparkPlan::Ptr plan,FileFormatWriterRuntime::Ptr runtime) {
    auto access=c::CurrentAccess::get();
    if (const auto adaptive_plan=access.cast<const adaptive::AdaptiveSparkPlanExec>(plan)) {
        if (adaptive_plan->is_final_plan()) return adaptive_plan->executed_plan();
        auto result=runtime->materialize_adaptive_plan(adaptive_plan);
        if (!adaptive_plan->is_final_plan() || !result || result!=adaptive_plan->executed_plan())
            throw UnsupportedQueryExecutionPath("actual AQE final-plan driver adapter has not completed this plan");
        return result;
    }
    return plan->map_children([&](const SparkPlan::Ptr &child) { return materialize_plan(child,runtime); });
}
template<class Execute> std::set<std::string> write_and_commit(QueryExecutionSession::Ptr session,WriteJobDescription::Ptr description,
        FileCommitProtocol::Ptr committer,Execute execute) {
    const auto runtime=description->runtime();runtime->require_synchronous_driver_scope(session);
    committer->setup_job(session,description->job()); // Source: outside try, no abort on setup failure.
    try {
        auto results=execute();
        std::vector<TaskCommitMessage> messages;std::vector<ExecutedWriteSummary> summaries;
        std::set<std::string> partitions;
        for (const auto &result:results) {
            if (!result) throw std::logic_error("write Job did not return every selected Task result");
            if (result->commit_message.write_job_uuid!=description->uuid()) throw std::logic_error("selected write Task changed Job UUID");
            messages.push_back(result->commit_message);summaries.push_back(result->summary);
            partitions.insert(result->summary.updated_partitions.begin(),result->summary.updated_partitions.end());
        }
        const auto begin=runtime->monotonic_time_ms();
        committer->commit_job(session,description->job(),messages);
        const auto duration=runtime->monotonic_time_ms()-begin;
        FileFormatWriter::process_stats(session,description->stats_trackers(),summaries,duration);
        return partitions;
    } catch (...) {
        // Source abortJob failure takes precedence. The native committer must
        // preserve original publication/Unknown boundaries; this code cannot
        // delete selected/committed files or start a second metadata commit.
        committer->abort_job(session,description->job());throw;
    }
}
}
NativeWriteTaskRole NativeWriteTaskRole::create(NativeWriteJobDescription value,FileWriteTaskHostLookup lookup,
        std::optional<NativeConcurrentOutputWriterSpec> concurrent,std::string tracker) {
    value.all_schema=c::NativeQualification<c::PlanSchema>::prepare(std::move(value.all_schema));
    value.data_schema=c::NativeQualification<c::PlanSchema>::prepare(std::move(value.data_schema));
    value.partition_schema=c::NativeQualification<c::PlanSchema>::prepare(std::move(value.partition_schema));
    if (value.native_preparation) value.native_preparation=normalize_program(std::move(*value.native_preparation));
    if (concurrent) concurrent->native_sorter=normalize_program(std::move(concurrent->native_sorter));
    NativeWriteTaskRole result(std::move(value),lookup,std::move(concurrent),std::move(tracker));result.validate();return result;
}
void NativeWriteTaskRole::validate() const {
    if (!lookup_ || job_tracker_id_.empty() || description_.uuid.empty() || description_.format.empty())
        throw std::invalid_argument("write Task needs an actual frozen job and TaskServices host lookup");
    c::NativeQualification<c::PlanSchema>::validate(description_.all_schema);
    c::NativeQualification<c::PlanSchema>::validate(description_.data_schema);
    c::NativeQualification<c::PlanSchema>::validate(description_.partition_schema);
    if (description_.all_column_ids.size()!=description_.all_schema.fields.size()) throw std::invalid_argument("native write input identities differ from frozen schema");
    validate_ordinals(description_,description_.data_ordinals,description_.data_schema);
    validate_ordinals(description_,description_.partition_ordinals,description_.partition_schema);
    if ((!description_.partition_ordinals.empty() || description_.bucketed) && !description_.native_preparation)
        throw UnsupportedQueryExecutionPath("actual native write partition/bucket preparation is unavailable");
    if (description_.native_preparation) {
        validate_program(*description_.native_preparation);
        if (description_.native_preparation->input_schema.fields!=description_.all_schema.fields ||
            description_.native_preparation->output_schema.fields!=description_.data_schema.fields)
            throw std::invalid_argument("native write preparation schemas differ from frozen Job");
    }
    for (const auto &stats:description_.stats) { if (stats.implementation.empty()) throw std::invalid_argument("write Task statistics implementation is missing");stats.metrics.validate(); }
    if (concurrent_) {
        if (concurrent_->max_writers<=0) throw std::invalid_argument("invalid concurrent writer count");
        validate_program(concurrent_->native_sorter);
        if (concurrent_->native_sorter.input_schema.fields!=description_.all_schema.fields ||
            concurrent_->native_sorter.output_schema.fields!=description_.all_schema.fields)
            throw std::invalid_argument("native file-write sorter changes its complete input schema");
    }
}
std::shared_ptr<WriteTaskResult> NativeWriteTaskRole::execute_task(TaskContext &context,NativeBatchIteratorPtr input) const {
    validate();
    const auto identity=FileWriteTaskIdentity::capture(context,job_tracker_id_);
    auto &host=lookup_(context); // Borrow actual native TaskServices; no global callback registry.
    host.validate_attempt(context,identity,description_);
    TaskContextScope actual(context.shared_from_this());
    return FileFormatWriter::execute_task(description_,identity,host,context,std::move(input),concurrent_);
}
NativeWriteTaskRole FileFormatWriter::prepare_task(PlanningOwnerAccess &access,WriteJobDescription::Ptr description,
        FileCommitProtocol::Ptr committer,const std::optional<ConcurrentOutputWriterSpec> &concurrent,std::string tracker) {
    (void)access.frame_stamp();
    if (!description || !committer) throw std::invalid_argument("write Task freeze requires actual description and committer");
    const auto runtime=description->runtime();if (!runtime) throw UnsupportedQueryExecutionPath("actual file-write runtime is not installed");
    auto frozen=runtime->freeze_description(description,committer);
    if (frozen.uuid!=description->uuid() || frozen.path!=description->path() || frozen.time_zone_id!=description->time_zone_id() ||
        frozen.max_records_per_file!=description->max_records_per_file() || frozen.format!=description->output_writer_factory()->format_name() ||
        frozen.job.configuration!=description->job().configuration)
        throw std::invalid_argument("native write freeze changed source Job facts");
    const auto all=description->all_columns();const auto data=description->data_columns();const auto partitions=description->partition_columns();
    if (frozen.all_schema.fields!=schema(all).fields || frozen.data_schema.fields!=schema(data).fields || frozen.partition_schema.fields!=schema(partitions).fields)
        throw std::invalid_argument("native write freeze changed source schemas");
    std::vector<c::ExprId> identities;for (const auto &attribute:all) identities.push_back(attribute->expr_id());
    if (frozen.all_column_ids!=identities || frozen.custom_partition_locations!=description->custom_partition_locations() ||
        frozen.bucketed!=bool(description->bucket_spec()) ||
        frozen.hive_compatible_bucket_names!=(description->bucket_spec() && description->bucket_spec()->hive_compatible()))
        throw std::invalid_argument("native write freeze changed source identity/routing facts");
    const c::AttributeSeq input(all);
    const auto check=[&](const Attributes &attrs,const std::vector<size_t> &ordinals) {
        if (attrs.size()!=ordinals.size()) throw std::invalid_argument("native write freeze changed projection width");
        for (size_t i=0;i<attrs.size();++i) {
            auto expression=c::BindReferences::bind_reference(attrs[i],input);
            auto bound=access.cast<const c::BoundReference>(expression);
            if (!bound || bound->ordinal()<0 || size_t(bound->ordinal())!=ordinals[i]) throw std::invalid_argument("native write projection differs from actual bound Attribute identity");
        }
    };
    check(data,frozen.data_ordinals);check(partitions,frozen.partition_ordinals);
    frozen.stats.clear();for (const auto &stats:description->stats_trackers()) frozen.stats.push_back(stats->freeze());
    auto native_concurrent=runtime->freeze_concurrent(description,concurrent);
    if (bool(native_concurrent)!=bool(concurrent) || (concurrent && native_concurrent->max_writers!=concurrent->max_writers))
        throw std::invalid_argument("native concurrent write freeze changed source strategy");
    return NativeWriteTaskRole::create(std::move(frozen),runtime->task_host_lookup(),std::move(native_concurrent),std::move(tracker));
}
std::shared_ptr<WriteTaskResult> FileFormatWriter::execute_task(const NativeWriteJobDescription &description,
        const FileWriteTaskIdentity &identity,FileWriteTaskHost &host,TaskContext &context,NativeBatchIteratorPtr input,
        const std::optional<NativeConcurrentOutputWriterSpec> &concurrent) {
    auto rows=std::make_shared<ActualRows>(std::move(input));
    std::unique_ptr<FileFormatDataWriter> writer;
    try { host.setup_task(identity,description); }
    catch (...) {
        const auto primary=std::current_exception();try { rows->close(); } catch (...) { host.record_secondary_failure(primary,std::current_exception()); }
        std::rethrow_exception(primary);
    }
    try {
        const auto partition=host.partition_index(identity);
        if (identity.source && (identity.source->partition<0 || partition!=uint32_t(identity.source->partition)))
            throw std::invalid_argument("write Task host changed source partition identity");
        if (partition!=0 && !rows->has_next()) writer=std::make_unique<EmptyDirectoryDataWriter>(description,identity,host,context);
        else if (description.partition_ordinals.empty() && !description.bucketed)
            writer=std::make_unique<SingleDirectoryDataWriter>(description,identity,host,context);
        else if (concurrent) writer=std::make_unique<DynamicPartitionDataConcurrentWriter>(description,identity,host,context,*concurrent);
        else writer=std::make_unique<DynamicPartitionDataSingleWriter>(description,identity,host,context);
        writer->write_with_iterator(rows);
        auto result=writer->commit();
        if (identity.native) {
            const auto &candidate=result->commit_message.native_identity;const auto &actual=*identity.native;
            if (!candidate || candidate->query_id!=actual.query_id || candidate->stage_id!=actual.stage_id ||
                candidate->task_id!=actual.task_id || candidate->attempt_id!=actual.attempt_id ||
                result->commit_message.candidate_reference.empty() || result->commit_message.candidate_digest.empty())
                throw std::invalid_argument("native write candidate reference differs from actual canonical Task/Attempt");
        }
        writer->close();rows->close();return result;
    } catch (...) {
        const auto primary=std::current_exception();
        try { if (writer) writer->abort();else host.abort_task(identity,description); }
        catch (...) { host.record_secondary_failure(primary,std::current_exception()); }
        try { if (writer) writer->close(); } catch (...) { host.record_secondary_failure(primary,std::current_exception()); }
        try { rows->close(); } catch (...) { host.record_secondary_failure(primary,std::current_exception()); }
        std::rethrow_exception(primary);
    }
}
PlanningBorrow<const SortExec> FileFormatWriter::create_sort_plan(PlanningOwnerAccess &access,SparkPlan::Ptr plan,
        const c::Expression::Children &required,const Attributes &output) {
    c::SortOrder::Ordering ordering;const c::AttributeSeq input(output);
    for (const auto &expression:required) {
        auto sort=c::NodeFactory<c::SortOrder>::make(access,expression,c::SortDirection::ascending());
        auto bound=c::BindReferences::bind_reference(sort,input);
        auto actual=access.cast<const c::SortOrder>(bound);
        if (!actual) throw std::logic_error("native write ordering binding lost SortOrder");
        ordering.push_back(actual);
    }
    return c::NodeFactory<SortExec>::make(access,std::move(ordering),false,plan);
}
void FileFormatWriter::process_stats(QueryExecutionSession::Ptr session,const std::vector<WriteJobStatsTrackerPlan::Ptr> &trackers,
        const std::vector<ExecutedWriteSummary> &summaries,int64_t duration) {
    for (const auto &summary:summaries) if (summary.stats.size()!=trackers.size())
        throw std::invalid_argument("each write Task must return exactly one statistics object per Job tracker");
    for (size_t i=0;i<trackers.size();++i) {
        std::vector<std::shared_ptr<WriteTaskStats>> stats;
        for (const auto &summary:summaries) stats.push_back(summary.stats[i]);
        trackers[i]->process_stats(session,stats,duration);
    }
}
std::set<std::string> FileFormatWriter::write(PlanningOwnerAccess &access,QueryExecutionSession::Ptr session,SparkPlan::Ptr plan,
        FileFormat::Ptr format,FileCommitProtocol::Ptr committer,FileFormatOutputSpec output,FileWriteJobContext job,
        Attributes partition_columns,const std::optional<c::BucketSpec> &bucket,const std::vector<WriteJobStatsTrackerPlan::Ptr> &stats,
        WriteOptions options,FileFormatWriterRuntime::Ptr runtime,int32_t num_static) {
    if (!session || !plan || !format || !committer || !runtime) throw UnsupportedQueryExecutionPath("actual file write roles are not installed");
    if (num_static<0 || size_t(num_static)>partition_columns.size()) throw std::invalid_argument("static partition count exceeds partition columns");
    runtime->require_synchronous_driver_scope(session);
    auto active=session->activate_query();if (!active) throw UnsupportedQueryExecutionPath("write Session activation unavailable");
    runtime->prepare_job(session,job,output.output_path);
    const auto original=output.output_columns;
    for (const auto &attribute:original) if (!attribute) throw std::invalid_argument("write output contains a null Attribute");
    for (const auto &attribute:partition_columns) if (!attribute) throw std::invalid_argument("write partition contains a null Attribute");
    output.output_columns=runtime->cleanup_file_source_metadata(original);
    if (original.size()!=output.output_columns.size()) throw std::invalid_argument("write metadata cleanup changed output width");
    for (size_t i=0;i<original.size();++i)
        if (!output.output_columns[i] || original[i]->expr_id()!=output.output_columns[i]->expr_id() || original[i]->name()!=output.output_columns[i]->name() ||
            !original[i]->data_type().EqualsIncludingCollation(output.output_columns[i]->data_type()) || original[i]->nullable()!=output.output_columns[i]->nullable())
            throw std::invalid_argument("write metadata cleanup changed source Attribute identity/type");
    c::AttributeSet partition_set;for (const auto &attribute:partition_columns) partition_set=partition_set.added(attribute);
    Attributes data;for (const auto &attribute:output.output_columns) if (!partition_set.contains(*attribute)) data.push_back(attribute);
    const auto bucket_factory=bucket?runtime->bucket_expression_factory():FileBucketExpressionFactory::Ptr{};
    auto writer_bucket=FileWriteUtils::get_writer_bucket_spec(bucket,data,options,bucket_factory);
    auto sort_columns=FileWriteUtils::get_bucket_sort_columns(bucket,data);
    const c::CaseInsensitiveStringMap insensitive(options);const auto data_schema=schema(data);
    for (const auto &field:data_schema.fields) {
        if (!format->support_data_type(field.data_type)) throw UnsupportedQueryExecutionPath("file format does not support write column type");
        if (!format->support_field_name(field.name)) throw UnsupportedQueryExecutionPath("file format does not support write field name");
    }
    auto factory=format->prepare_write(session,job,insensitive,data_schema);
    if (!factory) throw std::logic_error("file format prepareWrite returned no actual output writer factory");
    const auto conf=session->sql_conf();if (!conf) throw UnsupportedQueryExecutionPath("file write requires actual SQLConf");
    const auto uuid=runtime->create_write_uuid();if (uuid.empty()) throw std::logic_error("write runtime returned no actual Job UUID");
    job.configuration.insert_or_assign("spark.sql.sources.writeJobUUID",uuid);
    WriteJobDescription::Values values;
    values.uuid=uuid;values.job=job;values.output_writer_factory=factory;values.all_columns=output.output_columns;
    values.data_columns=data;values.partition_columns=partition_columns;values.bucket_spec=writer_bucket;values.path=output.output_path;
    values.custom_partition_locations=output.custom_partition_locations;
    values.max_records_per_file=insensitive.contains_key("maxRecordsPerFile")?insensitive.get_long("maxRecordsPerFile",0):runtime->max_records_per_file(session);
    const auto requested_zone=insensitive.get("timeZone");
    values.time_zone_id=requested_zone?*requested_zone:conf->session_local_time_zone();values.stats_trackers=stats;values.runtime=runtime;
    const auto description=c::NodeFactory<WriteJobDescription>::make(access,std::move(values));
    c::Expression::Children required;
    for (size_t i=size_t(num_static);i<partition_columns.size();++i) required.push_back(partition_columns[i]);
    if (writer_bucket) required.push_back(writer_bucket->bucket_id_expression());
    for (const auto &column:sort_columns) required.push_back(column);
    const auto write_files=FileWriteUtils::get_write_files_opt(plan);
    const auto actual=write_files?write_files->child():materialize_plan(plan,runtime);
    const bool matched=FileWriteUtils::is_ordering_matched(required,actual->output_ordering());
    SQLExecution::check_sql_execution_id(session);
    if (write_files) {
        // Capture closed fields via a facade recipe; Task freeze consumes the
        // source SortExec only on the owner, never as an inherited callback.
        using Local=std::tuple<QueryExecutionSession::Ptr,c::Expression::Children,Attributes,Attributes>;
        auto concurrent=execution::WriteFilesSpec::ConcurrentOutputWriterSpecFunc::make(access,Local{session,required,output.output_columns,sort_columns},
            [](PlanningOwnerAccess &owner,const Local &captured,SparkPlan::Ptr child) {
                auto sort=FileFormatWriter::create_sort_plan(owner,child,std::get<1>(captured),std::get<2>(captured));
                return concurrent_spec(std::get<0>(captured),sort,std::get<3>(captured));
            });
        execution::WriteFilesSpec spec(description,committer,std::move(concurrent));
        return write_and_commit(session,description,committer,[&] {
            const auto rdd=plan->execute_write(spec);if (!rdd) throw std::logic_error("executeWrite returned no actual commit-message RDD");
            std::vector<std::shared_ptr<WriteTaskResult>> results(size_t(rdd->get_num_partitions()));const auto owner_thread=std::this_thread::get_id();
            runtime->execute_write_job(session,rdd,[&](size_t index,const std::vector<std::shared_ptr<connector::WriterCommitMessage>> &messages) {
                if (std::this_thread::get_id()!=owner_thread || index>=results.size() || results[index] || messages.size()!=1)
                    throw std::logic_error("executeWrite requires one selected commit message per actual partition on its driver owner");
                auto result=std::dynamic_pointer_cast<WriteTaskResult>(messages.front());if (!result) throw std::invalid_argument("executeWrite returned a different WriterCommitMessage class");
                if (result->commit_message.write_job_uuid!=description->uuid()) throw std::invalid_argument("selected write message belongs to another Job");
                committer->on_task_commit(result->commit_message);results[index]=std::move(result);
            });return results;
        });
    }
    auto projected=plan;auto project=FileWriteUtils::convert_empty_to_null(plan->output(),partition_columns);
    if (!project.empty()) projected=c::NodeFactory<ProjectExec>::make(access,std::move(project),plan);
    return write_and_commit(session,description,committer,[&] {
        auto execute=projected;std::optional<ConcurrentOutputWriterSpec> concurrent;
        if (!matched) {
            auto sort=create_sort_plan(access,projected,required,output.output_columns);concurrent=concurrent_spec(session,sort,sort_columns);
            if (!concurrent) execute=sort;
        }
        const auto rdd=execute->execute();if (!rdd) throw std::logic_error("write input produced no actual RDD");
        seal_native_rdd_compute(rdd);
        const auto core=rdd->core();if (!core) throw std::logic_error("write input RDD has no actual native core");
        const auto partitions=core->get_num_partitions();if (partitions<0) throw std::logic_error("write input has a negative partition domain");
        auto role=prepare_task(access,description,committer,concurrent,runtime->create_job_tracker_id());
        std::vector<std::shared_ptr<WriteTaskResult>> results(size_t(std::max<int32_t>(partitions,1)));const auto owner_thread=std::this_thread::get_id();
        runtime->execute_job(session,rdd,role,partitions==0,[&](size_t index,std::shared_ptr<WriteTaskResult> result) {
            if (std::this_thread::get_id()!=owner_thread || index>=results.size() || results[index] || !result)
                throw std::logic_error("write Job requires each selected input partition once on its driver owner");
            if (result->commit_message.write_job_uuid!=description->uuid()) throw std::invalid_argument("selected write message belongs to another Job");
            committer->on_task_commit(result->commit_message);results[index]=std::move(result);
        });return results;
    });
}
}
