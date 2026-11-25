// Spark 4.0.1 FileFormatDataWriter.scala. Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#include "lemo/execution/datasources/file_format_data_writer.hpp"
#include <algorithm>
#include <cstdio>
#include <limits>
namespace lemo::execution::datasources {
namespace d=duckdb;
namespace {
class RemainingInput final : public NativeBatchIterator {
public:
    RemainingInput(std::shared_ptr<d::DataChunk> prefix,NativeBatchIteratorPtr rest) : prefix_(std::move(prefix)),rest_(std::move(rest)) {}
    bool has_next() override { return bool(prefix_) || (rest_ && rest_->has_next()); }
    std::shared_ptr<d::DataChunk> next() override {
        if (prefix_) { auto result=std::move(prefix_);return result; }
        if (!rest_ || !rest_->has_next()) throw std::out_of_range("remaining write input exhausted");
        return rest_->next();
    }
    void close() override { prefix_.reset();if (rest_) { auto rest=std::move(rest_);rest->close(); } }
private:
    std::shared_ptr<d::DataChunk> prefix_;
    NativeBatchIteratorPtr rest_;
};
std::shared_ptr<d::DataChunk> slice(const std::shared_ptr<d::DataChunk> &input,size_t start) {
    if (start>=input->size()) return {};
    auto result=std::make_shared<d::DataChunk>();result->InitializeEmpty(input->GetTypes());
    result->Reference(*input);result->Slice(start,input->size()-start);return result;
}
std::string counter_suffix(uint32_t counter) { char value[32];std::snprintf(value,sizeof(value),"%03u",counter);return value; }
std::string bucket_suffix(int32_t bucket) { char value[32];std::snprintf(value,sizeof(value),"_%05d",bucket);return value; }
std::string hive_prefix(int32_t bucket) { char value[32];std::snprintf(value,sizeof(value),"%05d_0_",bucket);return value; }
}
FileWriteTaskIdentity FileWriteTaskIdentity::capture(TaskContext &context,std::string tracker) {
    FileWriteTaskIdentity result{context.domain(),std::move(tracker),{}, {}};
    if (context.domain()==TaskContextDomain::SourceTask) {
        result.source=SourceFileWriteTaskIdentity{context.stage_id(),context.partition_id(),
            int32_t(uint64_t(context.task_attempt_id()) & uint64_t(0x7fffffff))};
    } else {
        const auto *actual=context.native_execution_identity();
        if (!actual) throw std::invalid_argument("native write Task lacks its canonical execution identity");
        result.native=*actual; // No SourceTask getters and no replacement ID allocator.
    }
    return result;
}
FileFormatDataWriter::FileFormatDataWriter(const NativeWriteJobDescription &description,const FileWriteTaskIdentity &identity,
        FileWriteTaskHost &host,TaskContext &context) : description_(description),identity_(identity),host_(host) {
    if (identity.domain==TaskContextDomain::NativeExecution) {
        stats_=host.native_task_stats(context,identity,description.stats);
    } else {
        for (const auto &spec:description.stats) {
            if (spec.implementation!="org.apache.spark.sql.execution.datasources.BasicWriteJobStatsTracker")
                throw UnsupportedQueryExecutionPath("native write statistics implementation is not installed");
            const auto &source=host.file_stats_source();
            auto borrowed=std::shared_ptr<const WriteFileStatsSource>(&source,[](const WriteFileStatsSource *) {});
            BasicWriteJobStatsTracker tracker(std::move(borrowed),spec.metrics.get());
            stats_.push_back(tracker.new_task_instance(context));
        }
    }
    if (stats_.size()!=description.stats.size()) throw std::logic_error("write Task statistics count differs from job tracker count");
    for (const auto &tracker:stats_) if (!tracker) throw std::logic_error("write Task statistics provider returned null");
}
void FileFormatDataWriter::release_current_writer() {
    if (!current_writer_) return;
    auto writer=std::move(current_writer_); // Source finally clears even when close/stats throws.
    writer->close();for (const auto &tracker:stats_) tracker->close_file(writer->path());
}
void FileFormatDataWriter::release_resources() { release_current_writer(); }
void FileFormatDataWriter::append_rows(const NativeWriteBatch &group,size_t offset,size_t count) {
    if (!current_writer_ || !group.data || offset>group.data->size() || count>group.data->size()-offset) throw std::logic_error("write native batch range is invalid");
    current_writer_->append(*group.data,offset,count);
    // Metadata accounting only: no business row is read, built or encoded here.
    for (const auto &tracker:stats_) for (size_t i=0;i<count;++i) tracker->new_row();
    records_in_file_+=count;metrics_rows_+=count;
}
void FileFormatDataWriter::open_writer(const std::optional<NativeWriteBatch> &group,bool close_current) {
    records_in_file_=0;
    if (close_current) release_current_writer();
    std::optional<std::string> partition,absolute;
    FileNameSpec name;
    if (group) {
        partition=group->partition_path;
        if (partition) {
            updated_partitions_.insert(*partition);
            const auto custom=description_.custom_partition_locations.find(group->partition_spec);
            if (custom!=description_.custom_partition_locations.end()) absolute=custom->second;
        }
        if (group->bucket_id) {
            name.suffix=bucket_suffix(*group->bucket_id);
            if (description_.hive_compatible_bucket_names) name.prefix=hive_prefix(*group->bucket_id);
        }
        name.suffix+=".c"+counter_suffix(file_counter_);
    } else name.suffix="-c"+counter_suffix(file_counter_);
    name.suffix+=host_.file_extension(description_,identity_);
    const auto path=host_.new_task_temp_file(identity_,description_,partition,absolute,name);
    current_writer_=host_.new_output_writer(description_,identity_,path);
    if (!current_writer_ || current_writer_->path()!=path) throw std::logic_error("write factory returned no actual candidate writer/path");
    for (const auto &tracker:stats_) tracker->new_file(path);
}
void FileFormatDataWriter::renew_for_record_limit(const std::optional<NativeWriteBatch> &group) {
    ++file_counter_;
    if (file_counter_>=MAX_FILE_COUNTER) throw std::overflow_error("file counter is beyond source MAX_FILE_COUNTER");
    open_writer(group,true);
}
void FileFormatDataWriter::write_with_iterator(NativeBatchIteratorPtr input) {
    if (!input) throw std::invalid_argument("write Task requires actual input cursor");
    try {
    while (input->has_next()) {
        auto batch=input->next();
        if (!batch) throw std::logic_error("native write input returned null batch");
        if (!batch->size()) continue;
        if (batch->ColumnCount()!=description_.all_schema.fields.size()) throw std::invalid_argument("write input schema width differs from frozen Job");
        for (size_t i=0;i<batch->ColumnCount();++i)
            if (!batch->data[i].GetType().EqualsIncludingCollation(description_.all_schema.fields[i].data_type))
                throw std::invalid_argument("write input native type differs from frozen Job");
        std::vector<NativeWriteBatch> groups;
        try { groups=host_.project_and_route(description_,*batch); }
        catch (...) { host_.rethrow_write_error(current_writer_?current_writer_->path():description_.path,std::current_exception()); }
        size_t expected=0;
        for (const auto &group:groups) {
            if (!group.data || group.input_offset!=expected || !group.data->size() || group.data->ColumnCount()!=description_.data_schema.fields.size())
                throw std::logic_error("native write projection groups do not cover actual input positions");
            for (size_t i=0;i<group.data->ColumnCount();++i)
                if (!group.data->data[i].GetType().EqualsIncludingCollation(description_.data_schema.fields[i].data_type))
                    throw std::invalid_argument("native writer projection type differs from frozen data schema");
            if (expected>batch->size() || group.data->size()>batch->size()-expected) throw std::logic_error("write projection groups exceed original input");
            expected+=group.data->size();
        }
        if (expected!=batch->size()) throw std::logic_error("native write routing lost or duplicated input rows");
        bool fallback=false;
        size_t consumed=0;
        for (const auto &group:groups) {
            size_t offset=0;
            while (offset<group.data->size()) {
                size_t rows=0;
                try {
                    // Original writeWithMetrics polls BEFORE that record's
                    // writer/partition transition, with count reset on fallback.
                    if (metrics_rows_%100==0) host_.update_custom_metrics();
                    const auto until_poll=size_t(100-metrics_rows_%100);
                    rows=write_group(group,offset,std::min<size_t>(group.data->size()-offset,until_poll));
                }
                catch (...) { host_.rethrow_write_error(current_writer_?current_writer_->path():description_.path,std::current_exception()); }
                if (!rows || rows>group.data->size()-offset) throw std::logic_error("native writer made invalid input progress");
                offset+=rows;consumed+=rows;
                if (needs_sort_fallback() && (consumed<batch->size() || input->has_next())) {
                    host_.update_custom_metrics();start_sort_fallback();metrics_rows_=0;
                    const auto *spec=concurrent_spec();
                    if (!spec) throw std::logic_error("concurrent write fallback lacks its native sorter");
                    auto remaining=std::make_shared<RemainingInput>(slice(batch,consumed),input);
                    input=host_.sort_remaining(description_,*spec,std::move(remaining));
                    if (!input) throw std::logic_error("native writer fallback returned no actual sorted cursor");
                    fallback=true;break;
                }
            }
            if (fallback) break;
        }
    }
    host_.update_custom_metrics();
    auto completed=std::move(input);completed->close();
    } catch (...) {
        const auto primary=std::current_exception();
        if (input) {
            auto remaining=std::move(input);
            try { remaining->close(); } catch (...) { host_.record_secondary_failure(primary,std::current_exception()); }
        }
        std::rethrow_exception(primary);
    }
}
std::shared_ptr<WriteTaskResult> FileFormatDataWriter::commit() {
    try {
        release_resources();
        const auto begin=host_.monotonic_time_ms();
        auto message=host_.commit_task(identity_,description_);
        const auto duration=host_.monotonic_time_ms()-begin;
        if (message.write_job_uuid!=description_.uuid) throw std::logic_error("write task commit message changed write job identity");
        ExecutedWriteSummary summary;summary.updated_partitions=updated_partitions_;
        for (const auto &tracker:stats_) summary.stats.push_back(tracker->get_final_stats(duration));
        return std::make_shared<WriteTaskResult>(std::move(message),std::move(summary));
    } catch (...) { host_.rethrow_write_error(description_.path,std::current_exception()); }
}
void FileFormatDataWriter::abort() {
    try {
        try { release_resources(); }
        catch (...) { host_.abort_task(identity_,description_);throw; }
        host_.abort_task(identity_,description_);
    } catch (...) { host_.rethrow_write_error(description_.path,std::current_exception()); }
}
SingleDirectoryDataWriter::SingleDirectoryDataWriter(const NativeWriteJobDescription &description,const FileWriteTaskIdentity &identity,
        FileWriteTaskHost &host,TaskContext &context) : FileFormatDataWriter(description,identity,host,context) { open_writer({},true); }
size_t SingleDirectoryDataWriter::write_group(const NativeWriteBatch &group,size_t offset,size_t count) {
    if (!group.partition_values.empty() || group.partition_path || group.bucket_id) throw std::invalid_argument("single directory writer received foreign routing metadata");
    if (description_.max_records_per_file>0 && records_in_file_>=uint64_t(description_.max_records_per_file)) renew_for_record_limit({});
    const auto rows=description_.max_records_per_file>0?std::min<uint64_t>(count,uint64_t(description_.max_records_per_file)-records_in_file_):count;
    append_rows(group,offset,size_t(rows));return size_t(rows);
}
BaseDynamicPartitionDataWriter::BaseDynamicPartitionDataWriter(const NativeWriteJobDescription &description,const FileWriteTaskIdentity &identity,
        FileWriteTaskHost &host,TaskContext &context) : FileFormatDataWriter(description,identity,host,context) {
    if (description.partition_ordinals.empty() && !description.bucketed) throw std::invalid_argument("dynamic writer requires actual partitioning or bucketing");
}
bool BaseDynamicPartitionDataWriter::same_key(const WriterKey &a,const WriterKey &b) {
    if (a.bucket!=b.bucket || a.partition.size()!=b.partition.size()) return false;
    for (size_t i=0;i<a.partition.size();++i)
        if (!a.partition[i].type().EqualsIncludingCollation(b.partition[i].type()) || !d::Value::NotDistinctFrom(a.partition[i],b.partition[i])) return false;
    return true;
}
BaseDynamicPartitionDataWriter::WriterKey BaseDynamicPartitionDataWriter::key(const NativeWriteBatch &group) { return {group.partition_values,group.bucket_id}; }
void BaseDynamicPartitionDataWriter::validate_group(const NativeWriteBatch &group) const {
    if (group.partition_values.size()!=description_.partition_ordinals.size() || bool(group.partition_path)!=!description_.partition_ordinals.empty() ||
        bool(group.bucket_id)!=description_.bucketed || (group.bucket_id && *group.bucket_id<0))
        throw std::invalid_argument("native writer group does not match actual partition/bucket schema");
    for (size_t i=0;i<group.partition_values.size();++i)
        if (!group.partition_values[i].type().EqualsIncludingCollation(description_.partition_schema.fields[i].data_type))
            throw std::invalid_argument("native write partition metadata type differs");
}
size_t DynamicPartitionDataSingleWriter::write_group(const NativeWriteBatch &group,size_t offset,size_t count) {
    validate_group(group);const auto next=key(group);
    if (!current_key_ || !same_key(*current_key_,next)) {
        bool changed_partition=!current_key_ || !same_key(WriterKey{current_key_->partition,{}},WriterKey{next.partition,{}});
        if (!next.partition.empty() && changed_partition) for (const auto &tracker:stats_) tracker->new_partition(next.partition);
        current_key_=next;file_counter_=0;open_writer(group,true);
    } else if (description_.max_records_per_file>0 && records_in_file_>=uint64_t(description_.max_records_per_file)) renew_for_record_limit(group);
    const auto rows=description_.max_records_per_file>0?std::min<uint64_t>(count,uint64_t(description_.max_records_per_file)-records_in_file_):count;
    append_rows(group,offset,size_t(rows));return size_t(rows);
}
DynamicPartitionDataConcurrentWriter::DynamicPartitionDataConcurrentWriter(const NativeWriteJobDescription &description,
        const FileWriteTaskIdentity &identity,FileWriteTaskHost &host,TaskContext &context,NativeConcurrentOutputWriterSpec spec)
    : BaseDynamicPartitionDataWriter(description,identity,host,context),spec_(std::move(spec)) {
    if (spec_.max_writers<=0) throw std::invalid_argument("concurrent native writer requires a positive source writer limit");
}
size_t DynamicPartitionDataConcurrentWriter::find(const WriterKey &key_value) const {
    for (size_t i=0;i<writers_.size();++i) if (same_key(writers_[i].key,key_value)) return i;
    return writers_.size();
}
void DynamicPartitionDataConcurrentWriter::save_current() {
    if (!current_key_ || !current_writer_) return;
    const auto index=find(*current_key_);
    if (index==writers_.size()) throw std::logic_error("concurrent write lost its actual current writer entry");
    writers_[index].writer=std::move(current_writer_);writers_[index].records=records_in_file_;writers_[index].counter=file_counter_;
}
void DynamicPartitionDataConcurrentWriter::release_resources() {
    save_current();current_key_.reset();
    for (auto &entry:writers_) if (entry.writer) {
        auto writer=std::move(entry.writer);writer->close();
        for (const auto &tracker:stats_) tracker->close_file(writer->path());
    }
    writers_.clear();
}
void DynamicPartitionDataConcurrentWriter::start_sort_fallback() {
    save_current();current_key_.reset();records_in_file_=0;file_counter_=0;fallback_started_=true;
}
size_t DynamicPartitionDataConcurrentWriter::write_group(const NativeWriteBatch &group,size_t offset,size_t count) {
    validate_group(group);const auto next=key(group);
    if (!current_key_ || !same_key(*current_key_,next)) {
        const auto old=current_key_;
        if (current_writer_) {
            if (!sorted_) save_current();
            else { const auto index=find(*current_key_);if (index!=writers_.size()) writers_.erase(writers_.begin()+int64_t(index));release_current_writer(); }
        }
        current_key_=next;
        auto index=find(next);
        const bool partition_changed=!old || !same_key(WriterKey{old->partition,{}},WriterKey{next.partition,{}});
        if (!next.partition.empty() && partition_changed && index==writers_.size())
            for (const auto &tracker:stats_) tracker->new_partition(next.partition);
        if (index!=writers_.size()) {
            auto &entry=writers_[index];current_writer_=std::move(entry.writer);records_in_file_=entry.records;file_counter_=entry.counter;
        } else {
            file_counter_=0;open_writer(group,false);writers_.push_back({next,{},0,0});
            const auto bound=size_t(spec_.max_writers)+(sorted_?1:0);
            if (writers_.size()>bound) throw std::logic_error("concurrent native writer exceeded its source bound");
            if (!sorted_ && writers_.size()>=size_t(spec_.max_writers)) sorted_=true;
        }
    }
    if (description_.max_records_per_file>0 && records_in_file_>=uint64_t(description_.max_records_per_file)) {
        renew_for_record_limit(group);
        const auto index=find(*current_key_);writers_[index].records=records_in_file_;writers_[index].counter=file_counter_;
    }
    auto rows=description_.max_records_per_file>0?std::min<uint64_t>(count,uint64_t(description_.max_records_per_file)-records_in_file_):count;
    if (needs_sort_fallback()) rows=std::min<uint64_t>(rows,1);
    append_rows(group,offset,size_t(rows));return size_t(rows);
}
}
