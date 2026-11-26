// Spark 4.0.1 FileFormatDataWriter.scala:598-619, fixed 29434ea.
// Licensed under the Apache License, Version 2.0.
#include "lemo/execution/datasources/file_format_writer.hpp"
namespace lemo::execution::datasources {
namespace c=catalyst;
WriteJobDescription::GCArgs WriteJobDescription::prepare(PlanningOwnerAccess &access,Values v) {
    if (!v.output_writer_factory || !v.runtime) throw std::invalid_argument("write description requires actual output factory and runtime");
    const auto set=[](const Attributes &attrs) {
        c::AttributeSet result;
        for (const auto &attribute:attrs) {
            if (!attribute) throw std::invalid_argument("null write description Attribute");
            result=result.added(attribute);
        }
        return result;
    };
    if (!(set(v.all_columns)==set(v.partition_columns).united(set(v.data_columns))))
        throw std::invalid_argument("write all columns differ from partition plus data AttributeSet");
    StoredStats stats;
    for (const auto &tracker:v.stats_trackers) {
        if (!tracker) throw std::invalid_argument("null write statistics tracker");
        stats.push_back(access.member(tracker));
    }
    StoredLocations locations;
    for (const auto &item:v.custom_partition_locations) locations.emplace_back(item.first,item.second);
    return {Fields(std::make_tuple(std::move(v.uuid),c::qualify_native(std::move(v.job)),access.member(v.output_writer_factory),
        c::FieldCodec<Attributes>::store(access,v.all_columns),c::FieldCodec<Attributes>::store(access,v.data_columns),
        c::FieldCodec<Attributes>::store(access,v.partition_columns),access.member(v.bucket_spec),std::move(v.path),
        std::move(locations),v.max_records_per_file,std::move(v.time_zone_id),std::move(stats),access.member(v.runtime)))};
}
PlanningBorrow<const OutputWriterFactory> WriteJobDescription::output_writer_factory() const { return c::CurrentAccess::get().local(fields_.get<2>()); }
WriteJobDescription::Attributes WriteJobDescription::all_columns() const { auto access=c::CurrentAccess::get();return c::FieldRead<StoredAttributes>::read(access,fields_.get<3>()); }
WriteJobDescription::Attributes WriteJobDescription::data_columns() const { auto access=c::CurrentAccess::get();return c::FieldRead<StoredAttributes>::read(access,fields_.get<4>()); }
WriteJobDescription::Attributes WriteJobDescription::partition_columns() const { auto access=c::CurrentAccess::get();return c::FieldRead<StoredAttributes>::read(access,fields_.get<5>()); }
WriterBucketSpec::Ptr WriteJobDescription::bucket_spec() const { return c::CurrentAccess::get().local(fields_.get<6>()); }
std::map<TablePartitionSpec,std::string> WriteJobDescription::custom_partition_locations() const {
    std::map<TablePartitionSpec,std::string> result;
    for (const auto &item:fields_.get<8>()) result.insert(item);
    return result;
}
std::vector<PlanningBorrow<const WriteJobStatsTrackerPlan>> WriteJobDescription::stats_trackers() const {
    auto access=c::CurrentAccess::get();return c::FieldRead<StoredStats>::read(access,fields_.get<11>());
}
FileFormatWriterRuntime::Ptr WriteJobDescription::runtime() const { return c::CurrentAccess::get().local(fields_.get<12>()); }
void WriteJobDescription::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor);fields_.Trace(visitor); }
BasicWriteJobStatsTrackerPlan::GCArgs BasicWriteJobStatsTrackerPlan::prepare(PlanningOwnerAccess &access,
        const metric::SQLMetricMap &metrics,FileFormatWriterRuntime::Ptr runtime) {
    if (!runtime) throw std::invalid_argument("basic write stats require the actual file runtime");
    for (const auto *key:{BasicWriteJobStatsTracker::NUM_FILES_KEY,BasicWriteJobStatsTracker::NUM_OUTPUT_BYTES_KEY,
            BasicWriteJobStatsTracker::NUM_OUTPUT_ROWS_KEY,BasicWriteJobStatsTracker::NUM_PARTS_KEY,
            BasicWriteJobStatsTracker::TASK_COMMIT_TIME,BasicWriteJobStatsTracker::JOB_COMMIT_TIME})
        if (!metrics.at(key)) throw std::invalid_argument("null basic write metric");
    return {{c::qualify_native(metric::SQLMetricMapLease::acquire(metrics)),access.member(runtime)}};
}
NativeWriteStatsSpec BasicWriteJobStatsTrackerPlan::freeze() const {
    return {"org.apache.spark.sql.execution.datasources.BasicWriteJobStatsTracker",fields_.get<0>().get(),{}};
}
void BasicWriteJobStatsTrackerPlan::process_stats(QueryExecutionSession::Ptr session,
        const std::vector<std::shared_ptr<WriteTaskStats>> &stats,int64_t duration) const {
    auto runtime=c::CurrentAccess::get().local(fields_.get<1>());
    // Borrow only for this call; never hide a managed owner in shared_ptr.
    const auto &source=runtime->driver_file_stats_source();
    auto borrowed=std::shared_ptr<const WriteFileStatsSource>(&source,[](const WriteFileStatsSource *) {});
    BasicWriteJobStatsTracker tracker(std::move(borrowed),fields_.get<0>().get().get());
    auto context=session->spark_context();
    if (!context) throw UnsupportedQueryExecutionPath("write statistics require actual SparkContext");
    tracker.process_stats(*context,stats,duration);
}
}
