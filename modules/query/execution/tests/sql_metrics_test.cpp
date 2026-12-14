#include "gtest_runner.hpp"
// Fixed Spark 4.0.1 SQLMetrics.scala; SQLMetricsSuite.scala SPARK-28332,
// SPARK-34399 and SPARK-34567; BasicWriteStatsTracker.scala source contracts.
#include "lemo/execution/metric/sql_metrics.hpp"
#include "lemo/execution/datasources/basic_write_job_stats_tracker.hpp"
#include "lemo/execution/sql_execution.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/shuffle_services.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include <iostream>
#include <limits>
#include <new>
namespace {
using namespace lemo;
namespace m=execution::metric;
namespace w=execution::datasources;
void check(bool condition,const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void fails(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected SQL metric refusal");
}
class Context final : public SparkContext {
public:
    Context() : bus(std::make_shared<scheduler::LiveListenerBus>(std::make_shared<SparkConf>(false))) {}
    int32_t new_rdd_id() override { throw std::logic_error("not a data fixture"); }
    std::shared_ptr<ContextCleaner> cleaner() const override { return {}; }
    std::shared_ptr<scheduler::LiveListenerBus> listener_bus() const override { return bus; }
    std::shared_ptr<LocalProperties> get_local_properties() const override { return properties; }
    void set_local_properties(std::shared_ptr<LocalProperties> value) override { properties=std::move(value); }
    const std::shared_ptr<scheduler::LiveListenerBus> bus;
    mutable std::shared_ptr<LocalProperties> properties=std::make_shared<LocalProperties>();
};
class Task final : public TaskContextImpl {
public:
    explicit Task(std::shared_ptr<executor::TaskMetrics> metrics, int64_t attempt = 0)
        : TaskContextImpl(1,0,0,attempt,0,1,{},std::make_shared<LocalProperties>(),{},std::move(metrics),1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override {
        throw std::logic_error("no metrics system in fixture");
    }
};
class Files final : public w::WriteFileStatsSource {
public:
    std::map<std::string,std::optional<int64_t>> sizes;
    std::map<std::string,std::string> attrs;
    mutable int attr_reads=0;
    bool attr_failure=false, status_failure=false;
    std::exception_ptr attr_error;
    std::optional<int64_t> file_size(const std::string &path) const override {
        if (status_failure) throw std::runtime_error("storage status failure");
        return sizes.at(path);
    }
    std::optional<std::string> file_length_xattr(const std::string &path,const std::string &key) const override {
        check(key==w::BasicWriteJobStatsTracker::FILE_LENGTH_XATTR,"source magic committer XAttr name");
        ++attr_reads;
        if (attr_error) std::rethrow_exception(attr_error);
        if (attr_failure) throw std::runtime_error("unsupported XAttr");
        auto it=attrs.find(path);return it==attrs.end()?std::nullopt:std::optional<std::string>(it->second);
    }
};
void accumulator_contracts(Context &context) {
    auto size=m::SQLMetrics::create_size_metric(context,"bytes");
    check(size->is_zero() && size->value()==0 && size->is_registered() && !size->count_failed_values(),"invalid size is registered but reports zero");
    util::AccumulatorV2Node::Ptr erased=size;
    auto info=erased->to_info_update();
    check(std::any_cast<int64_t>(*info.update)==-1 && info.internal && info.count_failed_values && info.metadata=="sql",
        "polymorphic SQL observation retains raw invalid value and SQL metadata");
    auto observed=erased->to_info(std::any(int64_t(7)),std::any(int64_t(9)));
    check(std::any_cast<int64_t>(*observed.update)==7 && std::any_cast<int64_t>(*observed.value)==9 && observed.metadata=="sql",
        "SQL toInfo retains caller observations");
    size->add(-8);check(size->is_zero(),"negative update is ignored");
    size->set(-4);check(size->is_zero(),"negative assignment is ignored");
    size->add(0);check(!size->is_zero() && size->value()==0,"valid zero differs from invalid initial minus one");
    auto invalid=std::make_shared<m::SQLMetric>("size",-1);
    size->merge(*invalid);check(size->value()==0 && !size->is_zero(),"merging invalid metric cannot subtract one");
    invalid->add(5);size->merge(*invalid);check(size->value()==5,"merge starts at valid zero");
    auto copy=size->copy();check(copy->value()==5 && !copy->metadata(),"copy retains value without original registration");
    size->reset();check(size->is_zero() && size->value()==0 && copy->value()==5,"reset restores original sentinel independently");
    m::SQLMetric zero("sum");check(zero.is_zero(),"sum default zero is source isZero");
    zero.add(3);zero.add(4);check(zero.value()==7,"sum source increments");
    zero.reset();check(zero.value()==0 && zero.is_zero(),"sum reset");
    m::SQLMetric wrapping("sum");wrapping.add(std::numeric_limits<int64_t>::max());wrapping.add(1);
    check(wrapping.value()==std::numeric_limits<int64_t>::min(),"JVM Long addition wraps without C++ signed overflow");
    auto sent=std::dynamic_pointer_cast<m::SQLMetric>(invalid->copy_and_reset());
    check(sent && sent->is_zero() && sent->value()==0 && !sent->metadata(),"copyAndReset restores sentinel without copying metadata");
}
void factories_and_driver(Context &context) {
    auto metrics=w::BasicWriteJobStatsTracker::metrics(context);
    check(metrics.size()==6 && metrics.at("numOutputBytes")->metric_type()=="size" &&
        metrics.at("taskCommitTime")->metric_type()=="timing" && metrics.at("jobCommitTime")->is_zero(),"source six write metrics and defaults");
    for (const auto &entry:metrics)
        check(util::AccumulatorContext::get(entry.second->id())==entry.second,"factories share original accumulator registration");
    auto lease=m::SQLMetricMapLease::acquire(metrics);
    auto stored=catalyst::qualify_native(lease);
    metrics.at("numFiles")->add(3);
    check(stored.get().get().at("numFiles")==metrics.at("numFiles") && stored.get().get().at("numFiles")->value()==3,"sealed map retains exact accumulator identity");
    auto payload=std::make_shared<int>(42);std::weak_ptr<int> payload_weak=payload;
    auto native=metrics.at("numFiles");
    auto foreign=std::shared_ptr<m::SQLMetric>(native.get(),[native,payload](m::SQLMetric *) {});
    auto safe=m::SQLMetricMapLease::acquire({{"wrapped",foreign}});
    payload.reset();foreign.reset();
    check(payload_weak.expired() && safe.get().at("wrapped")==native,
        "lease strips caller deleter captures while retaining canonical metric identity");
    fails([&] { (void)m::SQLMetricMapLease::acquire({{"unsealed",std::make_shared<m::SQLMetric>("sum")}}); });
    auto average=m::SQLMetrics::create_average_metric(context,"average");average->set(1.29);
    check(average->value()==12,"average stores source decimal scaling and truncation");
    average->set(std::numeric_limits<double>::infinity());check(average->value()==std::numeric_limits<int64_t>::max(),"JVM double to long saturation");
    fails([&] { metrics.at("numFiles")->set(1.5); });
    auto nano=m::SQLMetrics::create_nano_timing_metric(context,"ns");check(nano->metric_type()=="nsTiming" && nano->is_zero(),"source nano factory");
    m::SQLMetrics::post_driver_metric_updates(context,std::nullopt,metrics);
    check(context.bus->queued_events()->empty(),"missing execution ID posts no driver observation");
    m::SQLMetrics::post_driver_metric_updates(context,std::string("17"),metrics);
    auto queued=*context.bus->queued_events();
    auto event=std::dynamic_pointer_cast<const execution::ui::SparkListenerDriverAccumUpdates>(queued.back());
    check(event && event->execution_id==17 && event->accum_updates.size()==6,"driver updates go to original bus as typed source event");
    metrics.at("numFiles")->add(2);
    const auto files_id=metrics.at("numFiles")->id();
    check(std::count_if(event->accum_updates.begin(),event->accum_updates.end(),
        [&](const auto &item) { return item.first==files_id && item.second==3; })==1 &&
        std::count_if(event->accum_updates.begin(),event->accum_updates.end(),
        [&](const auto &item) { return item.first==files_id; })==1,
        "event contains exactly one original file metric with its captured value, not a mutable metric alias");
    for (const auto &id:{std::string(""),std::string(" 1"),std::string("1x"),std::string("9223372036854775808")})
        fails([&] { m::SQLMetrics::post_driver_metric_updates(context,id,metrics); });
    fails([&] { (void)m::SQLMetricMapLease::acquire({{"bad",{}}}); });
    fails([&] { m::SQLMetric wrong("size",1); });
    util::LongAccumulator other;fails([&] { average->merge(other); });
}
void writer_contracts(Context &context) {
    auto files=std::make_shared<Files>();
    files->sizes={{"visible",10},{"magic",0},{"absent",{}},{"badattr",0},{"unsupported",0},{"empty",0},
        {"second-a",8},{"second-b",12}};
    files->attrs={{"magic","23"},{"badattr","-3"}};
    auto metrics=w::BasicWriteJobStatsTracker::metrics(context);
    w::BasicWriteJobStatsTracker job(files,metrics);
    check(job.driver_side_metrics().size()==5 && !job.driver_side_metrics().count("taskCommitTime"),"driver metrics exclude task commit authority");
    const auto driver=metrics.at("taskCommitTime");
    driver->add(100);
    fails([&] { (void)job.new_task_instance(); });
    fails([&] { w::BasicWriteTaskStatsTracker invalid(files,driver); });
    auto output=executor::TaskMetrics::empty();
    auto tc=std::make_shared<Task>(output,701);
    auto task=job.new_task_instance(*tc);
    check(!TaskContext::get(),"explicit task attachment restores previous TaskContext");
    const auto find_commit = [&](const std::shared_ptr<executor::TaskMetrics> &task_metrics) {
        m::SQLMetric::Ptr found;
        for (const auto &accumulator:task_metrics->accumulators()) {
            if (accumulator->metadata() && accumulator->id()==driver->id()) {
                check(!found,"each task registers exactly one local commit accumulator");
                found=std::dynamic_pointer_cast<m::SQLMetric>(accumulator);
            }
        }
        check(found && found!=driver && found->id()==driver->id() && !found->is_at_driver_side(),
            "task metric is an attached independent object with original registered ID");
        return found;
    };
    auto first_commit=find_commit(output);
    check(first_commit->is_zero() && first_commit->value()==0 && driver->value()==100,
        "task copy resets independently of existing driver value");
    task->new_partition({duckdb::Value::INTEGER(1)});
    task->new_partition({duckdb::Value(duckdb::LogicalType::INTEGER)});
    for (const auto &path:{"visible","magic","absent","badattr"}) { task->new_file(path);task->close_file(path); }
    for (int i=0;i<5;++i) task->new_row();
    fails([&] { (void)task->get_final_stats(7); });
    std::shared_ptr<w::WriteTaskStats> first;
    {
        TaskContextScope scope(tc);
        fails([&] { w::BasicWriteTaskStatsTracker invalid(files,driver); });
        auto unattached=std::dynamic_pointer_cast<m::SQLMetric>(driver->write_replace());
        fails([&] { w::BasicWriteTaskStatsTracker invalid(files,unattached); });
        first=task->get_final_stats(7);
    }
    auto summary=std::dynamic_pointer_cast<w::BasicWriteTaskStats>(first);
    check(summary && summary->num_files==3 && summary->num_bytes==33 && summary->num_rows==5,"visible files, positive XAttr and missing-file source rules");
    check(output->output_metrics->bytes_written()==33 && output->output_metrics->records_written()==5,"write facts update actual TaskContext output metrics");
    check(first_commit->value()==7 && driver->value()==100,"first task updates its local metric without mutating driver");
    auto output2=executor::TaskMetrics::empty();
    auto tc2=std::make_shared<Task>(output2,702);
    std::shared_ptr<w::WriteTaskStats> second;
    m::SQLMetric::Ptr second_commit;
    {
        TaskContextScope scope(tc2);
        fails([&] { (void)task->get_final_stats(99); });
        auto tracker=job.new_task_instance();
        second_commit=find_commit(output2);
        check(second_commit!=first_commit && second_commit->is_zero() && second_commit->value()==0 && first_commit->value()==7,
            "second actual task gets its own reset metric, not first task state");
        tracker->new_partition({duckdb::Value::INTEGER(1)});
        tracker->new_partition({duckdb::Value(duckdb::LogicalType::INTEGER)});
        tracker->new_partition({duckdb::Value::INTEGER(2)});
        for (const auto &path:{"second-a","second-b"}) { tracker->new_file(path);tracker->close_file(path); }
        for (int i=0;i<4;++i) tracker->new_row();
        second=tracker->get_final_stats(13);
    }
    check(second_commit->value()==13 && first_commit->value()==7 && driver->value()==100 &&
        output2->output_metrics->bytes_written()==20 && output2->output_metrics->records_written()==4,
        "two task values/output metrics stay independent of each other and driver");
    check(util::AccumulatorContext::get(driver->id())==driver,"task attachment does not replace global original accumulator identity");
    w::BasicWriteTaskStatsTracker direct(files);
    check(direct.get_file_size("visible")==10,"positive size bypasses XAttr");
    auto no_task=std::dynamic_pointer_cast<w::BasicWriteTaskStats>(direct.get_final_stats(0));
    check(no_task && no_task->num_rows==0,"source no-metric task tracker remains legal without TaskContext");
    files->attr_failure=true;check(direct.get_file_size("unsupported")==0,"XAttr failure preserves zero length");
    files->attr_failure=false;files->attrs["badattr"]="9223372036854775808";
    check(direct.get_file_size("badattr")==0,"invalid XAttr length is tolerated");
    files->status_failure=true;fails([&] { direct.get_file_size("visible"); });files->status_failure=false;
    context.set_local_property(execution::SQLExecution::EXECUTION_ID_KEY,"23");
    job.process_stats(context,{first,second},11);
    check(metrics.at("numFiles")->value()==5 && metrics.at("numOutputBytes")->value()==53 && metrics.at("numOutputRows")->value()==9 &&
        metrics.at("numParts")->value()==3 && metrics.at("jobCommitTime")->value()==11 && driver->value()==100,
        "job aggregates selected summaries and five driver metrics without merging task commit time");
    auto event=std::dynamic_pointer_cast<const execution::ui::SparkListenerDriverAccumUpdates>(context.bus->queued_events()->back());
    check(event && event->execution_id==23 && event->accum_updates.size()==5,"write driver event excludes task-side accumulator");
    driver->merge(*first_commit);driver->merge(*second_commit);
    check(driver->value()==120,"only existing accumulator merge applies selected task commit updates to driver");
    auto wrong=std::make_shared<w::WriteTaskStats>();
    fails([&] { job.process_stats(context,{wrong},99); });
    check(metrics.at("jobCommitTime")->value()==11,"wrong summary type cannot partially update driver metrics");
    auto empty_metrics=w::BasicWriteJobStatsTracker::metrics(context);
    w::BasicWriteJobStatsTracker empty(files,empty_metrics);empty.process_stats(context,{},0);
    check(empty_metrics.at("numOutputBytes")->value()==0 && !empty_metrics.at("numOutputBytes")->is_zero(),"empty write validates zero-byte metric rather than leaving minus one");
    context.set_local_property(execution::SQLExecution::EXECUTION_ID_KEY,{});
}
}

static int run_contract() {
    try {
        Context context;
        // SQLMetric copy/reset intentionally drops metadata. Observe it only after registering.
        auto original=m::SQLMetrics::create_size_metric(context,"copy test");
        auto sent=std::dynamic_pointer_cast<m::SQLMetric>(original->write_replace());
        auto task_metrics=executor::TaskMetrics::empty();auto task=std::make_shared<Task>(task_metrics);
        { TaskContextScope scope(task); sent->read_object();sent->add(9); }
        original->merge(*sent);check(original->value()==9 && sent->id()==original->id(),"task copy preserves original ID and merge authority");
        accumulator_contracts(context);factories_and_driver(context);writer_contracts(context);
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() <<error.what()<<'\n';return 1; }
    return 0;
}

TEST(SqlMetrics, SqlMetricMetadataAndRegistration) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(SqlMetrics, WriteStatusFallbackAndSubmittedFileBoundaries) {
    ASSERT_EQ(TaskContext::get(), nullptr);
    const auto files = std::make_shared<Files>();
    files->sizes = {{"visible", 7}, {"missing", {}}, {"zero", 0}, {"unclosed", 11}};
    w::BasicWriteTaskStatsTracker tracker(files);
    const auto allocation_error = std::make_exception_ptr(std::bad_alloc());
    files->attr_error = allocation_error;
    EXPECT_EQ(tracker.get_file_size("visible"), std::optional<int64_t>(7));
    EXPECT_EQ(tracker.get_file_size("missing"), std::nullopt);
    EXPECT_EQ(files->attr_reads, 0);
    std::exception_ptr observed;
    try { (void)tracker.get_file_size("zero"); } catch (...) { observed = std::current_exception(); }
    EXPECT_EQ(observed, allocation_error);
    EXPECT_EQ(files->attr_reads, 1);
    files->attr_error = std::make_exception_ptr(std::runtime_error("unsupported xattr"));
    EXPECT_EQ(tracker.get_file_size("zero"), std::optional<int64_t>(0));
    files->attr_error = {};
    for (const auto &text : {"", "0", "-2", "19x", " 19", "9223372036854775808"}) {
        files->attrs["zero"] = text;
        EXPECT_EQ(tracker.get_file_size("zero"), std::optional<int64_t>(0));
    }
    files->attrs["zero"] = "+19";
    EXPECT_EQ(tracker.get_file_size("zero"), std::optional<int64_t>(19));

    tracker.new_file("visible");
    tracker.new_file("visible"); // Submission occurrences differ from visible file facts.
    tracker.new_file("missing");
    tracker.new_file("unclosed");
    tracker.close_file("visible");
    tracker.close_file("missing");
    tracker.new_partition({duckdb::Value::INTEGER(1)});
    tracker.new_partition({duckdb::Value::INTEGER(1)});
    tracker.new_row(); tracker.new_row(); tracker.new_row();
    EXPECT_EQ(tracker.num_submitted_files(), 4);
    const auto summary = std::dynamic_pointer_cast<w::BasicWriteTaskStats>(tracker.get_final_stats(0));
    ASSERT_TRUE(summary);
    EXPECT_EQ(summary->num_files, 1);
    EXPECT_EQ(summary->num_bytes, 7);
    EXPECT_EQ(summary->num_rows, 3);
    ASSERT_EQ(summary->partitions.size(), 2U);
    EXPECT_EQ(summary->partitions[0][0].GetValue<int32_t>(), 1);
    EXPECT_EQ(summary->partitions[1][0].GetValue<int32_t>(), 1);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
