#include "gtest_runner.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/shuffle_services.hpp"
#include <condition_variable>
#include <future>
#include <iostream>
#include <thread>
namespace {
namespace e=lemo::executor;
namespace u=lemo::util;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void fails(F f,const std::string &text) {
    try { f(); } catch (const std::exception &ex) { if (std::string(ex.what()).find(text)!=std::string::npos) return;throw; }
    throw std::runtime_error("expected metrics failure");
}
class Cleaner final : public lemo::ContextCleaner {
public:
    std::vector<int64_t> ids;
    int fail_at=-1;
    void register_shuffle_for_cleanup(const std::shared_ptr<const lemo::rdd::ShuffleDependencyNode> &) override { throw std::logic_error("no shuffle registration"); }
    void register_accumulator_for_cleanup(const u::AccumulatorV2Node::Ptr &value) override {
        check(u::AccumulatorContext::get(value->id())==value,"global original precedes cleaner");ids.push_back(value->id());
        if (int(ids.size())==fail_at) throw std::runtime_error("cleaner failure");
    }
};
class Context final : public lemo::SparkContext {
public:
    std::shared_ptr<Cleaner> cleanup;
    int32_t new_rdd_id() override { throw std::logic_error("no RDD allocator"); }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override { return cleanup; }
};
class Task final : public lemo::TaskContextImpl {
public:
    explicit Task(std::shared_ptr<e::TaskMetrics> metrics) : TaskContextImpl(1,0,0,0,0,1,{},std::make_shared<LocalProperties>(),{},std::move(metrics),1) {}
    std::vector<std::shared_ptr<lemo::metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("metrics system provider absent"); }
};
void structure_registration() {
    u::AccumulatorContext::clear();e::TaskMetrics plain;
    const std::vector<std::string> expected{
        "internal.metrics.executorDeserializeTime","internal.metrics.executorDeserializeCpuTime","internal.metrics.executorRunTime","internal.metrics.executorCpuTime",
        "internal.metrics.resultSize","internal.metrics.jvmGCTime","internal.metrics.resultSerializationTime","internal.metrics.memoryBytesSpilled","internal.metrics.diskBytesSpilled",
        "internal.metrics.peakExecutionMemory","internal.metrics.peakOnHeapExecutionMemory","internal.metrics.peakOffHeapExecutionMemory","internal.metrics.updatedBlockStatuses",
        "internal.metrics.shuffle.read.remoteBlocksFetched","internal.metrics.shuffle.read.localBlocksFetched","internal.metrics.shuffle.read.remoteBytesRead",
        "internal.metrics.shuffle.read.remoteBytesReadToDisk","internal.metrics.shuffle.read.localBytesRead","internal.metrics.shuffle.read.fetchWaitTime","internal.metrics.shuffle.read.recordsRead",
        "internal.metrics.shuffle.push.read.corruptMergedBlockChunks","internal.metrics.shuffle.push.read.mergedFetchFallbackCount","internal.metrics.shuffle.push.read.remoteMergedBlocksFetched",
        "internal.metrics.shuffle.push.read.localMergedBlocksFetched","internal.metrics.shuffle.push.read.remoteMergedChunksFetched","internal.metrics.shuffle.push.read.localMergedChunksFetched",
        "internal.metrics.shuffle.push.read.remoteMergedBytesRead","internal.metrics.shuffle.push.read.localMergedBytesRead","internal.metrics.shuffle.read.remoteReqsDuration",
        "internal.metrics.shuffle.push.read.remoteMergedReqsDuration","internal.metrics.shuffle.write.bytesWritten","internal.metrics.shuffle.write.recordsWritten","internal.metrics.shuffle.write.writeTime",
        "internal.metrics.input.bytesRead","internal.metrics.input.recordsRead","internal.metrics.output.bytesWritten","internal.metrics.output.recordsWritten"
    };
    auto names=plain.name_to_accums();check(names.size()==37 && !plain.test_accum,"source default metric cardinality");
    for (size_t i=0;i<expected.size();++i) check(names[i].first==expected[i] && !names[i].second->metadata(),"source stable map order and fresh metadata absence");
    check(plain.non_zero_internal_accums()==e::TaskMetrics::Accumulators{names[4].second},"zero resultSize is always emitted");
    auto empty=e::TaskMetrics::empty(true);check(empty->internal_accums().size()==38 && empty->name_to_accums().back().first=="internal.metrics.testAccumulator","testing property presence appends last metric");
    for (auto &entry:empty->name_to_accums()) check(entry.second->metadata() && !entry.second->is_registered() && entry.second->name()==entry.first && entry.second->count_failed_values(),"empty assigns identities without global registry");
    auto registered=e::TaskMetrics::registered();check(u::AccumulatorContext::num_accums()==37,"registered enters only original weak registry");
    for (const auto &value:registered->internal_accums()) check(value->is_registered(),"registered metric original identity");
    Context context;context.cleanup=std::make_shared<Cleaner>();e::TaskMetrics by_context;by_context.register_with_context(context);
    check(context.cleanup->ids.size()==37,"SparkContext registration invokes cleaner for every metric");
    for (size_t i=0;i<37;++i) check(context.cleanup->ids[i]==by_context.internal_accums()[i]->id(),"source registration order");
    fails([&] { empty->register_with_context(context); },"twice");
    e::TaskMetrics partial;context.cleanup->ids.clear();context.cleanup->fail_at=3;
    fails([&] { partial.register_with_context(context); },"cleaner failure");auto partial_values=partial.internal_accums();
    check(partial_values[2]->is_registered() && !partial_values[3]->metadata(),"source partial registration remains published without false completion or rollback");
    fails([&] { partial.register_with_context(context); },"twice");u::AccumulatorContext::clear();
}
void values_and_collection() {
    e::TaskMetrics tm;tm.set_executor_deserialize_time(100);tm.set_executor_deserialize_time(1);tm.set_executor_run_time(200);tm.set_executor_run_time(2);
    tm.set_result_size(300);tm.set_result_size(3);tm.set_jvm_gc_time(400);tm.set_jvm_gc_time(4);tm.set_result_serialization_time(500);tm.set_result_serialization_time(5);
    tm.inc_memory_bytes_spilled(600);tm.inc_memory_bytes_spilled(6);tm.inc_disk_bytes_spilled(700);tm.inc_disk_bytes_spilled(7);tm.inc_peak_execution_memory(800);tm.inc_peak_execution_memory(8);
    check(tm.executor_deserialize_time()==1 && tm.executor_run_time()==2 && tm.result_size()==3 && tm.jvm_gc_time()==4 && tm.result_serialization_time()==5 && tm.memory_bytes_spilled()==606 && tm.disk_bytes_spilled()==707 && tm.peak_execution_memory()==808,"TaskMetricsSuite fixed top-level numeric oracle");
    auto sw=tm.shuffle_write_metrics;sw->inc_bytes_written(100);sw->inc_bytes_written(10);sw->dec_bytes_written(1);sw->dec_bytes_written(1);sw->inc_records_written(200);sw->inc_records_written(20);sw->dec_records_written(2);sw->dec_records_written(2);sw->inc_write_time(300);sw->inc_write_time(30);
    check(sw->bytes_written()==108 && sw->records_written()==216 && sw->write_time()==330,"TaskMetricsSuite fixed write oracle");
    auto bytes=std::dynamic_pointer_cast<u::LongAccumulator>(tm.internal_accums()[30]);check(bytes && bytes->count()==2,"dec uses setValue rather than adding a negative sample");
    sw->dec_bytes_written(109);check(sw->bytes_written()==-1,"source dec has no zero floor");
    tm.input_metrics->set_bytes_read(1);tm.input_metrics->set_bytes_read(2);tm.input_metrics->inc_records_read(1);tm.input_metrics->inc_records_read(2);
    tm.output_metrics->set_bytes_written(1);tm.output_metrics->set_bytes_written(2);tm.output_metrics->set_records_written(3);tm.output_metrics->set_records_written(4);
    check(tm.input_metrics->bytes_read()==2 && tm.input_metrics->records_read()==3 && tm.output_metrics->bytes_written()==2 && tm.output_metrics->records_written()==4,"source input/output mutation oracle");
    // Opaque block roles remain uninstantiated; this exercises tuple collection
    // identity/order, not native block-manager integration.
    tm.inc_updated_block_statuses({{}, {}});tm.inc_updated_block_statuses({{}, {}});auto snapshot=tm.updated_block_statuses();snapshot.clear();check(tm.updated_block_statuses().size()==2,"block observation snapshot does not alias mutable storage");
    u::CollectionAccumulator<int> acc;acc.add(1);acc.add(2);auto copied=acc.copy();auto zero=acc.copy_and_reset();check(copied->value()==std::vector<int>({1,2}) && zero->is_zero(),"source collection copy/reset oracle");
    acc.merge(acc);check(acc.value()==std::vector<int>({1,2,1,2}),"self merge uses source immutable snapshot and reentrant monitor");copied->reset();check(acc.value().size()==4 && !copied->metadata(),"collection copy values/metadata isolated");
}
void temporary_metrics() {
    e::TaskMetrics no_dependencies;no_dependencies.shuffle_read_metrics->inc_records_read(9);no_dependencies.merge_shuffle_read_metrics();check(no_dependencies.shuffle_read_metrics->records_read()==9,"no temporary metrics never reset existing counters");
    e::TaskMetrics tm;auto first=tm.create_temp_shuffle_read_metrics(),second=tm.create_temp_shuffle_read_metrics();
    using Increment=void (e::TempShuffleReadMetrics::*)(int64_t);
    using Read=int64_t (e::ShuffleReadMetrics::*)() const;
    const std::vector<std::pair<Increment,Read>> methods{
        {&e::TempShuffleReadMetrics::inc_remote_blocks_fetched,&e::ShuffleReadMetrics::remote_blocks_fetched},
        {&e::TempShuffleReadMetrics::inc_local_blocks_fetched,&e::ShuffleReadMetrics::local_blocks_fetched},
        {&e::TempShuffleReadMetrics::inc_remote_bytes_read,&e::ShuffleReadMetrics::remote_bytes_read},
        {&e::TempShuffleReadMetrics::inc_remote_bytes_read_to_disk,&e::ShuffleReadMetrics::remote_bytes_read_to_disk},
        {&e::TempShuffleReadMetrics::inc_local_bytes_read,&e::ShuffleReadMetrics::local_bytes_read},
        {&e::TempShuffleReadMetrics::inc_fetch_wait_time,&e::ShuffleReadMetrics::fetch_wait_time},
        {&e::TempShuffleReadMetrics::inc_records_read,&e::ShuffleReadMetrics::records_read},
        {&e::TempShuffleReadMetrics::inc_corrupt_merged_block_chunks,&e::ShuffleReadMetrics::corrupt_merged_block_chunks},
        {&e::TempShuffleReadMetrics::inc_merged_fetch_fallback_count,&e::ShuffleReadMetrics::merged_fetch_fallback_count},
        {&e::TempShuffleReadMetrics::inc_remote_merged_blocks_fetched,&e::ShuffleReadMetrics::remote_merged_blocks_fetched},
        {&e::TempShuffleReadMetrics::inc_local_merged_blocks_fetched,&e::ShuffleReadMetrics::local_merged_blocks_fetched},
        {&e::TempShuffleReadMetrics::inc_remote_merged_chunks_fetched,&e::ShuffleReadMetrics::remote_merged_chunks_fetched},
        {&e::TempShuffleReadMetrics::inc_local_merged_chunks_fetched,&e::ShuffleReadMetrics::local_merged_chunks_fetched},
        {&e::TempShuffleReadMetrics::inc_remote_merged_bytes_read,&e::ShuffleReadMetrics::remote_merged_bytes_read},
        {&e::TempShuffleReadMetrics::inc_local_merged_bytes_read,&e::ShuffleReadMetrics::local_merged_bytes_read},
        {&e::TempShuffleReadMetrics::inc_remote_reqs_duration,&e::ShuffleReadMetrics::remote_reqs_duration},
        {&e::TempShuffleReadMetrics::inc_remote_merged_reqs_duration,&e::ShuffleReadMetrics::remote_merged_reqs_duration},
    };
    const std::vector<int64_t> expected{11,22,33,44,55,66,77,88,99,110,121,132,143,154,165,176,187};
    check(methods.size()==17,"all seventeen source temporary fields");
    for (size_t i=0;i<methods.size();++i) { (first.get()->*methods[i].first)(int64_t(i+1));(second.get()->*methods[i].first)(int64_t(10*(i+1))); }
    tm.merge_shuffle_read_metrics();for (size_t i=0;i<methods.size();++i) check((tm.shuffle_read_metrics.get()->*methods[i].second)()==expected[i],"full temporary merge literal oracle");
    tm.merge_shuffle_read_metrics();for (size_t i=0;i<methods.size();++i) check((tm.shuffle_read_metrics.get()->*methods[i].second)()==expected[i],"repeated heartbeat merge does not double count historical values");
    second->inc_records_read(1);tm.merge_shuffle_read_metrics();check(tm.shuffle_read_metrics->records_read()==78 && tm.shuffle_read_metrics->total_blocks_fetched()==33 && tm.shuffle_read_metrics->total_bytes_read()==88,"later growth and source totals exclude merged metric extra counts");
    e::TaskMetrics literal;auto a=literal.create_temp_shuffle_read_metrics(),b=literal.create_temp_shuffle_read_metrics(),c=literal.create_temp_shuffle_read_metrics();a->inc_records_read(10);b->inc_records_read(10);a->inc_fetch_wait_time(1);b->inc_fetch_wait_time(2);c->inc_fetch_wait_time(3);literal.merge_shuffle_read_metrics();check(literal.shuffle_read_metrics->records_read()==20 && literal.shuffle_read_metrics->fetch_wait_time()==6,"TaskMetricsSuite 177-190 oracle");
}
void rebuild_and_task_delegation() {
    using Info=lemo::scheduler::AccumulableInfo;Context context;
    const std::string run="internal.metrics.executorRunTime";
    std::vector<Info> infos{
        {1,run,std::any(int64_t(3)),std::any(int64_t(999)),true,true},
        {2,{},std::any(std::string("ignored")),{},false,false},
        {3,std::string("unknown"),std::any(std::string("ignored")),{},false,false},
        {4,run,{},std::any(int64_t(999)),true,true},
        {5,run,std::any(int64_t(7)),{},true,true}
    };
    auto from_info=e::TaskMetrics::from_accumulator_infos(infos);check(from_info->executor_run_time()==7 && from_info->accumulators().size()==37 && !from_info->internal_accums()[2]->metadata(),"info path filters absence/unknown, last update sets, value/metadata ignored");
    bool bad=false;try { e::TaskMetrics::from_accumulator_infos({{1,run,std::any(std::string("bad")),{},true,true}}); } catch (const std::bad_any_cast &) { bad=true; }check(bad,"known malformed update is not silently ignored or converted");
    auto a=std::make_shared<u::LongAccumulator>(),b=std::make_shared<u::LongAccumulator>(),external=std::make_shared<u::LongAccumulator>();a->register_accumulator(context,run,true);b->register_accumulator(context,run,true);external->register_accumulator(context,"external");a->add(3);b->add(7);external->add(2);
    auto from_acc=e::TaskMetrics::from_accumulators({a,external,b,external});auto all=from_acc->accumulators();
    check(from_acc->executor_run_time()==10 && from_acc->internal_accums()[2]->id()==b->id() && all.size()==39 && all[37]==external && all[38]==external,"object path merges values, latest metadata and exact external duplicate identities/order");
    auto blocks=std::make_shared<u::CollectionAccumulator<e::TaskMetrics::UpdatedBlockStatus>>();blocks->register_accumulator(context,"internal.metrics.updatedBlockStatuses",true);blocks->add({{}, {}});
    check(e::TaskMetrics::from_accumulators({blocks})->updated_block_statuses().size()==1,"collection metric uses real typed merge");
    auto wrong=std::make_shared<u::CollectionAccumulator<int>>();wrong->register_accumulator(context,run,true);fails([&] { e::TaskMetrics::from_accumulators({wrong}); },"different input/output types");
    auto tm=e::TaskMetrics::empty();Task task(tm);lemo::TaskContext::set_task_context(&task);
    struct Unset { ~Unset() { lemo::TaskContext::unset(); } } unset;
    auto sent=external->write_replace();sent->read_object();check(tm->accumulators().back()==sent && tm->accumulators().size()==38,"actual TaskContextImpl delegates exact restored object to its TaskMetrics");
    Task unavailable({});fails([&] { unavailable.register_accumulator(external); },"TaskMetrics");
    u::AccumulatorContext::clear();
}
void external_locking() {
    e::TaskMetrics tm;auto value=std::make_shared<u::LongAccumulator>();tm.register_accumulator(value);
    check(tm.with_external_accums([&](const e::TaskMetrics::Accumulators &values) { return values.size()+tm.accumulators().size(); })==39,"source external read lock is reentrant");
    auto snapshot=tm.accumulators();tm.register_accumulator(value);check(snapshot.size()==38 && tm.accumulators().size()==39,"eager observation snapshot does not alias future append");
    fails([&] { tm.with_external_accums([](const auto &) -> int { throw std::runtime_error("read failure"); }); },"read failure");tm.register_accumulator(value);
    std::promise<void> release,a_entered,b_entered,writer_started,writer_finished;auto gate=release.get_future().share();
    auto read=[&](std::promise<void> &entered) { tm.with_external_accums([&](const auto &values) { entered.set_value();gate.wait();check(values.size()==3,"writer cannot append during locked reads");return values.size(); }); };
    std::thread a(read,std::ref(a_entered)),b(read,std::ref(b_entered));a_entered.get_future().wait();b_entered.get_future().wait();auto done=writer_finished.get_future();
    std::thread writer([&] { writer_started.set_value();tm.register_accumulator(value);writer_finished.set_value(); });writer_started.get_future().wait();
    const bool blocked=done.wait_for(std::chrono::milliseconds(20))==std::future_status::timeout;release.set_value();a.join();b.join();writer.join();
    check(blocked && tm.accumulators().size()==41,"simultaneous read callbacks exclude writer, then writer resumes");
}
}

TEST(TaskMetrics, StructureRegistration) {
    structure_registration();
}

TEST(TaskMetrics, ValuesAndCollection) {
    values_and_collection();
}

TEST(TaskMetrics, TemporaryMetrics) {
    temporary_metrics();
}

TEST(TaskMetrics, RebuildAndTaskDelegation) {
    rebuild_and_task_delegation();
}

TEST(TaskMetrics, ExternalLocking) {
    external_locking();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
