#include "gtest_runner.hpp"
#include "lemo/rdd/shuffle_write_processor.hpp"
#include "lemo/rdd/shuffle_dependency.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include <iostream>
#include <type_traits>
namespace {
namespace s=lemo::shuffle;
namespace r=lemo::rdd;
using Events=std::vector<std::string>;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
class Context final : public lemo::TaskContextImpl {
public:
    explicit Context(std::shared_ptr<lemo::executor::TaskMetrics> metrics={}) : TaskContextImpl(4,2,7,1234567890123LL,3,11,{},std::make_shared<LocalProperties>(),{},std::move(metrics),2) {}
    std::vector<std::shared_ptr<lemo::metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("not used"); }
    void register_accumulator(std::shared_ptr<lemo::util::AccumulatorV2Node>) override { throw std::logic_error("not used"); }
};
class Handle final : public s::ShuffleHandle { public: Handle() : ShuffleHandle(29) {} };
class Dependency final : public r::ShuffleDependencyNode {
public:
    bool allowed=false,finalized=true;
    std::shared_ptr<s::ShuffleHandle> handle=std::make_shared<Handle>();
    MergerLocations locations;
    std::shared_ptr<r::RDDNode> shuffle_rdd() const override { throw std::logic_error("not used"); }
    int32_t shuffle_id() const override { return 29; }
    r::Partitioner::Ptr partitioner() const override { throw std::logic_error("not used"); }
    std::shared_ptr<s::ShuffleHandle> shuffle_handle() const override { return handle; }
    std::shared_ptr<lemo::serializer::Serializer> serializer() const override { throw std::logic_error("not used"); }
    bool has_key_ordering() const override { return false; }
    bool has_aggregator() const override { return false; }
    bool map_side_combine() const override { return false; }
    bool shuffle_merge_allowed() const override { return allowed; }
    bool shuffle_merge_finalized() const override { return finalized; }
    const MergerLocations &get_merger_locs() const override { return locations; }
    void set_merger_locs(MergerLocations value) override { locations=std::move(value); }
    std::shared_ptr<s::ShuffleWriteProcessor> shuffle_writer_processor() const override { throw std::logic_error("not used"); }
};
class Status final : public lemo::scheduler::MapStatus {
public:
    std::shared_ptr<const lemo::storage::BlockManagerId> location() const override { return {}; }
    void update_location(std::shared_ptr<const lemo::storage::BlockManagerId>) override { throw std::logic_error("not used"); }
    int64_t get_size_for_block(int32_t) const override { return 64; }
    int64_t map_id() const override { return 1234567890123LL; }
};
class Reporter final : public s::ShuffleWriteMetricsReporter {
public:
    int64_t bytes=0,records=0,time=0;
    void inc_bytes_written(int64_t v) override { bytes+=v; }
    void inc_records_written(int64_t v) override { records+=v; }
    void inc_write_time(int64_t v) override { time+=v; }
    void dec_bytes_written(int64_t v) override { bytes-=v; }
    void dec_records_written(int64_t v) override { records-=v; }
};
class Input final : public lemo::Iterator<int> {
public:
    int remaining=2;
    bool has_next() override { return remaining>0; }
    std::shared_ptr<int> next() override { if (!has_next()) throw std::out_of_range("exhausted");return std::make_shared<int>(remaining--); }
};
class Writer final : public s::ShuffleWriter {
public:
    explicit Writer(Events &events) : events(events) {}
    Events &events;
    std::exception_ptr failure;
    bool fail_write=false,fail_success=false,fail_cleanup=false,none=false;
    std::shared_ptr<Status> status=std::make_shared<Status>();
    std::weak_ptr<s::ShuffleWriteMetricsReporter> reporter;
    void write(lemo::IteratorNode &input) override {
        events.push_back("write");
        if (fail_write) std::rethrow_exception(failure);
        auto &typed=dynamic_cast<lemo::Iterator<int> &>(input);
        while (typed.has_next()) { check(bool(typed.next()),"typed input lease");reporter.lock()->inc_records_written(1); }
    }
    std::shared_ptr<lemo::scheduler::MapStatus> stop(bool success) override {
        events.push_back(success?"success":"failure");
        auto alive=reporter.lock();check(bool(alive),"reporter remains alive through all writer cleanup");alive->inc_write_time(1);
        if (success && fail_success) std::rethrow_exception(failure);
        if (!success && fail_cleanup) throw std::runtime_error("secondary cleanup");
        return success && !none?status:nullptr;
    }
    std::vector<int64_t> get_partition_lengths() const override { throw std::logic_error("push disabled must not request lengths"); }
};
class Manager final : public s::ShuffleManager {
public:
    explicit Manager(Events &events) : events(events),writer(std::make_shared<Writer>(events)) {}
    Events &events;
    std::shared_ptr<Writer> writer;
    std::weak_ptr<s::ShuffleWriteMetricsReporter> reporter;
    std::exception_ptr failure;
    bool fail_get=false;
    std::shared_ptr<s::ShuffleHandle> expected_handle;
    lemo::TaskContext *expected_context=nullptr;
    std::shared_ptr<s::ShuffleHandle> register_shuffle(int32_t,const std::shared_ptr<const r::ShuffleDependencyNode> &) override { throw std::logic_error("not used"); }
    std::shared_ptr<s::ShuffleWriter> get_writer(const std::shared_ptr<s::ShuffleHandle> &handle,int64_t id,lemo::TaskContext &context,std::shared_ptr<s::ShuffleWriteMetricsReporter> metrics) override {
        events.push_back("get");
        check(handle==expected_handle && id==1234567890123LL && &context==expected_context && reporter.lock()==metrics,"exact handle/mapId/context/custom reporter passed to manager");
        if (fail_get) std::rethrow_exception(failure);
        writer->reporter=reporter;return writer;
    }
    std::shared_ptr<s::ShuffleReader> get_reader(const std::shared_ptr<s::ShuffleHandle> &,int32_t,int32_t,int32_t,int32_t,lemo::TaskContext &,std::shared_ptr<s::ShuffleReadMetricsReporter>) override { throw std::logic_error("not used"); }
    bool unregister_shuffle(int32_t) override { throw std::logic_error("not used"); }
    std::shared_ptr<s::ShuffleBlockResolver> shuffle_block_resolver() const override { throw std::logic_error("push disabled must not resolve blocks"); }
    void stop() override { throw std::logic_error("not used"); }
};
class Env final : public lemo::SparkEnv {
public:
    explicit Env(Events &events) : events(events),manager(std::make_shared<Manager>(events)) {}
    Events &events;
    std::shared_ptr<Manager> manager;
    bool fail=false;
    std::shared_ptr<lemo::serializer::Serializer> serializer() const override { throw std::logic_error("not used"); }
    std::shared_ptr<s::ShuffleManager> shuffle_manager() const override { events.push_back("env");if (fail) throw std::runtime_error("env failure");return manager; }
    std::shared_ptr<s::ShuffleWriteProcessor> new_shuffle_write_processor() const override { throw std::logic_error("not used"); }
};
class Processor final : public s::ShuffleWriteProcessor {
public:
    explicit Processor(std::shared_ptr<Env> env) : ShuffleWriteProcessor(env),env(std::move(env)) {}
    std::shared_ptr<Env> env;
    bool fail=false,null_reporter=false;
protected:
    std::shared_ptr<s::ShuffleWriteMetricsReporter> create_metrics_reporter(lemo::TaskContext &) override {
        env->events.push_back("reporter");if (fail) throw std::runtime_error("reporter failure");
        if (null_reporter) return {};
        auto reporter=std::make_shared<Reporter>();env->manager->reporter=reporter;return reporter;
    }
};
void lifecycle() {
    static_assert(std::is_abstract_v<s::ShuffleWriter> && std::is_abstract_v<s::ShuffleReadMetricsReporter> && std::is_abstract_v<lemo::scheduler::MapStatus>);
    for (int scenario=0;scenario<8;++scenario) {
        Events events;auto env=std::make_shared<Env>(events);Processor processor(env);Context context;Dependency dep;Input input;
        auto manager=env->manager;manager->expected_handle=dep.handle;manager->expected_context=&context;
        auto writer=manager->writer;const auto original=std::make_exception_ptr(std::runtime_error("original writer failure"));writer->failure=original;manager->failure=original;
        if (scenario==1) writer->fail_write=true;
        if (scenario==2) writer->fail_success=true;
        if (scenario==3) { writer->fail_write=true;writer->fail_cleanup=true; }
        if (scenario==4) writer->none=true;
        if (scenario==5) manager->fail_get=true;
        if (scenario==6) processor.fail=true;
        if (scenario==7) env->fail=true;
        std::exception_ptr caught;
        std::shared_ptr<lemo::scheduler::MapStatus> status;
        try { status=processor.write(input,dep,1234567890123LL,7,context); }
        catch (...) { caught=std::current_exception(); }
        if (scenario==0) check(!caught && status==writer->status && input.remaining==0 && events==Events({"env","reporter","get","write","success"}),"normal writer lifecycle returns original candidate MapStatus");
        if (scenario>=1 && scenario<=3) check(caught==original,"original writer exception identity survives cleanup");
        if (scenario==1 || scenario==3) check(events==Events({"env","reporter","get","write","failure"}),"failed write is stopped without successful output");
        if (scenario==2 || scenario==4) check(caught && events==Events({"env","reporter","get","write","success","failure"}),"stop(true) throw or None also stops false");
        if (scenario==5) check(caught==original && events==Events({"env","reporter","get"}),"get failure has no acquired writer cleanup");
        if (scenario==6) check(caught && events==Events({"env","reporter"}),"reporter failure has no writer");
        if (scenario==7) check(caught && events==Events({"env"}),"environment failure has no writer");
        check(manager->reporter.expired(),"per-write reporter is released after return or failure");
    }
}
void default_metrics() {
    Events events;auto env=std::make_shared<Env>(events);auto metrics=lemo::executor::TaskMetrics::empty();Context context(metrics);Dependency dep;Input input;
    env->manager->expected_handle=dep.handle;env->manager->expected_context=&context;env->manager->reporter=metrics->shuffle_write_metrics;
    s::ShuffleWriteProcessor processor(env);auto status=processor.write(input,dep,1234567890123LL,7,context);
    check(status==env->manager->writer->status && events==Events({"env","get","write","success"}),"source default reporter follows normal writer lifecycle");
    check(metrics->shuffle_write_metrics->records_written()==2 && metrics->shuffle_write_metrics->write_time()==1,"default reporter is exact TaskMetrics object, no second counters");
}
void refusals() {
    Events events;auto env=std::make_shared<Env>(events);Context context;Dependency dep;Input input;
    s::ShuffleWriteProcessor base(env);
    bool refused=false;try { base.write(input,dep,1,7,context); } catch (const std::logic_error &e) { refused=std::string(e.what()).find("TaskMetrics")!=std::string::npos; }
    check(refused && events==Events({"env"}) && input.remaining==2,"missing default metrics refuses before writer or input consumption");
    Processor processor(env);
    for (const auto state : {std::pair<bool,bool>{true,true},{false,false}}) {
        events.clear();dep.allowed=state.first;dep.finalized=state.second;refused=false;
        try { processor.write(input,dep,1,7,context); } catch (const std::logic_error &e) { refused=std::string(e.what()).find("push backend")!=std::string::npos; }
        check(refused && events.empty() && input.remaining==2,"unimplemented push refuses before native effects");
    }
}
} // namespace

TEST(ShuffleWriteProcessor, Lifecycle) {
    lifecycle();
}

TEST(ShuffleWriteProcessor, DefaultMetrics) {
    default_metrics();
}

TEST(ShuffleWriteProcessor, Refusals) {
    refusals();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
