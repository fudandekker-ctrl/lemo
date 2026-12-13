#include "gtest_runner.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/shuffle_dependency.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include <iostream>
#include <string>
#include <type_traits>
namespace duckdb { class DataChunk; }
namespace {
using namespace lemo;
namespace r=rdd;
using Dep=r::ShuffleDependency<int32_t,duckdb::DataChunk,void,duckdb::DataChunk>;
static_assert(!std::is_copy_constructible<NativeShuffleHandle>::value &&
    !std::is_move_constructible<NativeShuffleHandle>::value,"registered native handle identity cannot be copied");
using Events=std::shared_ptr<std::vector<std::string>>;
void check(bool value,const char *text) { if (!value) throw std::runtime_error(text); }
template<class F> void rejects(F action,const char *text) {
    try { action(); } catch(const std::exception &error) {
        if (std::string(error.what()).find(text)!=std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected native Shuffle host refusal");
}
class Parent final : public r::RDD<duckdb::DataChunk> {
public:
    Parent(std::shared_ptr<NativeSparkContext> context,Events events) : RDD(std::move(context),{}),events_(std::move(events)) {}
    IteratorPtr compute(const r::Partition &,TaskContext &) const override { throw std::logic_error("metadata fixture has no native IO"); }
protected:
    Partitions get_partitions() const override { events_->push_back("partitions");return {}; }
private:
    const Events events_;
};
class Cleaner final : public ContextCleaner {
public:
    explicit Cleaner(Events events) : events_(std::move(events)) {}
    void register_shuffle_for_cleanup(const std::shared_ptr<const r::ShuffleDependencyNode> &dep) override {
        events_->push_back("cleaner");seen=dep;
    }
    std::weak_ptr<const r::ShuffleDependencyNode> seen;
private:
    const Events events_;
};
class Driver final : public shuffle::api::ShuffleDriverComponents {
public:
    explicit Driver(Events events) : events_(std::move(events)) {}
    std::map<std::string,std::string> initialize_application() override { throw std::logic_error("bootstrap is outside this registration fixture"); }
    void cleanup_application() override { throw std::logic_error("cleanup is outside this registration fixture"); }
    void register_shuffle(int32_t id) override {
        events_->push_back("driver");ids.push_back(id);if (fail) throw std::runtime_error("external driver failure");
    }
    bool fail=false;
    std::vector<int32_t> ids;
private:
    const Events events_;
};
// A deliberately misbound metadata view, never installed into an actual RDD.
class Probe final : public r::ShuffleDependencyNode {
public:
    Probe(std::shared_ptr<const Dep> dep,std::shared_ptr<r::RDDNode> parent,int32_t id)
        : dep_(std::move(dep)),parent_(std::move(parent)),id_(id) {}
    std::shared_ptr<r::RDDNode> shuffle_rdd() const override { return parent_; }
    int32_t shuffle_id() const override { return id_; }
    r::Partitioner::Ptr partitioner() const override { return dep_->partitioner(); }
    std::shared_ptr<shuffle::ShuffleHandle> shuffle_handle() const override { return {}; }
    std::shared_ptr<serializer::Serializer> serializer() const override { return {}; }
    bool has_key_ordering() const override { return false; }
    bool has_aggregator() const override { return false; }
    bool map_side_combine() const override { return false; }
    bool shuffle_merge_allowed() const override { return false; }
    const MergerLocations &get_merger_locs() const override { return locations_; }
    void set_merger_locs(MergerLocations) override { throw std::logic_error("misbinding probe"); }
    bool shuffle_merge_finalized() const override { return true; }
    std::shared_ptr<shuffle::ShuffleWriteProcessor> shuffle_writer_processor() const override { return {}; }
private:
    const std::shared_ptr<const Dep> dep_;
    const std::shared_ptr<r::RDDNode> parent_;
    const int32_t id_;
    const MergerLocations locations_;
};
auto capture() { return [] { return util::CallSite{"native Shuffle host test", "actual metadata registration test"}; }; }
Dep::Options roles() {
    Dep::Options options;
    options.serializer=std::shared_ptr<serializer::Serializer>{};
    options.shuffle_writer_processor=std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
    return options;
}
auto make_dep(const std::shared_ptr<NativeSparkContext> &context,const Events &events) {
    return Dep::create(std::make_shared<Parent>(context,events),std::make_shared<r::ConstantPartitioner>(),roles());
}
void declarations() {
    auto events=std::make_shared<std::vector<std::string>>();
    auto context=std::make_shared<NativeSparkContext>(capture(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto dep=make_dep(context,events);
    auto handle=std::dynamic_pointer_cast<NativeShuffleHandle>(dep->shuffle_handle());
    check(handle && handle->shuffle_id()==0 && handle->num_partitions()==1 && handle->dependency()==dep &&
        handle->partitioner()==dep->partitioner(),"actual immutable native declaration matches dependency");
    handle->validate(dep);
    check(*events==std::vector<std::string>{"partitions"} && !context->cleaner() && !context->push_based_shuffle_enabled(),
        "no-external policy permits only source optional registration without inventing driver IO");
    rejects([&] { context->shuffle_driver_components(); },"no full driver");
    rejects([&] { context->env(); },"environment is not connected");
    auto registration=context->shuffle_registration();
    rejects([&] { registration->register_shuffle(0,dep); },"unpublished dependency");
    auto other=std::make_shared<NativeSparkContext>(capture(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto foreign=std::make_shared<Parent>(other,events);
    auto probe=std::make_shared<Probe>(dep,foreign,0);
    rejects([&] { registration->register_shuffle(0,probe); },"another Context");
    auto wrong_id=std::make_shared<Probe>(dep,dep->shuffle_rdd(),9);
    rejects([&] { registration->register_shuffle(0,wrong_id); },"unpublished dependency");
    rejects([&] { handle->validate(probe); },"published dependency");
    auto next=make_dep(context,events);auto independent=make_dep(other,events);
    check(next->shuffle_id()==1 && independent->shuffle_id()==0,"actual per-Context Shuffle ID sequence");
    std::weak_ptr<NativeSparkContext> weak_context=context;
    next.reset();wrong_id.reset();probe.reset();registration.reset();dep.reset();context.reset();
    check(!handle->dependency() && weak_context.expired(),"handle does not retain dependency or Context and owns no registry entry");
    rejects([&] { handle->validate({}); },"published dependency");
}
void registration_hooks() {
    auto events=std::make_shared<std::vector<std::string>>();
    auto driver=std::make_shared<Driver>(events);auto cleaner=std::make_shared<Cleaner>(events);
    auto context=std::make_shared<NativeSparkContext>(capture(),NativeShuffleHostOptions(false,ExternalShuffleDriver(driver),cleaner));
    auto dep=make_dep(context,events);
    check(*events==std::vector<std::string>{"partitions","cleaner","driver"} && driver->ids==std::vector<int32_t>{0} &&
        cleaner->seen.lock()==dep && context->shuffle_driver_components()==driver,"original partition/cleaner/driver sequence uses required external owner");
    events->clear();driver->fail=true;
    rejects([&] { make_dep(context,events); },"external driver failure");
    check(cleaner->seen.expired() && driver->ids.back()==1 &&
        *events==std::vector<std::string>{"partitions","cleaner","driver"},"failed factory releases declaration and consumes ID without rollback");
    driver->fail=false;auto next=make_dep(context,events);check(next->shuffle_id()==2,"failed registration does not reuse Shuffle ID");
    events->clear();auto push=std::make_shared<NativeSparkContext>(capture(),NativeShuffleHostOptions(true,ExternalShuffleDriver(driver),cleaner));
    rejects([&] { make_dep(push,events); },"Push-based");
    check(*events==std::vector<std::string>{"partitions"},"actual push-enabled configuration rejects before later registration hooks");
}
void unsupported_without_host() {
    NativeSparkContext context(capture());
    rejects([&] { context.new_shuffle_id(); },"host is not connected");
    rejects([&] { context.shuffle_registration(); },"host is not connected");
    check(!context.cleaner(),"metadata-only native host has no installed cleaner");
    rejects([&] { context.register_shuffle_driver(0); },"host is not connected");
    rejects([&] { context.shuffle_driver_components(); },"host is not connected");
    rejects([&] { context.push_based_shuffle_enabled(); },"host is not connected");
    rejects([] { ExternalShuffleDriver driver({}); },"requires actual driver");
}
}

TEST(NativeShuffleHost, UnsupportedWithoutHost) {
    auto binding = util::ThreadContext::bind_root();
    unsupported_without_host();
}

TEST(NativeShuffleHost, Declarations) {
    auto binding = util::ThreadContext::bind_root();
    declarations();
}

TEST(NativeShuffleHost, RegistrationHooks) {
    auto binding = util::ThreadContext::bind_root();
    registration_hooks();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
