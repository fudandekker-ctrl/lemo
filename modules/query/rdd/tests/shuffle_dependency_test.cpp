#include "gtest_runner.hpp"
#include "context_fixture.hpp"
#include "lemo/rdd/shuffle_dependency.hpp"
#include <algorithm>
#include <iostream>
#include <stdexcept>
#include <string>
#include <type_traits>
namespace duckdb { class DataChunk; }
namespace {
namespace r=lemo::rdd;
namespace s=lemo::shuffle;
using Dep=r::ShuffleDependency<int32_t,int64_t>;
static_assert(!std::is_copy_constructible<Dep>::value && !std::is_copy_assignable<Dep>::value,
    "registered dependency identity cannot be copied outside its factory");
static_assert(!std::is_move_constructible<Dep>::value && !std::is_move_assignable<Dep>::value,
    "registered dependency objects stay at a stable address");
static_assert(std::is_same<Dep::CarrierType,Dep::Pair>::value, "two-argument API retains pair carrier");
using ThreeArgDep=r::ShuffleDependency<int32_t,int64_t,int64_t>;
static_assert(std::is_same<ThreeArgDep::CarrierType,ThreeArgDep::Pair>::value, "three-argument API retains pair carrier");
using BatchDep=r::ShuffleDependency<int32_t,duckdb::DataChunk,void,duckdb::DataChunk>;
static_assert(std::is_base_of<r::Dependency<duckdb::DataChunk>,BatchDep>::value, "native carrier is the actual typed dependency, not a pair bridge");
using Events=std::shared_ptr<std::vector<std::string>>;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const char *text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text)!=std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected shuffle registration refusal");
}
class Handle final : public s::ShuffleHandle {
public:
    explicit Handle(int32_t id) : ShuffleHandle(id) {}
};
class Manager final : public s::ShuffleManager {
public:
    explicit Manager(Events events) : events(std::move(events)) {}
    std::shared_ptr<s::ShuffleHandle> register_shuffle(int32_t id,const std::shared_ptr<const r::ShuffleDependencyNode> &dep) override {
        events->push_back("manager");seen=dep;
        check(dep->shuffle_id()==id && dep->shuffle_rdd() && dep->partitioner()->num_partitions()==7 && !dep->shuffle_handle(),
            "registration sees the actual dependency before its handle assignment");
        if (fail) throw std::runtime_error("register failure");
        if (null_handle) return {};
        return std::make_shared<Handle>(wrong_id?id+1:id);
    }
    std::shared_ptr<s::ShuffleWriter> get_writer(const std::shared_ptr<s::ShuffleHandle> &,int64_t,lemo::TaskContext &,std::shared_ptr<s::ShuffleWriteMetricsReporter>) override {
        throw std::logic_error("control-only fixture has no writer");
    }
    std::shared_ptr<s::ShuffleReader> get_reader(const std::shared_ptr<s::ShuffleHandle> &,int32_t,int32_t,int32_t,int32_t,lemo::TaskContext &,std::shared_ptr<s::ShuffleReadMetricsReporter>) override {
        throw std::logic_error("control-only fixture has no reader");
    }
    bool unregister_shuffle(int32_t) override { throw std::logic_error("control-only fixture has no storage"); }
    std::shared_ptr<s::ShuffleBlockResolver> shuffle_block_resolver() const override { throw std::logic_error("control-only fixture has no resolver"); }
    void stop() override { events->push_back("stop"); }
    Events events;
    std::weak_ptr<const r::ShuffleDependencyNode> seen;
    bool fail=false,null_handle=false,wrong_id=false;
};
class Env final : public lemo::SparkEnv {
public:
    Env(Events events,std::shared_ptr<Manager> manager) : events(std::move(events)),manager(std::move(manager)) {}
    std::shared_ptr<lemo::serializer::Serializer> serializer() const override { events->push_back("default serializer");return {}; }
    std::shared_ptr<s::ShuffleManager> shuffle_manager() const override { return manager; }
    std::shared_ptr<s::ShuffleWriteProcessor> new_shuffle_write_processor() const override { events->push_back("default processor");return {}; }
    Events events;
    std::shared_ptr<Manager> manager;
};
class Cleaner final : public lemo::ContextCleaner {
public:
    explicit Cleaner(Events events) : events(std::move(events)) {}
    void register_shuffle_for_cleanup(const std::shared_ptr<const r::ShuffleDependencyNode> &dep) override {
        events->push_back("cleaner");seen=dep;
        if (fail) throw std::runtime_error("cleaner failure");
    }
    Events events;
    std::weak_ptr<const r::ShuffleDependencyNode> seen;
    bool fail=false;
};
class Driver final : public s::api::ShuffleDriverComponents {
public:
    explicit Driver(Events events) : events(std::move(events)) {}
    std::map<std::string,std::string> initialize_application() override { return {}; }
    void cleanup_application() override {}
    void register_shuffle(int32_t) override { events->push_back("driver");if (fail) throw std::runtime_error("driver failure"); }
    Events events;bool fail=false;
};
class Context final : public lemo::test::RDDProvenanceContext {
public:
    Context() : events(std::make_shared<std::vector<std::string>>()),manager(std::make_shared<Manager>(events)),
        environment(std::make_shared<Env>(events,manager)),cleanup(std::make_shared<Cleaner>(events)),driver(std::make_shared<Driver>(events)) {}
    int32_t new_rdd_id() override { return rdd_id++; }
    int32_t new_shuffle_id() override { events->push_back("id");return shuffle_id++; }
    std::shared_ptr<lemo::SparkEnv> env() const override { return environment; }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override { return cleanup; }
    std::shared_ptr<s::api::ShuffleDriverComponents> shuffle_driver_components() const override { return driver; }
    bool push_based_shuffle_enabled() const override { events->push_back("push config");return push; }
    int32_t rdd_id=0,shuffle_id=0;bool push=false;
    Events events;std::shared_ptr<Manager> manager;std::shared_ptr<Env> environment;std::shared_ptr<Cleaner> cleanup;std::shared_ptr<Driver> driver;
};
class Parent final : public r::RDD<Dep::Pair> {
public:
    explicit Parent(std::shared_ptr<Context> context,Dependencies deps={}) : RDD(context,std::move(deps)),events(context->events) {}
    IteratorPtr compute(const r::Partition &,lemo::TaskContext &) const override { throw std::logic_error("control fixture cannot compute data"); }
    bool fail=false,barrier=false;Events events;
protected:
    bool get_is_barrier() const override { return barrier || r::RDD<Dep::Pair>::get_is_barrier(); }
    Partitions get_partitions() const override { events->push_back("partitions");if (fail) throw std::runtime_error("partition failure");return {}; }
};
// Registration-only host: no full ShuffleManager, serializer, writer or reader
// exists. An incomplete DataChunk is sufficient because this control fixture
// never constructs values, iterates rows or performs native computation.
class Registration final : public s::ShuffleRegistration {
public:
    explicit Registration(Events events) : events(std::move(events)) {}
    std::shared_ptr<s::ShuffleHandle> register_shuffle(int32_t id,
        const std::shared_ptr<const r::ShuffleDependencyNode> &dep) override {
        events->push_back("registration");seen=dep;
        check(dep->shuffle_id()==id && dep->shuffle_rdd() && !dep->shuffle_handle(),
            "batch registration sees actual unpublished dependency");
        if (fail) throw std::runtime_error("batch register failure");
        return std::make_shared<Handle>(id);
    }
    Events events;
    std::weak_ptr<const r::ShuffleDependencyNode> seen;
    bool fail=false;
};
class BatchContext final : public lemo::test::RDDProvenanceContext {
public:
    BatchContext() : events(std::make_shared<std::vector<std::string>>()),
        registration(std::make_shared<Registration>(events)),driver(std::make_shared<Driver>(events)) {}
    int32_t new_rdd_id() override { return rdd_id++; }
    int32_t new_shuffle_id() override { events->push_back("id");return shuffle_id++; }
    std::shared_ptr<s::ShuffleRegistration> shuffle_registration() const override { return registration; }
    std::shared_ptr<lemo::SparkEnv> env() const override {
        ++env_calls;throw std::logic_error("batch host has no full SparkEnv");
    }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override { return {}; }
    std::shared_ptr<s::api::ShuffleDriverComponents> shuffle_driver_components() const override { return driver; }
    bool push_based_shuffle_enabled() const override { events->push_back("push config");return false; }
    int32_t rdd_id=0,shuffle_id=0;
    mutable int32_t env_calls=0;
    Events events;
    std::shared_ptr<Registration> registration;
    std::shared_ptr<Driver> driver;
};
class BatchParent final : public r::RDD<duckdb::DataChunk> {
public:
    explicit BatchParent(std::shared_ptr<BatchContext> context) : RDD(context,{}),events(context->events) {}
    IteratorPtr compute(const r::Partition &,lemo::TaskContext &) const override {
        throw std::logic_error("metadata carrier fixture cannot compute batches");
    }
protected:
    Partitions get_partitions() const override { events->push_back("partitions");return {}; }
private:
    Events events;
};
void native_carrier() {
    auto context=std::make_shared<BatchContext>();auto parent=std::make_shared<BatchParent>(context);
    BatchDep::Options options;
    options.serializer=std::shared_ptr<lemo::serializer::Serializer>{};
    options.shuffle_writer_processor=std::shared_ptr<s::ShuffleWriteProcessor>{};
    auto dep=BatchDep::create(parent,std::make_shared<r::ConstantPartitioner>(),options);
    check(context->env_calls==0 && *context->events==std::vector<std::string>{"id","registration","partitions","push config","driver"},
        "explicit native roles use only actual narrow registration in original order");
    check(dep->rdd()==parent && dep->rdd_node()==parent && dep->shuffle_rdd()==parent &&
        context->registration->seen.lock().get()==dep.get() && !dep->serializer() && !dep->shuffle_writer_processor(),
        "batch typed and erased identity is preserved without fake codec or Task services");
    check(!dep->shuffle_merge_allowed() && dep->shuffle_merge_finalized(),"batch shares original merge state");
    const auto handle=dep->shuffle_handle();dep.reset();
    check(context->registration->seen.expired() && handle->shuffle_id()==0,"registration handle does not retain batch dependency");
    context->events->clear();context->registration->fail=true;
    rejects([&] { BatchDep::create(parent,std::make_shared<r::ConstantPartitioner>(),options); },"batch register failure");
    check(*context->events==std::vector<std::string>{"id","registration"} && context->registration->seen.expired(),
        "native registration exception does not publish dependency or advance to later hooks");
    context->events->clear();context->registration.reset();
    rejects([&] { BatchDep::create(parent,std::make_shared<r::ConstantPartitioner>(),options); },"requires its shuffle manager");
    check(*context->events==std::vector<std::string>{"id"},"absent narrow registration fails after consuming source ID");
    context->events->clear();options.serializer.reset();
    rejects([&] { BatchDep::create(parent,std::make_shared<r::ConstantPartitioner>(),options); },"batch host has no full SparkEnv");
    check(context->env_calls==1 && context->events->empty(),"missing native explicit role still requests original default before ID allocation");
}
// Explicit null roles are accepted by Spark's constructor. They are used only
// for this registration-state fixture, never claimed to be native IO bindings.
Dep::Options explicit_roles() {
    Dep::Options options;options.serializer=std::shared_ptr<lemo::serializer::Serializer>{};
    options.shuffle_writer_processor=std::shared_ptr<s::ShuffleWriteProcessor>{};return options;
}
auto partitioner() { return std::make_shared<r::PartitionIdPassthrough>(7); }
void normal() {
    auto context=std::make_shared<Context>();auto parent=std::make_shared<Parent>(context);auto part=partitioner();
    auto dep=Dep::create(parent,part,explicit_roles());
    check(*context->events==std::vector<std::string>{"id","manager","partitions","push config","cleaner","driver"},"source registration order");
    check(dep->rdd()==parent && dep->rdd_node()==parent && dep->partitioner()==part && dep->shuffle_handle()->shuffle_id()==0 &&
        context->manager->seen.lock().get()==dep.get() && context->cleanup->seen.lock().get()==dep.get(),"typed/erased bridges preserve actual object identity");
    check(!dep->serializer() && !dep->shuffle_writer_processor() && !dep->has_key_ordering() && !dep->has_aggregator() && !dep->map_side_combine() &&
        dep->key_class_name()==typeid(int32_t).name() && dep->value_class_name()==typeid(int64_t).name() && !dep->combiner_class_name(),"constructor roles and C++ type navigation, no invented IO");
    check(!dep->shuffle_merge_allowed() && !dep->shuffle_merge_enabled() && dep->shuffle_merge_finalized() && !dep->is_shuffle_merge_finalized_marked(),"source disabled merge state is distinct from marked finalization");
    {
        parent->barrier=true;
        auto consumer=std::make_shared<Parent>(context,r::RDDNode::Dependencies{dep});
        check(parent->is_barrier() && !consumer->is_barrier() &&
            consumer->output_deterministic_level()==r::DeterministicLevel::UNORDERED,
            "actual registered ShuffleDependency is classified through its erased role without reading data");
    }
    rejects([&] { dep->set_merger_locs({}); },"merge allowed");
    dep->set_shuffle_merge_allowed(true);
    // The source predicate only inspects nonempty Seq, so a typed null location
    // suffices for control-state assertions; no merger address or IO is faked.
    dep->set_merger_locs({{}});check(dep->shuffle_merge_enabled() && !dep->shuffle_merge_finalized(),"enabled merge needs explicit finalization");
    check(dep->inc_push_completed(2)==1 && dep->inc_push_completed(2)==1 && dep->inc_push_completed(-1)==2,"deduplicate source map indices including raw 32-bit values");
    dep->mark_shuffle_merge_finalized();check(dep->shuffle_merge_finalized(),"marked finalized merge");
    dep->new_shuffle_merge_state();check(dep->shuffle_merge_allowed() && dep->shuffle_merge_id()==1 && dep->get_merger_locs().empty() &&
        !dep->get_finalize_task() && !dep->is_shuffle_merge_finalized_marked() && dep->inc_push_completed(2)==1 && dep->shuffle_merge_finalized(),"new merge state resets source fields without cancelling a future or starting IO");
    auto handle=dep->shuffle_handle();std::weak_ptr<Parent> weak_parent=parent;dep.reset();parent.reset();
    check(context->manager->seen.expired() && context->cleanup->seen.expired() && weak_parent.expired() && handle->shuffle_id()==0,
        "native-style opaque handle alone does not introduce the optional BaseShuffleHandle dependency cycle");
    auto no_cleaner=std::make_shared<Context>();no_cleaner->cleanup.reset();
    auto no_cleaner_dep=Dep::create(std::make_shared<Parent>(no_cleaner),partitioner(),explicit_roles());
    check(no_cleaner_dep->shuffle_handle() && *no_cleaner->events==std::vector<std::string>{"id","manager","partitions","push config","driver"},
        "source absent cleaner still registers driver components");
}
void failures() {
    for (int scenario=0;scenario<7;++scenario) {
        auto context=std::make_shared<Context>();auto parent=std::make_shared<Parent>(context);auto options=explicit_roles();
        if (scenario==0) options.map_side_combine=true;
        if (scenario==1) context->manager->fail=true;
        if (scenario==2) parent->fail=true;
        if (scenario==3) context->push=true;
        if (scenario==4) context->cleanup->fail=true;
        if (scenario==5) context->driver->fail=true;
        if (scenario==6) context->manager->null_handle=true;
        const char *errors[]={"without Aggregator","register failure","partition failure","Push-based","cleaner failure","driver failure","invalid registration handle"};
        rejects([&] { Dep::create(parent,partitioner(),options); },errors[scenario]);
        check(context->manager->seen.expired(),"failed factory releases the unpublished dependency");
        check(context->shuffle_id==(scenario==0?0:1),"failure preserves source ID consumption order without reusing IDs");
        if (scenario<5) check(std::find(context->events->begin(),context->events->end(),"driver")==context->events->end(),"failure never reaches later driver registration");
    }
    {
        auto context=std::make_shared<Context>();auto parent=std::make_shared<Parent>(context);
        context->environment.reset();
        rejects([&] { Dep::create(parent,partitioner(),explicit_roles()); },"requires its registration environment");
        check(*context->events==std::vector<std::string>{"id"},"default registration retains missing-env failure order");
    }
    {
        auto context=std::make_shared<Context>();auto parent=std::make_shared<Parent>(context);
        context->environment->manager.reset();
        rejects([&] { Dep::create(parent,partitioner(),explicit_roles()); },"requires its shuffle manager");
        check(*context->events==std::vector<std::string>{"id"},"default registration retains missing-manager failure order");
    }
    {
        auto context=std::make_shared<Context>();auto parent=std::make_shared<Parent>(context);
        context->driver.reset();
        rejects([&] { Dep::create(parent,partitioner(),explicit_roles()); },"requires its driver components");
        check(*context->events==std::vector<std::string>{"id","manager","partitions","push config","cleaner"},
            "default driver registration hook preserves original null-driver failure timing");
    }
    auto context=std::make_shared<Context>();auto parent=std::make_shared<Parent>(context);
    context->manager->wrong_id=true;rejects([&] { Dep::create(parent,partitioner(),explicit_roles()); },"invalid registration handle");
    context->events->clear();rejects([&] { Dep::create(parent,partitioner()); },"default shuffle serializer");
    check(*context->events==std::vector<std::string>{"default serializer"},"missing native default refuses before allocating/registering");
    auto options=explicit_roles();options.shuffle_writer_processor.reset();context->events->clear();
    rejects([&] { Dep::create(parent,partitioner(),options); },"default shuffle writer processor");
    check(*context->events==std::vector<std::string>{"default processor"},"explicit null serializer does not invoke its unused default");
}
} // namespace

TEST(ShuffleDependency, Normal) {
    normal();
}

TEST(ShuffleDependency, Failures) {
    failures();
}

TEST(ShuffleDependency, NativeCarrier) {
    native_carrier();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
