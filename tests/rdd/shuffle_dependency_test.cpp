#include "context_fixture.hpp"
#include "cspark/rdd/shuffle_dependency.hpp"
#include <algorithm>
#include <iostream>
#include <stdexcept>
#include <string>
namespace {
namespace r=cspark::rdd;
namespace s=cspark::shuffle;
using Dep=r::ShuffleDependency<int32_t,int64_t>;
static_assert(!std::is_copy_constructible<Dep>::value && !std::is_copy_assignable<Dep>::value,
    "registered dependency identity cannot be copied outside its factory");
static_assert(!std::is_move_constructible<Dep>::value && !std::is_move_assignable<Dep>::value,
    "registered dependency objects stay at a stable address");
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
    std::shared_ptr<s::ShuffleWriter> get_writer(const std::shared_ptr<s::ShuffleHandle> &,int64_t,cspark::TaskContext &,std::shared_ptr<s::ShuffleWriteMetricsReporter>) override {
        throw std::logic_error("control-only fixture has no writer");
    }
    std::shared_ptr<s::ShuffleReader> get_reader(const std::shared_ptr<s::ShuffleHandle> &,int32_t,int32_t,int32_t,int32_t,cspark::TaskContext &,std::shared_ptr<s::ShuffleReadMetricsReporter>) override {
        throw std::logic_error("control-only fixture has no reader");
    }
    bool unregister_shuffle(int32_t) override { throw std::logic_error("control-only fixture has no storage"); }
    std::shared_ptr<s::ShuffleBlockResolver> shuffle_block_resolver() const override { throw std::logic_error("control-only fixture has no resolver"); }
    void stop() override { events->push_back("stop"); }
    Events events;
    std::weak_ptr<const r::ShuffleDependencyNode> seen;
    bool fail=false,null_handle=false,wrong_id=false;
};
class Env final : public cspark::SparkEnv {
public:
    Env(Events events,std::shared_ptr<Manager> manager) : events(std::move(events)),manager(std::move(manager)) {}
    std::shared_ptr<cspark::serializer::Serializer> serializer() const override { events->push_back("default serializer");return {}; }
    std::shared_ptr<s::ShuffleManager> shuffle_manager() const override { return manager; }
    std::shared_ptr<s::ShuffleWriteProcessor> new_shuffle_write_processor() const override { events->push_back("default processor");return {}; }
    Events events;
    std::shared_ptr<Manager> manager;
};
class Cleaner final : public cspark::ContextCleaner {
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
class Context final : public cspark::test::RDDProvenanceContext {
public:
    Context() : events(std::make_shared<std::vector<std::string>>()),manager(std::make_shared<Manager>(events)),
        environment(std::make_shared<Env>(events,manager)),cleanup(std::make_shared<Cleaner>(events)),driver(std::make_shared<Driver>(events)) {}
    int32_t new_rdd_id() override { return rdd_id++; }
    int32_t new_shuffle_id() override { events->push_back("id");return shuffle_id++; }
    std::shared_ptr<cspark::SparkEnv> env() const override { return environment; }
    std::shared_ptr<cspark::ContextCleaner> cleaner() const override { return cleanup; }
    std::shared_ptr<s::api::ShuffleDriverComponents> shuffle_driver_components() const override { return driver; }
    bool push_based_shuffle_enabled() const override { events->push_back("push config");return push; }
    int32_t rdd_id=0,shuffle_id=0;bool push=false;
    Events events;std::shared_ptr<Manager> manager;std::shared_ptr<Env> environment;std::shared_ptr<Cleaner> cleanup;std::shared_ptr<Driver> driver;
};
class Parent final : public r::RDD<Dep::Pair> {
public:
    explicit Parent(std::shared_ptr<Context> context,Dependencies deps={}) : RDD(context,std::move(deps)),events(context->events) {}
    IteratorPtr compute(const r::Partition &,cspark::TaskContext &) const override { throw std::logic_error("control fixture cannot compute data"); }
    bool fail=false,barrier=false;Events events;
protected:
    bool get_is_barrier() const override { return barrier || r::RDD<Dep::Pair>::get_is_barrier(); }
    Partitions get_partitions() const override { events->push_back("partitions");if (fail) throw std::runtime_error("partition failure");return {}; }
};
// Explicit null roles are accepted by Spark's constructor. They are used only
// for this registration-state fixture, never claimed to be native IO bindings.
Dep::Options explicit_roles() {
    Dep::Options options;options.serializer=std::shared_ptr<cspark::serializer::Serializer>{};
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
    auto context=std::make_shared<Context>();auto parent=std::make_shared<Parent>(context);
    context->manager->wrong_id=true;rejects([&] { Dep::create(parent,partitioner(),explicit_roles()); },"invalid registration handle");
    context->events->clear();rejects([&] { Dep::create(parent,partitioner()); },"default shuffle serializer");
    check(*context->events==std::vector<std::string>{"default serializer"},"missing native default refuses before allocating/registering");
    auto options=explicit_roles();options.shuffle_writer_processor.reset();context->events->clear();
    rejects([&] { Dep::create(parent,partitioner(),options); },"default shuffle writer processor");
    check(*context->events==std::vector<std::string>{"default processor"},"explicit null serializer does not invoke its unused default");
}
} // namespace
int main() { try { normal();failures();std::cout<<"ShuffleDependency registration control contracts passed\n";return 0; }
    catch (const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; } }
