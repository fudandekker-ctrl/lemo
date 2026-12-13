#include "gtest_runner.hpp"
#include "context_fixture.hpp"
#include "lemo/rdd/rdd.hpp"
#include <iostream>
#include <map>
namespace {
namespace r=lemo::rdd;
using Level=lemo::storage::StorageLevel;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &message) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message)!=std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected persistence refusal");
}
class Task final : public lemo::TaskContextImpl {
public:
    Task() : TaskContextImpl(1,0,0,7,0,1,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<lemo::metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("not used"); }
    void register_accumulator(std::shared_ptr<lemo::util::AccumulatorV2Node>) override { throw std::logic_error("not used"); }
};
class Split final : public r::Partition { public: int32_t index() const override { return 0; } };
class Data final : public r::RDD<int> {
public:
    explicit Data(std::shared_ptr<lemo::SparkContext> context) : RDD(std::move(context),{}) {}
    IteratorPtr compute(const r::Partition &,lemo::TaskContext &) const override {
        ++computes;throw std::runtime_error("original compute marker");
    }
    mutable int computes=0;
protected:
    Partitions get_partitions() const override { return {std::make_shared<Split>()}; }
};
using Events=std::shared_ptr<std::vector<std::string>>;
class Cleaner final : public lemo::ContextCleaner {
public:
    explicit Cleaner(Events events) : events(std::move(events)) {}
    Events events;
    std::weak_ptr<r::RDDNode> seen;
    bool fail=false;
    void register_rdd_for_cleanup(const std::shared_ptr<r::RDDNode> &rdd) override {
        events->push_back("cleanup registration");seen=rdd;
        check(std::dynamic_pointer_cast<Data>(rdd)->get_storage_level()->equals(*Level::none()),"cleanup registered before level mutation");
        if (fail) throw std::runtime_error("cleaner failure");
    }
    void register_shuffle_for_cleanup(const std::shared_ptr<const r::ShuffleDependencyNode> &) override { throw std::logic_error("not used"); }
};
class Context final : public lemo::test::RDDProvenanceContext {
public:
    Context() : cleanup(std::make_shared<Cleaner>(events)) {}
    Events events=std::make_shared<std::vector<std::string>>();
    std::shared_ptr<Cleaner> cleanup;
    std::map<int32_t,std::weak_ptr<r::RDDNode>> registered;
    bool fail_cleaner=false,fail_persist=false,fail_remove=false,blocking=false;
    int32_t next=0;
    int32_t new_rdd_id() override { return next++; }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override {
        events->push_back("cleaner lookup");if (fail_cleaner) throw std::runtime_error("cleaner lookup failure");return cleanup;
    }
    void persist_rdd(const std::shared_ptr<r::RDDNode> &rdd) override {
        events->push_back("persist registration");
        check(std::dynamic_pointer_cast<Data>(rdd)->get_storage_level()->equals(*Level::none()),"persistence registered before level mutation");
        registered[rdd->id()]=rdd;
        if (fail_persist) throw std::runtime_error("persist failure");
    }
    void unpersist_rdd(int32_t id,bool wait) override {
        events->push_back("remove");blocking=wait;
        if (fail_remove) throw std::runtime_error("remove failure");
        registered.erase(id);
    }
};
void lifecycle() {
    auto context=std::make_shared<Context>();auto rdd=std::make_shared<Data>(context);Task task;Split split;
    check(&rdd->cache()==rdd.get() && rdd->get_storage_level()==Level::memory_only(),"cache returns same RDD and chooses source MEMORY_ONLY");
    check(*context->events==std::vector<std::string>({"cleaner lookup","cleanup registration","persist registration"}) && context->registered.at(rdd->id()).lock()==rdd && context->cleanup->seen.lock()==rdd,"cleanup then exact-object registration occur before marking");
    context->events->clear();auto same_value=Level::memory_only()->clone();
    check(&rdd->persist(same_value)==rdd.get() && context->events->empty() && rdd->get_storage_level()==same_value,"equal descriptor reassignment needs no second registration");
    rejects([&] { rdd->persist(Level::disk_only()); },"Cannot change storage level");
    check(context->events->empty() && rdd->get_storage_level()==same_value,"different nonlocal level cannot silently replace existing storage");
    rejects([&] { rdd->iterator(split,task); },"native BlockManager");
    check(rdd->computes==0,"marked RDD selects unsupported cache path without falling back to original compute");
    check(&rdd->unpersist(true)==rdd.get() && context->blocking && context->registered.empty() && rdd->get_storage_level()==Level::none(),"unpersist delegates identity/blocking then clears level");
    rejects([&] { rdd->iterator(split,task); },"original compute marker");check(rdd->computes==1,"unpersisted RDD returns to original noncache selection");
    context->events->clear();rdd->persist();
    check(context->events->size()==3,"persist again after unpersist registers again");
    std::weak_ptr<Data> weak=rdd;rdd.reset();
    check(weak.expired() && context->cleanup->seen.expired() && context->registered.begin()->second.expired(),"source weak registrations create no RDD/context ownership cycle");
}
void failure_order() {
    for (int phase=0;phase<3;++phase) {
        auto context=std::make_shared<Context>();auto rdd=std::make_shared<Data>(context);
        context->fail_cleaner=phase==0;context->cleanup->fail=phase==1;context->fail_persist=phase==2;
        rejects([&] { rdd->persist(); },"failure");
        check(rdd->get_storage_level()==Level::none() && rdd->computes==0 && context->events->size()==size_t(phase+1),"registration error propagates before level mutation and before compute");
        if (phase==2) check(context->registered.at(rdd->id()).lock()==rdd,"no invented rollback of a partially executed context callback");
    }
    auto context=std::make_shared<Context>();auto rdd=std::make_shared<Data>(context);rdd->persist();
    context->fail_remove=true;rejects([&] { rdd->unpersist(); },"remove failure");
    check(rdd->get_storage_level()==Level::memory_only() && context->registered.at(rdd->id()).lock()==rdd,"failed removal does not falsely publish NONE");
    context->fail_remove=false;rdd->unpersist();context->events->clear();rdd->unpersist();
    check(*context->events==std::vector<std::string>{"remove"} && !context->blocking,"unpersist NONE still delegates with source default nonblocking");
}
void parameter_boundaries() {
    auto context=std::make_shared<Context>();context->cleanup.reset();auto rdd=std::make_shared<Data>(context);
    rejects([&] { rdd->persist({}); },"requires a StorageLevel");check(context->events->empty(),"null metadata refuses before registration");
    rdd->persist(Level::none());rdd->persist(Level::none());
    check(rdd->get_storage_level()==Level::none() && *context->events==std::vector<std::string>({"cleaner lookup","persist registration","cleaner lookup","persist registration"}),"source NONE is assignable and subsequent NONE persist registers again");
    context->events->clear();auto invalid=Level::from_flags(0,0);rdd->persist(invalid);
    check(rdd->get_storage_level()==invalid && !invalid->is_valid(),"metadata registration does not invent a StorageLevel validity guard absent from source persist");
    class Unbound final : public lemo::test::RDDProvenanceContext {
    public:
        int32_t new_rdd_id() override { return 0; }
        std::shared_ptr<lemo::ContextCleaner> cleaner() const override { return {}; }
    };
    auto unbound=std::make_shared<Data>(std::make_shared<Unbound>());
    rejects([&] { unbound->persist(); },"registration is not connected");
    check(unbound->get_storage_level()==Level::none(),"missing default provider cannot falsely mark persistence");
    rejects([&] { unbound->unpersist(); },"block removal and deregistration are not connected");
}
} // namespace

TEST(RddPersistence, Lifecycle) {
    lifecycle();
}

TEST(RddPersistence, FailureOrder) {
    failure_order();
}

TEST(RddPersistence, ParameterBoundaries) {
    parameter_boundaries();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
