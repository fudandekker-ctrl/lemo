#include "gtest_runner.hpp"
#include "lemo/rdd/accumulator.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/rdd/shuffle_services.hpp"
#include "lemo/rdd/task_context.hpp"
#include <cmath>
#include <iostream>
#include <limits>
#include <thread>
#include <unordered_set>
namespace {
namespace u=lemo::util;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void fails(F f,const std::string &text) {
    try { f(); } catch (const std::exception &e) { if (std::string(e.what()).find(text)!=std::string::npos) return;throw; }
    throw std::runtime_error("expected accumulator failure");
}
class Cleaner final : public lemo::ContextCleaner {
public:
    bool fail=false;
    std::vector<int64_t> ids;
    void register_shuffle_for_cleanup(const std::shared_ptr<const lemo::rdd::ShuffleDependencyNode> &) override { throw std::logic_error("not shuffle fixture"); }
    void register_accumulator_for_cleanup(const u::AccumulatorV2Node::Ptr &value) override {
        check(u::AccumulatorContext::get(value->id())==value,"weak original registered before cleaner");
        ids.push_back(value->id());if (fail) throw std::runtime_error("cleaner failure");
    }
};
class Context final : public lemo::SparkContext {
public:
    std::shared_ptr<Cleaner> cleanup;
    bool fail=false;
    int32_t new_rdd_id() override { throw std::logic_error("not RDD fixture"); }
    std::shared_ptr<lemo::ContextCleaner> cleaner() const override { if (fail) throw std::runtime_error("context failure");return cleanup; }
};
class Task final : public lemo::TaskContextImpl {
public:
    Task() : TaskContextImpl(1,0,0,0,0,1,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<u::AccumulatorV2Node::Ptr> observed;
    bool fail=false;
    std::vector<std::shared_ptr<lemo::metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("metrics not installed"); }
    void register_accumulator(u::AccumulatorV2Node::Ptr acc) override { observed.push_back(std::move(acc));if (fail) throw std::runtime_error("task registration failure"); }
};
class Other final : public u::AccumulatorV2<int64_t,int64_t> {
public:
    bool is_zero() const override { return true; }
    Ptr copy() const override { return std::make_shared<Other>(); }
    void reset() override {}
    void add(int64_t) override {}
    void merge(const u::AccumulatorV2<int64_t,int64_t> &) override {}
    int64_t value() const override { throw std::runtime_error("custom value"); }
};
class BrokenReset final : public u::LongAccumulator {
public:
    Ptr copy_and_reset() const override { auto result=std::make_shared<u::LongAccumulator>();result->add(1);return result; }
};
void long_values() {
    // Literal oracle: fixed AccumulatorV2Suite.scala:24-54.
    u::LongAccumulator acc;check(acc.is_zero() && acc.sum()==0 && acc.count()==0 && std::isnan(acc.avg()),"source empty LongAccumulator");
    acc.add(0);check(!acc.is_zero() && acc.sum()==0 && acc.count()==1 && acc.avg()==0,"zero input still increments count");
    acc.add(1);check(acc.sum()==1 && acc.count()==2 && acc.avg()==0.5,"second input source oracle");
    acc.add(2);check(acc.sum()==3 && acc.count()==3 && acc.avg()==1,"third input source oracle");
    u::LongAccumulator other;other.add(2);acc.merge(other);check(acc.sum()==5 && acc.count()==4 && acc.avg()==1.25,"source merge oracle");
    auto copy=acc.copy();check(copy->value()==5 && !copy->metadata() && copy->is_at_driver_side(),"copy values without registration metadata");
    auto zero=acc.copy_and_reset();check(zero->is_zero() && !zero->metadata() && acc.sum()==5,"copyAndReset leaves original untouched");
    acc.set_value(0);check(acc.count()==4 && !acc.is_zero(),"setValue changes sum only");acc.reset();check(acc.is_zero(),"reset clears both fields");
    acc.set_value(std::numeric_limits<int64_t>::max());acc.add(1);check(acc.sum()==std::numeric_limits<int64_t>::min() && acc.count()==1,"source Long sum wraps");
    acc.reset();acc.add(0);for (int i=0;i<63;++i) acc.merge(acc);
    check(acc.sum()==0 && acc.count()==std::numeric_limits<int64_t>::min() && !acc.is_zero(),"source merge count wraps without signed C++ UB");
    Other wrong;fails([&] { acc.merge(wrong); },"different accumulator class");
    auto custom=std::make_shared<Other>();fails([&] { custom->to_info_update(); },"metadata");
}
void registration() {
    u::AccumulatorContext::clear();Context context;
    auto acc=std::make_shared<u::LongAccumulator>();
    fails([&] { acc->id(); },"metadata");fails([&] { acc->name(); },"metadata");fails([&] { acc->count_failed_values(); },"metadata");
    fails([&] { acc->write_replace(); },"registered before send");check(!acc->is_registered(),"unregistered initial state");
    context.cleanup=std::make_shared<Cleaner>();acc->register_accumulator(context,"internal.metrics.test",true);
    check(acc->is_registered() && acc->name()=="internal.metrics.test" && acc->count_failed_values() && context.cleanup->ids==std::vector<int64_t>{acc->id()},"registration and cleaner identity");
    const auto id=acc->id();fails([&] { acc->register_accumulator(context); },"twice");check(context.cleanup->ids.size()==1,"repeat register does not reenter cleaner");
    auto alias=std::make_shared<u::LongAccumulator>();alias->set_metadata(u::AccumulatorMetadata{id,{},true});
    u::AccumulatorContext::register_accumulator(alias);check(u::AccumulatorContext::get(id)==acc && alias->is_registered() && alias->name()==acc->name(),"same ID does not replace original and missing name resolves at driver");
    auto info=acc->to_info(std::any(nullptr),{});check(info.internal && info.count_failed_values && info.update && std::any_cast<std::nullptr_t>(*info.update)==nullptr && !info.value && !info.metadata,"Some(null) is distinct from None observation");
    acc->add(7);auto update=acc->to_info_update();check(update.id==id && std::any_cast<int64_t>(*update.update)==7 && !update.value,"toInfoUpdate reports current value only");
    std::weak_ptr<u::AccumulatorV2Node> weak=acc;acc.reset();check(weak.expired() && !u::AccumulatorContext::get(id) && u::AccumulatorContext::num_accums()==1,"weak registry does not own original or remove expired slots");
    u::AccumulatorContext::register_accumulator(alias);check(!u::AccumulatorContext::get(id),"expired putIfAbsent slot not replaced");
    u::AccumulatorContext::remove(id);u::AccumulatorContext::remove(id);check(u::AccumulatorContext::num_accums()==0 && !alias->is_registered(),"remove is idempotent");
    auto broken=std::make_shared<u::LongAccumulator>();context.cleanup->fail=true;
    fails([&] { broken->register_accumulator(context); },"cleaner failure");check(broken->is_registered() && broken->metadata(),"cleaner failure preserves source published registration");
    fails([&] { broken->register_accumulator(context); },"twice");
    context.fail=true;auto context_error=std::make_shared<u::LongAccumulator>();fails([&] { context_error->register_accumulator(context); },"context failure");check(context_error->is_registered(),"context cleaner getter fails after source registry publication");
    context.fail=false;context.cleanup.reset();auto unnamed=std::make_shared<u::LongAccumulator>();unnamed->register_accumulator(context);check(!unnamed->name() && !unnamed->count_failed_values(),"source no cleaner and optional name defaults");
    const auto before=u::AccumulatorContext::new_id();u::AccumulatorContext::clear();check(u::AccumulatorContext::new_id()==before+1,"clear never resets ID generator");
}
void lifecycle_hooks() {
    Context context;Task task;
    struct Unset { ~Unset() { lemo::TaskContext::unset(); } } unset;
    for (bool internal:{false,true}) {
        auto driver=std::make_shared<u::LongAccumulator>();driver->register_accumulator(context,internal?"internal.metrics.example":"user",true);driver->add(9);
        auto sent=driver->write_replace();check(sent!=driver && sent->is_zero() && sent->id()==driver->id() && sent->is_at_driver_side(),"driver hook resets separate value and preserves source identity");
        lemo::TaskContext::set_task_context(&task);sent->read_object();
        check(!sent->is_at_driver_side() && task.observed.back()==sent && sent->name()==(internal?std::optional<std::string>{}:std::optional<std::string>{"user"}),"executor hook registers exact object and internal metric name is omitted");
        check(sent->count_failed_values() && driver->sum()==9,"metadata and original value preserved");
        auto task_value=std::dynamic_pointer_cast<u::LongAccumulator>(sent);check(bool(task_value),"source Long copy type retained");task_value->add(4);
        check(sent->write_replace()==sent && task_value->sum()==4 && task_value->count()==1,"executor send hook preserves accumulated value and invokes default buffer hook");
        const auto size=task.observed.size();sent->read_object();check(sent->is_at_driver_side() && sent->name()==driver->name() && task.observed.size()==size && task_value->sum()==4 && task_value->count()==1 && driver->sum()==9,"return hook preserves executor value and recovers driver name without task registration or original mutation");
        // These calls exercise object lifecycle hooks, not a transport round trip.
    }
    lemo::TaskContext::unset();auto no_task=std::make_shared<u::LongAccumulator>();no_task->read_object();check(!no_task->is_at_driver_side(),"deserialization without TaskContext still changes side");
    lemo::TaskContext::set_task_context(&task);task.fail=true;auto failing=std::make_shared<u::LongAccumulator>();
    fails([&] { failing->read_object(); },"task registration failure");check(!failing->is_at_driver_side(),"registration failure preserves source side transition");
    auto broken=std::make_shared<BrokenReset>();broken->register_accumulator(context);fails([&] { broken->write_replace(); },"zero value copy");
    u::AccumulatorContext::clear();
}
void native_task_registration_contracts() {
    auto source = std::make_shared<Task>();
    lemo::TaskContextScope source_scope(source);
    auto native = std::make_shared<lemo::TaskContextImpl>(
        lemo::NativeExecutionIdentity{"native-accumulator", 9, 18, 2},
        lemo::NativeCancellationView{[] { return false; }, [] {}});
    auto value = std::make_shared<u::LongAccumulator>();
    const auto original_count = u::AccumulatorContext::num_accums();
    lemo::TaskExecutionErrors errors;
    bool completed = false;
    native->add_task_completion_listener([&](lemo::TaskContext &) { completed = true; });
    {
        lemo::TaskContextScope native_scope(native);
        try {
            native->run_task_with_listeners([&] { value->read_object(); }, errors);
            throw std::runtime_error("native Task accumulator unexpectedly installed fake metrics");
        } catch (const lemo::UnsupportedTaskContextPath &) {
            check(bool(errors.primary), "automatic accumulator registration refusal is owned by Task error sidecar");
            try { std::rethrow_exception(errors.primary); }
            catch (const lemo::UnsupportedTaskContextPath &) {}
        }
        check(completed && native->is_failed() && native->is_completed(), "accumulator registration refusal preserves failure/completion lifecycle");
        check(!value->is_at_driver_side(), "failed readObject preserves the source pre-registration transition");
        check(u::AccumulatorContext::num_accums() == original_count && source->observed.empty(),
            "native refusal does not register a fake driver metric or fall through to prior source Context");
    }
    check(lemo::TaskContext::get() == source.get(), "native accumulator scope restores prior source Context");
    auto original = std::make_shared<u::LongAccumulator>();
    original->read_object();
    check(source->observed.size() == 1 && source->observed.front() == original,
        "source automatic accumulator consumer still receives the same object");
}
void concurrent_registry() {
    u::AccumulatorContext::clear();std::mutex lock;std::vector<u::AccumulatorV2Node::Ptr> values;std::vector<std::thread> threads;
    for (int i=0;i<8;++i) threads.emplace_back([&] {
        Context context;std::vector<u::AccumulatorV2Node::Ptr> local;
        for (int n=0;n<100;++n) { auto value=std::make_shared<u::LongAccumulator>();value->register_accumulator(context);check(u::AccumulatorContext::get(value->id())==value,"concurrent original lookup");local.push_back(value); }
        std::lock_guard<std::mutex> guard(lock);values.insert(values.end(),local.begin(),local.end());
    });
    for (auto &thread:threads) thread.join();std::unordered_set<int64_t> ids;for (const auto &value:values) ids.insert(value->id());
    check(ids.size()==800 && u::AccumulatorContext::num_accums()==800,"concurrent registry IDs distinct and originals retained only by caller");
    values.clear();check(u::AccumulatorContext::num_accums()==800,"expiration preserves source weak slots");u::AccumulatorContext::clear();
}
}

TEST(Accumulator, LongValues) {
    long_values();
}

TEST(Accumulator, Registration) {
    registration();
}

TEST(Accumulator, LifecycleHooks) {
    lifecycle_hooks();
}

TEST(Accumulator, NativeTaskRegistrationContracts) {
    native_task_registration_contracts();
}

TEST(Accumulator, ConcurrentRegistry) {
    concurrent_registry();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
