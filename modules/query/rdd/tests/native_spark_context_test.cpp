#include "gtest_runner.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/rdd/native_daemon_thread.hpp"
#include <algorithm>
#include <atomic>
#include <future>
#include <cstdlib>
#include <new>
#include <iostream>
#include <set>
#include <thread>
#include <vector>
// Test-only allocation faults exercise the real initialization/clone failure
// boundary without adding injectable behavior to the production property type.
namespace allocation_fault {
thread_local int remaining = -1;
class Scope {
public:
    explicit Scope(int successful_allocations) : previous_(remaining) { remaining = successful_allocations; }
    ~Scope() { remaining = previous_; }
private:
    int previous_;
};
}
void *operator new(std::size_t bytes) {
    if (allocation_fault::remaining == 0) {
        allocation_fault::remaining = -1;
        throw std::bad_alloc();
    }
    if (allocation_fault::remaining > 0) --allocation_fault::remaining;
    if (auto *value = std::malloc(bytes ? bytes : 1)) return value;
    throw std::bad_alloc();
}
void *operator new[](std::size_t bytes) { return ::operator new(bytes); }
void operator delete(void *value) noexcept { std::free(value); }
void operator delete[](void *value) noexcept { std::free(value); }
void operator delete(void *value, std::size_t) noexcept { std::free(value); }
void operator delete[](void *value, std::size_t) noexcept { std::free(value); }

namespace {
using namespace lemo;
namespace u = lemo::util;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class F> void rejects(F &&body, const std::string &part) {
    try { body(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(part) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected refusal: " + part);
}
// Only the abstract RDD construction seam is stubbed: IDs, provenance and
// properties below all come from the production Context under test.
class MetadataRDD final : public rdd::RDDNode {
public:
    explicit MetadataRDD(std::shared_ptr<SparkContext> context) : RDDNode(std::move(context), {}) {}
protected:
    std::shared_ptr<rdd::DependencyNode> checkpoint_dependency(Ptr) const override {
        throw std::logic_error("checkpoint not used by metadata construction");
    }
    Partitions get_partitions() const override { return {}; }
};
void property_inheritance() {
    auto root = u::ThreadContext::bind_root();
    u::InheritableLocalProperties properties;
    const auto original = properties.get();
    check(original && properties.get() == original, "root lazily owns one initial properties object");
    original->set_property("value", "captured");
    const auto snapshot = u::ThreadContext::capture();
    original->set_property("value", "parent-after-capture");
    auto child_one = std::async(std::launch::async, [&] {
        auto binding = u::ThreadContext::bind(snapshot);
        auto child = properties.get();
        check(child != original && child->get_property("value") == "captured", "capture freezes parent values");
        child->set_property("value", "first-child");
        return child;
    }).get();
    auto child_two = std::async(std::launch::async, [&] {
        auto binding = u::ThreadContext::bind(snapshot);
        auto child = properties.get();
        check(child != original && child != child_one && child->get_property("value") == "captured",
            "reusing the same snapshot creates independent child properties");
        child->set_property("value", "second-child");
        return child;
    }).get();
    check(original->get_property("value") == "parent-after-capture" &&
        child_one->get_property("value") == "first-child" && child_two->get_property("value") == "second-child",
        "parent and siblings cannot cross-talk");
    auto other_root = std::async(std::launch::async, [&] {
        auto binding = u::ThreadContext::bind_root();
        return properties.get();
    }).get();
    check(other_root && other_root != original && !other_root->get_property("value"),
        "the same Context key has a fresh initial object in an independent root");
    auto replacement = std::make_shared<LocalProperties>();
    properties.set(replacement);
    check(properties.get() == replacement, "set/get retains the supplied object identity");
    properties.set(nullptr);
    check(!properties.get(), "explicit null is not replaced by a lazy initial object");
    const auto null_snapshot = u::ThreadContext::capture();
    check(std::async(std::launch::async, [&] {
        auto binding = u::ThreadContext::bind(null_snapshot);
        return !properties.get();
    }).get(), "null properties survive capture and child binding");
}
void descendant_and_dynamic_identity() {
    auto root = u::ThreadContext::bind_root();
    u::InheritableLocalProperties properties;
    properties.get()->set_property("value", "constructor-parent");
    auto object = std::make_shared<int>(17);
    u::DynamicVariable<std::shared_ptr<int>> identity(object);
    (void)identity.value();
    u::NativeDaemonThread child("properties-child", [&] {
        check(properties.get()->get_property("value") == "constructor-parent", "child inherits at construction before delayed start");
        check(identity.value() == object, "ordinary DynamicVariable retains inherited object identity");
        *identity.value() = 19;
        properties.get()->set_property("value", "constructor-child");
        u::NativeDaemonThread grandchild("properties-grandchild", [&] {
            check(properties.get()->get_property("value") == "constructor-child", "grandchild clones its immediate parent");
            properties.get()->set_property("value", "grandchild-only");
        });
        properties.get()->set_property("value", "child-after-construction");
        grandchild.start();
        check(grandchild.join() && !grandchild.uncaught_error(), "grandchild completes with its own properties");
        check(properties.get()->get_property("value") == "child-after-construction", "grandchild cannot mutate parent properties");
    });
    properties.get()->set_property("value", "parent-before-start");
    child.start();
    check(child.join() && !child.uncaught_error(), "child inheritance completes");
    check(properties.get()->get_property("value") == "parent-before-start" && *object == 19 && identity.value() == object,
        "typed properties clone while DynamicVariable object references remain shared");
}
void context_ids_and_provenance() {
    auto root = u::ThreadContext::bind_root();
    std::atomic<unsigned> captures{0};
    const u::CallSite origin{"submit at native_spark_context_test.cpp", "actual test entry -> MetadataRDD constructor"};
    auto context = std::make_shared<NativeSparkContext>([&] { ++captures; return origin; });
    auto first = std::make_shared<MetadataRDD>(context);
    auto second = std::make_shared<MetadataRDD>(context);
    check(first->id() == 0 && second->id() == 1 && first->creation_site() == origin && second->creation_site() == origin && captures == 2,
        "RDD construction consumes application IDs and actual provider provenance");
    std::vector<std::future<std::vector<int32_t>>> workers;
    for (unsigned worker = 0; worker < 4; ++worker) workers.push_back(std::async(std::launch::async, [context] {
        auto binding = u::ThreadContext::bind_root();
        std::vector<int32_t> ids;
        for (unsigned i = 0; i < 32; ++i) ids.push_back(std::make_shared<MetadataRDD>(context)->id());
        return ids;
    }));
    std::set<int32_t> ids;
    for (auto &worker : workers) for (auto id : worker.get()) check(ids.insert(id).second, "concurrent RDDs must have unique IDs");
    check(ids.size() == 128 && *ids.begin() == 2 && *ids.rbegin() == 129, "Context IDs span all query threads");
    auto independent = std::make_shared<NativeSparkContext>([origin] { return origin; });
    check(std::make_shared<MetadataRDD>(independent)->id() == 0, "independent Context owns a separate ID sequence");
    context->set_call_site(u::CallSite{"short override", "long override"});
    const auto before = captures.load();
    check(context->get_call_site() == u::CallSite{"short override", "long override"} && captures == before,
        "both source overrides bypass capture");
    context->set_call_site(std::string(""));
    check(context->get_call_site() == u::CallSite{"", "long override"} && captures == before, "empty short override remains meaningful");
    context->clear_call_site();
    context->set_local_property(u::CallSite::SHORT_FORM, "short only");
    check(context->get_call_site() == u::CallSite{"short only", origin.long_form} && captures == before + 1,
        "one missing field invokes the real provider exactly once");
    context->clear_call_site();
    check(context->get_call_site() == origin && captures == before + 2, "two missing fields share one lazy capture");
    const auto error = std::make_exception_ptr(std::runtime_error("native capture failed"));
    auto failing = std::make_shared<NativeSparkContext>([error]() -> u::CallSite { std::rethrow_exception(error); });
    std::exception_ptr caught;
    try { (void)failing->get_call_site(); } catch (...) { caught = std::current_exception(); }
    check(caught == error, "required capture failure retains its original exception identity");
    failing->set_call_site(u::CallSite{"supplied short", "supplied long"});
    check(failing->get_call_site() == u::CallSite{"supplied short", "supplied long"}, "explicit overrides still bypass a failing provider");
    rejects([&] { context->stop(); }, "stop lifecycle is not connected");
    rejects([&] { (void)context->env(); }, "environment is not connected");
    rejects([&] { context->persist_rdd(first); }, "persistence registration is not connected");
    rejects([&] { (void)context->new_shuffle_id(); }, "Shuffle declaration host is not connected");
}
void default_profile_and_registered_metrics() {
    auto root=u::ThreadContext::bind_root();
    auto context=std::make_shared<NativeSparkContext>([] { return u::CallSite{"native host", "native host source"}; });
    check(context->spark_conf().get_all().empty(),"legacy native host must declare no Spark resource overrides");
    const auto profile=context->default_resource_profile();
    check(profile && profile==resource::ResourceProfile::get_or_create_default_profile(context->spark_conf()),
        "native host must retain source first-configuration default-profile authority");
    check(!context->cleaner(),"metadata-only native host has no installed cleaner");
    auto first=std::make_shared<executor::TaskMetrics>();first->register_with_context(*context);
    auto second=std::make_shared<executor::TaskMetrics>();second->register_with_context(*context);
    check(!first->internal_accums().empty() && !second->internal_accums().empty(),"registered TaskMetrics lost internal accumulators");
    for(const auto &accumulator:first->internal_accums())check(accumulator->is_registered(),"fresh metrics must register with actual Context");
    check(first->internal_accums().front()->id()!=second->internal_accums().front()->id(),
        "separate native Stage attempts must receive fresh registered metrics");
    rejects([&] { first->register_with_context(*context); },"twice");
    rejects([&] { (void)context->shuffle_registration(); },"Shuffle declaration host is not connected");
    rejects([&] { (void)context->resource_profile_manager(); },"resource profile manager is not connected");
}
void allocation_failure_boundaries() {
    auto root = u::ThreadContext::bind_root();
    u::InheritableLocalProperties properties;
    bool initial_failed = false;
    {
        allocation_fault::Scope fault(0);
        try { (void)properties.get(); } catch (const std::bad_alloc &) { initial_failed = true; }
    }
    check(initial_failed, "fixture must inject lazy property initialization failure");
    const auto original = properties.get();
    original->set_property("kept", "parent");
    bool capture_failed = false;
    {
        // The state allocation succeeds; the real LocalProperties clone fails.
        allocation_fault::Scope fault(1);
        try { (void)u::ThreadContext::capture(); } catch (const std::bad_alloc &) { capture_failed = true; }
    }
    check(capture_failed && properties.get() == original && original->get_property("kept") == "parent",
        "failed snapshot clone leaves the current binding and value intact");
    const auto snapshot = u::ThreadContext::capture();
    check(std::async(std::launch::async, [&] {
        bool bind_failed = false;
        {
            allocation_fault::Scope fault(1);
            try { auto binding = u::ThreadContext::bind(snapshot); }
            catch (const std::bad_alloc &) { bind_failed = true; }
        }
        check(bind_failed && !u::ThreadContext::is_bound(), "failed child clone must not publish a partial binding");
        auto binding = u::ThreadContext::bind(snapshot);
        return properties.get() != original && properties.get()->get_property("kept") == "parent";
    }).get(), "successful binding after clone failure sees the intact captured value");
}
void unbound_and_required_provider() {
    rejects([] { NativeSparkContext context(NativeSparkContext::CallSiteCapture{}); }, "requires actual call-site capture");
    NativeSparkContext context([] { return u::CallSite{"test entry", "explicit test origin"}; });
    rejects([&] { (void)context.get_local_properties(); }, "not bound");
    rejects([&] { context.set_local_properties(std::make_shared<LocalProperties>()); }, "not bound");
    rejects([] { (void)u::ThreadContext::capture(); }, "not bound");
    auto binding = u::ThreadContext::bind_root();
    context.set_local_property("kept", "original");
    const auto snapshot = u::ThreadContext::capture();
    rejects([&] { auto nested = u::ThreadContext::bind(snapshot); }, "already bound");
    check(context.get_local_property("kept") == "original", "rejected binding cannot replace current properties");
}
}

TEST(NativeSparkContext, UnboundAndRequiredProvider) {
    unbound_and_required_provider();
}

TEST(NativeSparkContext, PropertyInheritance) {
    property_inheritance();
}

TEST(NativeSparkContext, AllocationFailureBoundaries) {
    allocation_failure_boundaries();
}

TEST(NativeSparkContext, DefaultProfileAndRegisteredMetrics) {
    default_profile_and_registered_metrics();
}

TEST(NativeSparkContext, DescendantAndDynamicIdentity) {
    descendant_and_dynamic_identity();
}

TEST(NativeSparkContext, ContextIdsAndProvenance) {
    context_ids_and_provenance();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
