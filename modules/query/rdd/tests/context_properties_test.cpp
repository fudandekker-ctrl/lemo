#include "gtest_runner.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/rdd/task_context.hpp"
#include <iostream>
#include <thread>
#include <type_traits>
namespace {
using lemo::util::CallSite;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &part) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(part) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected refusal");
}
// Installed binding for these helper tests only. This is deliberately not a
// claim that SparkContext's production thread-local provider is implemented.
class Context final : public lemo::SparkContext {
public:
    std::shared_ptr<LocalProperties> properties = std::make_shared<LocalProperties>();
    mutable int captures = 0;
    bool change_long_during_capture = false;
    std::exception_ptr capture_error;
    int32_t new_rdd_id() override { throw std::logic_error("not used"); }
    std::shared_ptr<LocalProperties> get_local_properties() const override { return properties; }
    void set_local_properties(std::shared_ptr<LocalProperties> value) override { properties = std::move(value); }
protected:
    CallSite capture_call_site() const override {
        ++captures;
        if (capture_error) std::rethrow_exception(capture_error);
        if (change_long_during_capture) properties->set_property(CallSite::LONG_FORM, "changed while capturing");
        return {"native short", "native long"};
    }
};
void properties_and_clone() {
    static_assert(std::is_same_v<lemo::TaskContext::LocalProperties, lemo::SparkContext::LocalProperties>);
    Context context;
    check(!context.get_local_property("missing"), "source absent property");
    context.set_local_property("empty", "");context.set_local_property("key", "parent");
    check(context.get_local_property("empty") == "", "empty property differs from absence");
    auto original = context.get_local_properties();
    auto child = lemo::util::clone_properties(original);
    check(child && child != original && child->get_property("key") == "parent", "Utils.cloneProperties copies values into a distinct object");
    context.set_local_property("key", "changed parent");
    std::string observed;
    std::thread worker([&] { observed = *child->get_property("key");child->set_property("key", "changed child"); });worker.join();
    check(observed == "parent" && context.get_local_property("key") == "changed parent", "captured child snapshot and parent updates are independent");
    context.set_local_property("key", std::nullopt);
    check(!context.get_local_property("key") && child->get_property("key") == "changed child", "source null setter removes only its property object");
    context.set_local_properties(child);
    check(context.get_local_property("key") == "changed child", "helper reads the current installed binding rather than caching the old object");
    context.set_local_properties(nullptr);
    check(!context.get_local_property("key") && !lemo::util::clone_properties(nullptr), "source null Properties get/clone semantics");
    rejects([&] { context.set_local_property("x", "y"); }, "null local properties");
}
void overrides_and_capture() {
    Context context;
    check(context.get_call_site() == CallSite{"native short", "native long"} && context.captures == 1, "two missing overrides share one lazy capture");
    context.set_call_site(CallSite{"short override", "long override"});
    context.capture_error = std::make_exception_ptr(std::runtime_error("capture failed"));
    check(context.get_call_site() == CallSite{"short override", "long override"} && context.captures == 1, "both overrides bypass unavailable capture");
    context.set_call_site(std::string(""));
    check(context.get_call_site() == CallSite{"", "long override"} && context.captures == 1, "String overload only changes short form; empty is an override");
    context.clear_call_site();
    check(!context.get_local_property(CallSite::SHORT_FORM) && !context.get_local_property(CallSite::LONG_FORM), "clear removes both overrides");
    std::exception_ptr caught;
    try { context.get_call_site(); } catch (...) { caught = std::current_exception(); }
    check(caught == context.capture_error, "capture error is propagated with original identity");
    context.capture_error = {};
    context.set_local_property(CallSite::SHORT_FORM, "only short");
    check(context.get_call_site() == CallSite{"only short", "native long"}, "short-only override falls back independently");
    context.clear_call_site();context.set_local_property(CallSite::LONG_FORM, "only long");
    check(context.get_call_site() == CallSite{"native short", "only long"}, "long-only override falls back independently");
    context.clear_call_site();context.change_long_during_capture = true;
    check(context.get_call_site() == CallSite{"native short", "changed while capturing"}, "source evaluates short fallback before reading long property");
}
void unavailable_roles() {
    class Unbound final : public lemo::SparkContext {
    public: int32_t new_rdd_id() override { return 1; }
    } unbound;
    rejects([&] { unbound.get_local_property("x"); }, "thread-local properties are not connected");
    rejects([&] { unbound.set_local_properties(nullptr); }, "thread-local properties are not connected");
    class NoCapture final : public lemo::SparkContext {
    public:
        int32_t new_rdd_id() override { return 1; }
        std::shared_ptr<LocalProperties> props = std::make_shared<LocalProperties>();
        std::shared_ptr<LocalProperties> get_local_properties() const override { return props; }
    } no_capture;
    rejects([&] { no_capture.get_call_site(); }, "native call-site capture is not connected");
    no_capture.set_call_site(CallSite{"explicit short", "explicit long"});
    check(no_capture.get_call_site() == CallSite{"explicit short", "explicit long"}, "explicit provenance needs no native stack capture");
}
}

TEST(SparkContextProperties, PropertiesAndClone) {
    properties_and_clone();
}

TEST(SparkContextProperties, OverridesAndCapture) {
    overrides_and_capture();
}

TEST(SparkContextProperties, UnavailableRoles) {
    unavailable_roles();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
