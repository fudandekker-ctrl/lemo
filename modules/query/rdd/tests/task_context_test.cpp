#include "gtest_runner.hpp"
#include "lemo/rdd/iterator.hpp"
#include <atomic>
#include <condition_variable>
#include <iostream>
#include <thread>
#include <type_traits>

namespace {
using namespace lemo;
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
template<class E, class F> E intercept(F f) {
    try { f(); } catch (const E &e) { return e; }
    throw std::runtime_error("expected exception");
}
std::exception_ptr error(const std::string &s) { return std::make_exception_ptr(std::runtime_error(s)); }
std::string message(std::exception_ptr e) {
    check(static_cast<bool>(e), "expected non-null exception");
    try { std::rethrow_exception(e); } catch (const std::exception &x) { return x.what(); } catch (...) { return "non-std"; }
}
// Return worker failures to the case thread and join during exception cleanup.
class CheckedThread {
public:
    template<class F> explicit CheckedThread(F action)
        : thread_([this, action = std::move(action)]() mutable {
            try { action(); } catch (...) { failure_ = std::current_exception(); }
        }) {}
    ~CheckedThread() { if (thread_.joinable()) thread_.join(); }
    void join() {
        thread_.join();
        if (failure_) std::rethrow_exception(failure_);
    }
private:
    std::exception_ptr failure_;
    std::thread thread_;
};
class RestoreTaskContext {
public:
    RestoreTaskContext() : previous_(TaskContext::get()) {}
    ~RestoreTaskContext() { TaskContext::set_task_context(previous_); }
private:
    TaskContext *previous_;
};
// These collaborators are deliberately unavailable, not fake metrics/memory.
// This fixture omits MetricsSystem on purpose. Real concrete-context source
// delegation is covered by metrics_system_test.
class Context final : public TaskContextImpl {
public:
    Context() : TaskContextImpl(4, 2, 7, 1234567890123LL, 3, 11, {}, std::make_shared<LocalProperties>(), {}, {}, 2) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override {
        throw std::logic_error("metrics source not available in lifecycle fixture");
    }
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override {
        throw std::logic_error("accumulator not available in lifecycle fixture");
    }
};
void identity_and_thread_local() {
    static_assert(!std::is_abstract_v<TaskContextImpl>);
    Context c;
    RestoreTaskContext restore_context;
    check(c.stage_id() == 4 && c.stage_attempt_number() == 2 && c.partition_id() == 7, "stage identity");
    check(c.task_attempt_id() == 1234567890123LL && c.attempt_number() == 3 && c.num_partitions() == 11 && c.cpus() == 2, "attempt is not task id");
    check(!c.is_failed() && !c.is_completed() && !c.is_interrupted() && c.interruptible(), "initial state");
    check(c.resources().empty() && !c.fetch_failed() && !c.task_metrics() && !c.task_memory_manager(), "opaque dependencies not fabricated");
    check(!c.get_local_property("missing"), "missing property distinct from empty");
    auto properties = c.get_local_properties(); check(static_cast<bool>(properties), "local properties available"); properties->set_property("empty", ""); properties->set_property("job", "17");
    check(c.get_local_property("empty") == "" && c.get_local_property("job") == "17", "shared local properties");
    TaskContext::unset(); check(!TaskContext::get() && TaskContext::get_partition_id() == 0, "local non-task fallback");
    TaskContext::set_task_context(&c);
    CheckedThread child([&] { check(!TaskContext::get(), "not inheritable thread local"); TaskContext::set_task_context(&c); check(TaskContext::get_partition_id() == 7, "child task"); TaskContext::unset(); }); child.join();
    check(TaskContext::get() == &c && TaskContext::get_partition_id() == 7, "thread isolation");
    TaskContext::unset();
}
void callbacks() {
    Context c;
    std::vector<int> order;
    c.add_task_completion_listener([&](TaskContext &) { order.push_back(1); });
    c.add_task_completion_listener([&](TaskContext &ctx) {
        order.push_back(2);
        ctx.add_task_completion_listener([&](TaskContext &) { order.push_back(3); });
        check(order == std::vector<int>({2}), "reentrant registration queues callback");
    });
    c.mark_task_completed(); c.mark_task_completed();
    c.add_task_completion_listener([&](TaskContext &) { order.push_back(4); });
    check(order == std::vector<int>({2, 3, 1, 4}), "LIFO and late completion");
    check(!c.is_failed(), "completion alone is not failure");
    Context failed;
    auto original = error("first failure");
    std::vector<int> failures;
    failed.add_task_failure_listener([&](TaskContext &, std::exception_ptr e) { check(e == original, "original throwable identity"); failures.push_back(1); });
    failed.add_task_failure_listener([&](TaskContext &ctx, std::exception_ptr) { failures.push_back(2); ctx.add_task_failure_listener([&](TaskContext &, std::exception_ptr e) { check(e == original, "reentrant failure cause"); failures.push_back(3); }); });
    failed.mark_task_failed(original); failed.mark_task_failed(error("second ignored"));
    failed.add_task_failure_listener([&](TaskContext &, std::exception_ptr e) { check(e == original, "late first cause"); failures.push_back(4); });
    bool observed = false;
    failed.add_task_completion_listener([&](TaskContext &ctx) { observed = ctx.is_failed(); }); failed.mark_task_completed(original);
    check(observed && failures == std::vector<int>({2, 3, 1, 4}), "failure order and visibility");
    Context completion_only;
    completion_only.mark_task_completed(original);
    check(!completion_only.is_failed(), "markCompleted(error) does not markFailed");
}
void callback_failures() {
    Context c;
    std::vector<std::string> calls;
    c.add_task_failure_listener([&](TaskContext &, std::exception_ptr e) { calls.push_back("failure"); check(message(e) == "completion error", "first completion becomes failure cause"); throw std::runtime_error("failure error"); });
    c.add_task_completion_listener([&](TaskContext &) { calls.push_back("last completion"); throw 42; });
    c.add_task_completion_listener([&](TaskContext &) { calls.push_back("bad completion"); throw std::runtime_error("completion error"); });
    auto aggregate = intercept<util::TaskCompletionListenerException>([&] { c.mark_task_completed(); });
    check(calls == std::vector<std::string>({"bad completion", "failure", "last completion"}), "failure runs before remaining completion");
    check(c.is_completed() && c.is_failed() && aggregate.listener_errors().size() == 2 && !aggregate.previous_error(), "aggregate retains all callbacks");
    const auto &first = aggregate.listener_errors().at(0);
    check(message(first.error) == "completion error" && first.suppressed.size() == 1, "nested failure listener retained");
    auto nested = intercept<util::TaskCompletionListenerException>([&] { std::rethrow_exception(first.suppressed.at(0)); });
    check(nested.previous_error() == first.error && message(nested.listener_errors().at(0).error) == "failure error", "nested original and suppressed identity");
    check(message(aggregate.listener_errors().at(1).error) == "non-std", "catch Throwable equivalent");
    check(std::string(aggregate.what()).find("Exception 1: non-std") != std::string::npos, "multiple error messages");
    c.mark_task_completed(); // listeners are popped even when they fail
    Context body_failed;
    auto original = error("body error");
    body_failed.add_task_failure_listener([](TaskContext &, std::exception_ptr) { throw std::runtime_error("listener 1"); });
    body_failed.add_task_failure_listener([](TaskContext &, std::exception_ptr) { throw std::runtime_error("listener 2"); });
    auto failure = intercept<util::TaskCompletionListenerException>([&] { body_failed.mark_task_failed(original); });
    check(failure.previous_error() == original && failure.listener_errors().size() == 2, "body cause retained by failure aggregate");
    body_failed.add_task_completion_listener([](TaskContext &) { throw std::runtime_error("close error"); });
    auto completion = intercept<util::TaskCompletionListenerException>([&] { body_failed.mark_task_completed(original); });
    check(completion.previous_error() == original && std::string(completion.what()).find("body error") != std::string::npos, "previous error message");
}
void callback_concurrency() {
    Context c;
    std::atomic<int> calls{0}, running{0};
    auto listener = [&](TaskContext &ctx) {
        check(running.fetch_add(1) == 0, "callbacks never overlap");
        check(ctx.is_completed(), "state monitor not held across callback");
        ++calls;
        std::this_thread::yield();
        check(running.fetch_sub(1) == 1, "sequential callback exit");
    };
    CheckedThread a([&] { for (int i = 0; i < 30; ++i) c.add_task_completion_listener(listener); });
    CheckedThread b([&] { for (int i = 0; i < 30; ++i) c.add_task_completion_listener(listener); });
    a.join(); b.join(); check(calls == 0, "not complete yet");
    CheckedThread completer([&] { c.mark_task_completed(); });
    CheckedThread late([&] { for (int i = 0; i < 30; ++i) c.add_task_completion_listener(listener); });
    completer.join(); late.join(); check(calls == 90 && running == 0, "concurrent registration drained");
    c.add_task_completion_listener([&](TaskContext &ctx) {
        CheckedThread child([&] { ctx.add_task_completion_listener(listener); }); child.join();
    });
    check(calls == 91, "callback can join a registering thread without deadlock");
}
struct Resource {
    explicit Resource(int &closes) : closes(closes) {}
    void close() { ++closes; }
    int &closes;
};
void cancellation_and_resources() {
    Context killed;
    killed.mark_interrupted("");
    check(killed.is_interrupted() && killed.get_kill_reason() == "", "empty kill reason is not absent");
    check(intercept<TaskKilledException>([&] { killed.kill_task_if_interrupted(); }).reason().empty(), "empty reason thrown");
    killed.mark_interrupted("replacement");
    check(intercept<TaskKilledException>([&] { killed.kill_task_if_interrupted(); }).reason() == "replacement", "source reason overwrites");
    Context normal; int closes = 0;
    auto resource = normal.create_resource_uninterruptibly([&] { check(!normal.interruptible(), "builder protected"); return std::make_shared<Resource>(closes); });
    check(normal.interruptible() && closes == 0 && resource, "creation restores interruptibility");
    normal.mark_task_completed(); normal.mark_task_completed(); check(closes == 1, "close exactly once at completion");
    Context deferred; int signals = 0; bool built = false;
    auto cancel = intercept<TaskKilledException>([&] {
        deferred.create_resource_uninterruptibly([&] {
            CheckedThread killer([&] {
                std::lock_guard<std::recursive_mutex> guard(TaskContext::interruption_mutex());
                check(!deferred.interruptible(), "same source global monitor is recursive");
                deferred.pending_interrupt([&] { ++signals; }, "deferred");
            }); killer.join();
            check(!deferred.is_interrupted(), "request deferred until builder completes");
            built = true; return std::make_shared<Resource>(closes);
        });
    });
    check(built && deferred.interruptible() && cancel.reason() == "deferred" && signals == 1 && closes == 1, "cancel after registration");
    deferred.mark_task_completed(); check(closes == 2, "cancelled creation still closes resource");
    bool rebuilt = false;
    intercept<TaskKilledException>([&] { deferred.create_resource_uninterruptibly([&] { rebuilt = true; return std::make_shared<Resource>(closes); }); });
    check(!rebuilt && signals == 2, "source keeps pending interrupt, does not rebuild");
    struct BadClose { void close() { throw std::runtime_error("resource close failed"); } };
    Context close_failure;
    close_failure.create_resource_uninterruptibly([] { return std::make_shared<BadClose>(); });
    auto close_error = intercept<util::TaskCompletionListenerException>([&] { close_failure.mark_task_completed(); });
    check(close_failure.is_failed() && message(close_error.listener_errors().at(0).error) == "resource close failed", "resource close failure marks task failed");
    Context late_bad_close; late_bad_close.mark_task_completed();
    intercept<util::TaskCompletionListenerException>([&] { late_bad_close.create_resource_uninterruptibly([] { return std::make_shared<BadClose>(); }); });
    check(late_bad_close.interruptible() && late_bad_close.is_failed(), "late close error still restores interruptibility");
    Context before_start; bool unexpected_build = false;
    CheckedThread cancel_before([&] { before_start.mark_interrupted("before start"); }); cancel_before.join();
    intercept<TaskKilledException>([&] { before_start.create_resource_uninterruptibly([&] { unexpected_build = true; return std::make_shared<Resource>(closes); }); });
    check(!unexpected_build && before_start.interruptible(), "pre-cancel prevents builder across threads");
    Context throwing;
    auto failure = intercept<std::runtime_error>([&] { throwing.create_resource_uninterruptibly([]() -> std::shared_ptr<Resource> { throw std::runtime_error("builder error"); }); });
    check(std::string(failure.what()) == "builder error" && throwing.interruptible(), "throwing builder restores state");
    Context overrides;
    int finally_signals = 0;
    intercept<TaskKilledException>([&] { overrides.create_resource_uninterruptibly([&]() -> std::shared_ptr<Resource> { overrides.pending_interrupt([&] { ++finally_signals; }, "finally"); throw std::runtime_error("overridden"); }); });
    check(finally_signals == 1 && overrides.interruptible(), "finally cancellation overrides builder once");
    Context already_completed; already_completed.mark_task_completed();
    already_completed.create_resource_uninterruptibly([&] { return std::make_shared<Resource>(closes); });
    check(closes == 3, "late resource listener runs immediately");
}
struct NativeCancelled final : std::runtime_error { using std::runtime_error::runtime_error; };
void native_execution_and_body() {
    bool cancelled = false;
    auto context = std::make_shared<TaskContextImpl>(NativeExecutionIdentity{"query-original", 41, 17, 9},
        NativeCancellationView{[&] { return cancelled; }, [&] { if (cancelled) throw NativeCancelled("actual cancel"); }});
    check(context->domain() == TaskContextDomain::NativeExecution, "native domain explicit");
    const auto *identity = context->native_execution_identity();
    check(identity && identity->query_id == "query-original" && identity->stage_id == 41 &&
        identity->task_id == 17 && identity->attempt_id == 9, "original execution coordinates");
    Context source;
    check(source.domain() == TaskContextDomain::SourceTask && !source.native_execution_identity(), "source not projected to EP");
    intercept<UnsupportedTaskContextPath>([&] { context->stage_id(); });
    intercept<UnsupportedTaskContextPath>([&] { context->stage_attempt_number(); });
    intercept<UnsupportedTaskContextPath>([&] { context->partition_id(); });
    intercept<UnsupportedTaskContextPath>([&] { context->num_partitions(); });
    intercept<UnsupportedTaskContextPath>([&] { context->attempt_number(); });
    intercept<UnsupportedTaskContextPath>([&] { context->task_attempt_id(); });
    intercept<UnsupportedTaskContextPath>([&] { context->cpus(); });
    intercept<UnsupportedTaskContextPath>([&] { context->resources(); });
    intercept<UnsupportedTaskContextPath>([&] { context->get_local_properties(); });
    intercept<UnsupportedTaskContextPath>([&] { context->get_local_property("x"); });
    intercept<UnsupportedTaskContextPath>([&] { context->task_metrics(); });
    intercept<UnsupportedTaskContextPath>([&] { context->task_memory_manager(); });
    intercept<UnsupportedTaskContextPath>([&] { context->get_metrics_sources("x"); });
    intercept<UnsupportedTaskContextPath>([&] { context->register_accumulator({}); });
    intercept<UnsupportedTaskContextPath>([&] { context->get_kill_reason(); });
    intercept<UnsupportedTaskContextPath>([&] { context->fetch_failed(); });
    intercept<UnsupportedTaskContextPath>([&] { context->set_fetch_failed({}); });
    intercept<UnsupportedTaskContextPath>([&] { context->mark_interrupted("second authority"); });
    intercept<UnsupportedTaskContextPath>([&] { context->pending_interrupt({}, "second authority"); });
    RestoreTaskContext restore_context;
    TaskContext::set_task_context(&source);
    { TaskContextScope scope(context); check(TaskContext::get() == context.get(), "native scope installed");
      CheckedThread other([&] { check(!TaskContext::get(), "native TLS not inherited"); }); other.join(); }
    check(TaskContext::get() == &source, "prior source scope restored"); TaskContext::unset();
    TaskExecutionErrors errors;
    std::vector<int> order;
    auto primary = std::make_exception_ptr(std::range_error("body-original"));
    context->add_task_completion_listener([&](TaskContext &) { order.push_back(3); throw std::runtime_error("close failure"); });
    context->add_task_failure_listener([&](TaskContext &, std::exception_ptr e) { check(e == primary, "body original pointer"); order.push_back(2); throw std::runtime_error("failure listener"); });
    bool body_rethrown = false;
    try { context->run_task_with_listeners([&] { order.push_back(1); std::rethrow_exception(primary); }, errors); }
    catch (const std::range_error &) { body_rethrown = true; check(std::current_exception() == primary, "body catch identity unchanged"); }
    check(body_rethrown, "body failure must propagate to caller");
    check(errors.primary == primary && errors.listener_errors.size() == 2 && order == std::vector<int>({1,2,3}), "all body cleanup retained");
    context.reset();
    const auto diagnostic = format_task_execution_errors(errors);
    check(diagnostic.find("body-original") != std::string::npos && diagnostic.find("failure listener") != std::string::npos && diagnostic.find("close failure") != std::string::npos, "attachments own errors after context release");
    auto killed = std::make_shared<TaskContextImpl>(NativeExecutionIdentity{"q", 1, 2, 3},
        NativeCancellationView{[&] { return cancelled; }, [&] { if (cancelled) throw NativeCancelled("actual cancel"); }});
    cancelled = true; bool body = false; int completed = 0;
    killed->add_task_completion_listener([&](TaskContext &) { ++completed; });
    intercept<NativeCancelled>([&] { killed->run_task_with_listeners([&] { body = true; }, errors); });
    check(!body && completed == 1 && killed->is_interrupted(), "native pre-cancel retains class and completes");
    cancelled = false;
    auto resource_context = std::make_shared<TaskContextImpl>(NativeExecutionIdentity{"q", 1, 2, 4},
        NativeCancellationView{[&] { return cancelled; }, [&] { if (cancelled) throw NativeCancelled("actual cancel"); }});
    int closed = 0;
    intercept<NativeCancelled>([&] { resource_context->run_task_with_listeners([&] {
        resource_context->create_resource_uninterruptibly([&] { cancelled = true; return std::make_shared<Resource>(closed); });
    }, errors); });
    check(closed == 1 && resource_context->interruptible(), "native resource registration survives cancellation");
    Context success;
    success.add_task_completion_listener([](TaskContext &) { throw std::runtime_error("completion error"); });
    success.add_task_failure_listener([](TaskContext &, std::exception_ptr) { throw std::runtime_error("nested failure error"); });
    intercept<util::TaskCompletionListenerException>([&] { success.run_task_with_listeners([] {}, errors); });
    check(success.is_failed() && errors.primary && format_task_execution_errors(errors).find("nested failure error") != std::string::npos, "successful body completion failure preserves nested diagnostics");
}
struct BatchLease { int opaque_identity = 7; };
class Batches final : public Iterator<BatchLease> {
public:
    std::shared_ptr<BatchLease> batch = std::make_shared<BatchLease>();
    int has_next_calls = 0, next_calls = 0;
    bool has_next() override { ++has_next_calls; return next_calls == 0; }
    std::shared_ptr<BatchLease> next() override { ++next_calls; return batch; }
};
void interruptible_iterator() {
    auto context = std::make_shared<Context>(); auto batches = std::make_shared<Batches>();
    InterruptibleIterator<BatchLease> iterator(context, batches);
    check(iterator.context() == context && iterator.delegate() == batches && iterator.has_next(), "delegates hasNext");
    context->mark_interrupted("cancelled iterator");
    check(iterator.next() == batches->batch && batches->next_calls == 1, "source next delegates without cancellation or copying");
    intercept<TaskKilledException>([&] { iterator.has_next(); });
    check(batches->has_next_calls == 1, "kill checked before delegate");
    std::weak_ptr<Context> weak_context = context; std::weak_ptr<Batches> weak_delegate = batches;
    context.reset(); batches.reset(); check(!weak_context.expired() && !weak_delegate.expired(), "native wrapper retains leases");
}
void native_metric_completion() {
    const NativeTaskMetricContribution empty{17, std::string(64, 'a'), {}};
    const auto reject_export = [](Context &context) {
        const auto count = intercept<std::logic_error>([&] { context.completed_native_metric_count(); });
        const auto values = intercept<std::logic_error>([&] { context.completed_native_metrics(); });
        check(std::string(count.what()) == "native metrics require successful Task completion" &&
            std::string(values.what()) == count.what(), "metric count and export must require successful completion");
    };
    Context no_metrics;
    no_metrics.mark_task_completed();
    check(no_metrics.completed_native_metric_count() == 0, "empty task exported metrics");
    Context successful;
    successful.record_native_metric(empty);
    reject_export(successful);
    check(successful.seal_native_metric_candidates().size() == 1, "sealing lost private native state");
    reject_export(successful);
    intercept<std::logic_error>([&] { successful.record_native_metric(empty); });
    successful.mark_task_completed();
    check(successful.completed_native_metric_count() == 1, "completed metric count lost a zero contribution");
    const auto completed = successful.completed_native_metrics();
    check(completed.size() == 1 && completed[0].accumulator == 17 && !completed[0].state,
        "successful zero contribution lost source identity");
    Context failed; failed.record_native_metric(empty);
    failed.mark_task_failed(error("failed body")); failed.mark_task_completed();
    reject_export(failed);
    Context killed; killed.record_native_metric(empty); killed.mark_interrupted("cancelled"); killed.mark_task_completed();
    reject_export(killed);
    Context bad; intercept<std::logic_error>([&] { bad.record_native_metric({17, "bad", {}}); });
}
} // namespace

TEST(TaskContext, IdentityAndThreadLocal) {
    identity_and_thread_local();
}

TEST(TaskContext, Callbacks) {
    callbacks();
}

TEST(TaskContext, CallbackFailures) {
    callback_failures();
}

TEST(TaskContext, CallbackConcurrency) {
    callback_concurrency();
}

TEST(TaskContext, CancellationAndResources) {
    cancellation_and_resources();
}

TEST(TaskContext, InterruptibleIterator) {
    interruptible_iterator();
}

TEST(TaskContext, NativeExecutionAndBody) {
    native_execution_and_body();
}

TEST(TaskContext, NativeMetricCompletion) {
    native_metric_completion();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
