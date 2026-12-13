#include "gtest_runner.hpp"
#include "lemo/execution/planning_owner_executor.hpp"
#include <atomic>
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
using lemo::execution::PlanningOwnerExecutor;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class F> void rejects(F action) {
    try { action(); } catch (const std::logic_error &) { return; }
    throw std::runtime_error("expected owner boundary rejection");
}
struct GraphLike { int *node; };
static_assert(!lemo::execution::PlanningOwnerResultTraits<GraphLike>::value);
static_assert(!lemo::execution::PlanningOwnerResultTraits<int *>::value);
static_assert(!lemo::execution::PlanningOwnerResultTraits<int &>::value);
static_assert(!lemo::execution::PlanningOwnerResultTraits<std::shared_ptr<int>>::value);

struct CaptureLifetime {
    std::thread::id &destroyed_on;
    std::atomic<bool> &destroyed;
    ~CaptureLifetime() {
        destroyed_on = std::this_thread::get_id();
        destroyed = true;
    }
};
struct LifecycleEvidence {
    std::thread::id owner;
    std::vector<std::string> events;
    std::exception_ptr failure;
    std::shared_future<void> start_release;
    std::promise<void> started, destroyed;
    std::atomic<bool> valid{true};
    std::atomic<bool> capture_destroyed{false};
    bool require_capture = false;
};
class LifecycleProbe final : public lemo::execution::OwnerLifecycle {
public:
    explicit LifecycleProbe(std::shared_ptr<LifecycleEvidence> evidence) : evidence_(std::move(evidence)) {}
    void start() override {
        evidence_->owner = std::this_thread::get_id();
        evidence_->events.push_back("start");
        evidence_->started.set_value();
        if (evidence_->start_release.valid()) evidence_->start_release.wait();
        if (evidence_->failure) std::rethrow_exception(evidence_->failure);
    }
    void stop() noexcept override {
        evidence_->valid = evidence_->valid.load() && evidence_->owner == std::this_thread::get_id() &&
            (!evidence_->require_capture || evidence_->capture_destroyed.load());
        evidence_->events.push_back("stop");
    }
    ~LifecycleProbe() noexcept override {
        evidence_->valid = evidence_->valid.load() && evidence_->owner == std::this_thread::get_id();
        evidence_->events.push_back("destroy");
        evidence_->destroyed.set_value();
    }
private:
    std::shared_ptr<LifecycleEvidence> evidence_;
};

void lifecycle_startup_handshake_and_failure() {
    using namespace std::chrono_literals;
    auto evidence = std::make_shared<LifecycleEvidence>();
    std::promise<void> release;
    evidence->start_release = release.get_future().share();
    auto started = evidence->started.get_future();
    auto construction = std::async(std::launch::async, [evidence] {
        return std::make_unique<PlanningOwnerExecutor>(std::make_unique<LifecycleProbe>(evidence));
    });
    started.wait();
    check(construction.wait_for(10ms) == std::future_status::timeout,
        "constructor waits for owner startup readiness");
    release.set_value();
    auto executor = construction.get();
    executor->invoke([&] {
        check(evidence->owner == std::this_thread::get_id(), "startup and action share owner");
    });
    std::thread one([&] { executor->close(); });
    std::thread two([&] { executor->close(); });
    one.join(); two.join();
    check(evidence->valid && evidence->events == std::vector<std::string>{"start", "stop", "destroy"},
        "double close stops and destroys lifecycle once on owner before join completes");

    evidence = std::make_shared<LifecycleEvidence>();
    evidence->failure = std::make_exception_ptr(113);
    std::exception_ptr received;
    try { PlanningOwnerExecutor failed(std::make_unique<LifecycleProbe>(evidence)); }
    catch (...) { received = std::current_exception(); }
    check(received == evidence->failure, "startup failure original exception identity");
    check(evidence->valid && evidence->owner != std::this_thread::get_id() &&
        evidence->events == std::vector<std::string>{"start", "stop", "destroy"},
        "partial startup stops and destroys on owner before constructor rethrows");
}

void lifecycle_capture_and_last_facade_order() {
    auto evidence = std::make_shared<LifecycleEvidence>();
    evidence->require_capture = true;
    auto destroyed = evidence->destroyed.get_future();
    auto executor = std::make_shared<PlanningOwnerExecutor>(std::make_unique<LifecycleProbe>(evidence));
    std::thread::id capture_thread;
    struct FinalRequest {
        std::shared_ptr<PlanningOwnerExecutor> executor;
        std::unique_ptr<CaptureLifetime> capture;
        void operator()() {
            executor->close();
            check(executor->invoke([] { return 17; }) == 17, "lifecycle close preserves admitted reentry");
        }
        // Reverse member destruction releases capture before the last facade.
    };
    auto *raw = executor.get();
    std::weak_ptr<PlanningOwnerExecutor> weak = executor;
    raw->invoke(FinalRequest{std::move(executor), std::unique_ptr<CaptureLifetime>(
        new CaptureLifetime{capture_thread, evidence->capture_destroyed})});
    destroyed.wait();
    check(weak.expired() && evidence->valid && capture_thread == evidence->owner &&
        evidence->events == std::vector<std::string>{"start", "stop", "destroy"},
        "capture release precedes lifecycle stop/destruction after final facade dies on owner");
}
void captures_released_before_completion() {
    PlanningOwnerExecutor executor;
    std::thread::id owner;
    executor.invoke([&] { owner = std::this_thread::get_id(); });
    for (int mode = 0; mode != 3; ++mode) {
        std::thread::id destroyed_on;
        std::atomic<bool> destroyed{false};
        const auto original = std::make_exception_ptr(71);
        std::exception_ptr received;
        auto capture = std::unique_ptr<CaptureLifetime>(new CaptureLifetime{destroyed_on, destroyed});
        if (mode == 0) {
            check(executor.invoke([capture = std::move(capture)] { return 29; }) == 29,
                "move-only capture returns value");
        } else if (mode == 1) {
            try {
                executor.invoke([capture = std::move(capture), original] {
                    std::rethrow_exception(original);
                });
            } catch (...) { received = std::current_exception(); }
            check(received == original, "capture release preserves original exception identity");
        } else {
            executor.invoke([&] {
                executor.close();
                executor.invoke([capture = std::move(capture)] {});
                check(destroyed.load() && destroyed_on == owner,
                    "inline drain releases captures before nested invoke returns");
            });
        }
        check(destroyed.load() && destroyed_on == owner,
            "value/void/error completion follows capture destruction on owner");
    }
}

void owner_serialization_and_reentry() {
    PlanningOwnerExecutor executor;
    check(!executor.is_owner_thread(), "caller is not planning owner");
    rejects([&] { executor.assert_owner_thread(); });
    std::thread::id owner;
    executor.invoke([&] { executor.assert_owner_thread(); owner = std::this_thread::get_id(); });
    check(owner != std::this_thread::get_id(), "dedicated owner thread");
    int total = 0;
    std::atomic<int> active{0};
    std::vector<std::thread> callers;
    for (int i = 0; i != 12; ++i) callers.emplace_back([&] {
        for (int n = 0; n != 40; ++n) executor.invoke([&] {
            check(std::this_thread::get_id() == owner, "stable owner identity");
            check(active.fetch_add(1) == 0, "planning invocations serialized");
            ++total;
            check(executor.invoke([&] { return total; }) == total, "inline owner reentry");
            active.fetch_sub(1);
        });
    });
    for (auto &caller : callers) caller.join();
    check(total == 480, "all concurrent invocations completed");
    const auto original = std::make_exception_ptr(37);
    std::exception_ptr received;
    try { executor.invoke([&] { std::rethrow_exception(original); }); }
    catch (...) { received = std::current_exception(); }
    check(received == original, "original exception pointer delivered");
    check(executor.invoke([] { return std::string("after failure"); }) == "after failure",
        "user failure does not stop owner");
}

void nested_failure_preserves_admitted_transaction() {
    PlanningOwnerExecutor executor;
    const auto original = std::make_exception_ptr(std::logic_error("nested owner failure"));
    executor.invoke([&] {
        executor.close();
        std::exception_ptr received;
        try {
            executor.invoke([&] { std::rethrow_exception(original); });
        } catch (...) {
            received = std::current_exception();
        }
        check(received == original, "nested failure after close changed exception identity");
        check(executor.invoke([] { return 91; }) == 91,
            "nested failure prevented remaining work in the admitted transaction");
    });
    executor.close();
    rejects([&] { executor.invoke([] {}); });
}

void close_racing_admission() {
    PlanningOwnerExecutor executor;
    std::promise<void> entered, release;
    auto entered_future = entered.get_future();
    auto release_future = release.get_future().share();
    std::atomic<int> executed{0}, refused{0};
    std::thread first([&] { executor.invoke([&] {
        entered.set_value(); release_future.wait(); ++executed;
    }); });
    entered_future.wait();
    std::vector<std::thread> callers;
    for (int i = 0; i != 40; ++i) callers.emplace_back([&] {
        try { executor.invoke([&] { ++executed; }); }
        catch (const std::logic_error &) { ++refused; }
    });
    std::atomic<int> closed{0};
    std::thread closer_one([&] { executor.close(); ++closed; });
    std::thread closer_two([&] { executor.close(); ++closed; });
    release.set_value();
    first.join();
    for (auto &caller : callers) caller.join();
    closer_one.join(); closer_two.join();
    check(executed + refused == 41 && closed == 2,
        "every racing submission completes or rejects; both closers join");
    rejects([&] { executor.invoke([] {}); });
    executor.close();
}

void owner_close_and_last_release() {
    {
        PlanningOwnerExecutor executor;
        executor.invoke([&] {
            executor.close();
            check(executor.invoke([&] {
                executor.assert_owner_thread();
                return executor.invoke([] { return 73; });
            }) == 73, "close drains accepted transaction including nested owner reentry");
        });
        executor.close();
        rejects([&] { executor.invoke([] {}); });
    }
    auto executor = std::make_shared<PlanningOwnerExecutor>();
    // Move the only facade root into its own invocation. invoke retains State,
    // so destruction on owner cannot invalidate the running queue or future.
    auto *raw = executor.get();
    std::weak_ptr<PlanningOwnerExecutor> weak = executor;
    raw->invoke([owned = std::move(executor)]() mutable { owned.reset(); });
    check(weak.expired(), "last facade root safely released on owner");
}

void closed_owner_transaction_drains() {
    PlanningOwnerExecutor executor;
    std::promise<void> closed, release;
    auto closed_future = closed.get_future();
    auto release_future = release.get_future().share();
    std::atomic<bool> nested_completed{false};
    std::thread caller([&] {
        executor.invoke([&] {
            executor.close();
            closed.set_value();
            release_future.wait();
            executor.invoke([&] { nested_completed = true; });
        });
    });
    closed_future.wait();
    rejects([&] { executor.invoke([] {}); });
    std::thread closer([&] { executor.close(); });
    release.set_value();
    caller.join(); closer.join();
    check(nested_completed, "external close joins admitted transaction with inline reentry");
}
}
static int run_contract_scenario(int argc, char **argv) {
    try {
        if (argc == 2 && std::string(argv[1]) == "nested-failure") {
            nested_failure_preserves_admitted_transaction();
            std::cout << "PASS nested-failure\n";
            return 0;
        }
        check(argc == 1, "unknown planning owner case");
        nested_failure_preserves_admitted_transaction();
        owner_serialization_and_reentry();
        close_racing_admission();
        owner_close_and_last_release();
        closed_owner_transaction_drains();
        captures_released_before_completion();
        lifecycle_startup_handshake_and_failure();
        lifecycle_capture_and_last_facade_order();
        std::cout << "planning owner executor tests passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(PlanningOwnerExecutorTest, nested_failure) {
    char program[] = "planning_owner_executor_test";
    char scenario[] = "nested-failure";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    if (argc == 1 || std::string(argv[1]) == "nested-failure")
        return run_contract_scenario(argc, argv);
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
