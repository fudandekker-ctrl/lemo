#include "cspark/execution/planning_owner_executor.hpp"
#include <atomic>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
using cspark::execution::PlanningOwnerExecutor;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class F> void rejects(F action) {
    try { action(); } catch (const std::logic_error &) { return; }
    throw std::runtime_error("expected owner boundary rejection");
}
struct GraphLike { int *node; };
static_assert(!cspark::execution::PlanningOwnerResultTraits<GraphLike>::value);
static_assert(!cspark::execution::PlanningOwnerResultTraits<int *>::value);
static_assert(!cspark::execution::PlanningOwnerResultTraits<int &>::value);
static_assert(!cspark::execution::PlanningOwnerResultTraits<std::shared_ptr<int>>::value);

struct CaptureLifetime {
    std::thread::id &destroyed_on;
    std::atomic<bool> &destroyed;
    ~CaptureLifetime() {
        destroyed_on = std::this_thread::get_id();
        destroyed = true;
    }
};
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
int main() {
    try {
        owner_serialization_and_reentry();
        close_racing_admission();
        owner_close_and_last_release();
        closed_owner_transaction_drains();
        captures_released_before_completion();
        std::cout << "planning owner executor tests passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
