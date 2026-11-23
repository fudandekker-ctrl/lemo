/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/util/lazy_try.hpp"
#include <atomic>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {
using cspark::catalyst::LazyTry;
void check(bool condition, const std::string &message) {
    if (!condition) throw std::runtime_error(message);
}
template<class F> std::exception_ptr failure(F &&action) {
    try { action(); } catch (...) { return std::current_exception(); }
    throw std::runtime_error("expected failure");
}
struct MarkerError : std::runtime_error {
    explicit MarkerError(std::shared_ptr<int> marker)
        : std::runtime_error("first execution failed"), marker(std::move(marker)) {}
    std::shared_ptr<int> marker;
};
void success_and_failure() {
    int calls = 0;
    LazyTry<int> value([&] { return ++calls; });
    check(calls == 0, "initialization must be deferred");
    check(value.get() == 1 && value.get() == 1 && calls == 1, "initialize once");
    check(&value.get() == &value.get(), "stable stored value");
    auto marker = std::make_shared<int>(7);
    int failures = 0;
    LazyTry<int> failed([&]() -> int { ++failures; throw MarkerError(marker); });
    auto first = failure([&] { failed.get(); });
    auto second = failure([&] { failed.get(); });
    check(first == second && failures == 1, "cache the original exception without retry");
    try { std::rethrow_exception(second); }
    catch (const MarkerError &e) {
        check(e.marker == marker && std::string(e.what()) == "first execution failed",
              "exception subtype and payload must survive");
    }
    int nonstandard_calls = 0;
    LazyTry<int> nonstandard([&]() -> int { ++nonstandard_calls; throw 73; });
    for (int i = 0; i < 2; ++i) {
        try { nonstandard.get(); throw std::runtime_error("missing nonstandard failure"); }
        catch (int v) { check(v == 73, "nonstandard exception payload"); }
    }
    check(nonstandard_calls == 1, "nonstandard application exception cached");
    LazyTry<int> outer([&] { return failed.get(); });
    check(failure([&] { outer.get(); }) == first && failures == 1,
          "nested LazyTry preserves original failure");
}
void concurrent_access(bool should_fail) {
    std::atomic<int> calls{0};
    std::promise<void> start;
    auto ready = start.get_future().share();
    auto marker = std::make_shared<int>(19);
    LazyTry<std::shared_ptr<int>> value([&] {
        ++calls;
        if (should_fail) throw MarkerError(marker);
        return marker;
    });
    std::vector<std::future<std::exception_ptr>> readers;
    for (int i = 0; i < 8; ++i) {
        readers.push_back(std::async(std::launch::async, [&] {
            ready.wait();
            try {
                check(value.get() == marker, "published initialized payload");
                return std::exception_ptr{};
            } catch (...) { return std::current_exception(); }
        }));
    }
    start.set_value();
    std::exception_ptr original;
    for (auto &reader : readers) {
        auto error = reader.get();
        if (!should_fail) { if (error) std::rethrow_exception(error); }
        else {
            check(static_cast<bool>(error), "concurrent failure missing");
            if (!original) original = error;
            check(error == original, "concurrent readers must observe the same failure");
            try { std::rethrow_exception(error); }
            catch (const MarkerError &e) { check(e.marker == marker, "concurrent error payload"); }
        }
    }
    check(calls == 1, "contending first readers initialized more than once");
}
void independent_locks() {
    struct Container {
        std::mutex mutex;
        std::atomic<int> initialized{0};
        LazyTry<int> a{[this] { initialized = 1; return 1; }};
        LazyTry<int> b{[this] {
            auto task = std::async(std::launch::async, [this] { return a.get(); });
            return task.get();
        }};
    } container;
    // Source LazyTrySuite: b may wait for another thread initializing a.
    // Neither wrapper may acquire the containing object's monitor.
    std::lock_guard<std::mutex> lock(container.mutex);
    check(container.initialized == 0 && container.b.get() == 1 && container.initialized == 1,
          "different lazy fields must use independent locks");
}
void allocation_failure_and_handles() {
    int attempts = 0;
    LazyTry<int> value([&] {
        if (++attempts == 1) throw std::bad_alloc();
        return 42;
    });
    try { value.get(); throw std::runtime_error("missing allocation failure"); }
    catch (const std::bad_alloc &) {}
    check(value.get() == 42 && value.get() == 42 && attempts == 2,
          "allocation failure must escape and allow retry");
    int effects = 0;
    LazyTry<void> unit([&] { ++effects; });
    unit.get(); unit.get();
    check(effects == 1, "void initializer completion cached");
    LazyTry<void> failed([&] { ++effects; throw MarkerError(std::make_shared<int>(1)); });
    check(failure([&] { failed.get(); }) == failure([&] { failed.get(); }) && effects == 2,
          "void failure cached");
    LazyTry<std::unique_ptr<int>> handle([] { return std::make_unique<int>(89); });
    check(*handle.get() == 89 && handle.get().get() == handle.get().get(),
          "move-only execution handle must retain identity");
    std::weak_ptr<int> lifetime;
    {
        LazyTry<std::shared_ptr<int>> owned([&] {
            auto item = std::make_shared<int>(97); lifetime = item; return item;
        });
        owned.get();
        check(!lifetime.expired(), "wrapper owns the initialized result");
    }
    check(lifetime.expired(), "wrapper destruction releases its result");
    try {
        LazyTry<int> missing{std::function<int()>{}};
        throw std::runtime_error("accepted empty initializer");
    } catch (const std::invalid_argument &) {}
}
} // namespace
int main() {
    try {
        success_and_failure();
        concurrent_access(false);
        concurrent_access(true);
        independent_locks();
        allocation_failure_and_handles();
        std::cout << "LazyTry contracts passed\n";
        return 0;
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
