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
// C++ adaptation of Spark 4.0.1 util/ListenerBus.scala:36-166.
#pragma once
#include "cspark/rdd/listener_timer.hpp"
#include "cspark/rdd/thread_interruption.hpp"
#include "cspark/rdd/shuffle_services.hpp"
#include "cspark/configuration/internal_config.hpp"
#include "cspark/configuration/spark_conf.hpp"
#include <algorithm>
#include <exception>
#include <iostream>
#include <memory>
#include <mutex>
#include <type_traits>
#include <typeinfo>
#include <vector>
namespace cspark::util {
namespace listener_bus_detail {
template<class L, class = void> struct HasEquals : std::false_type {};
template<class L> struct HasEquals<L, std::void_t<decltype(std::declval<const L &>().equals(std::declval<const L &>()))>> : std::true_type {};
}
template<class L, class E> class ListenerBus {
    static_assert(std::is_polymorphic_v<L>, "Native listeners must preserve runtime class identity");
public:
    using ListenerPtr = std::shared_ptr<L>;
    ListenerBus() : listeners_plus_timers_(std::make_shared<const Entries>()) {}
    virtual ~ListenerBus() = default;
    ListenerBus(const ListenerBus &) = delete;
    ListenerBus &operator=(const ListenerBus &) = delete;
    std::vector<ListenerPtr> listeners() const {
        const auto snapshot = std::atomic_load(&listeners_plus_timers_);
        std::vector<ListenerPtr> result;
        for (const auto &entry : *snapshot) result.push_back(entry->listener);
        return result;
    }
    void add_listener(ListenerPtr listener) {
        if (!listener) throw std::invalid_argument("null listener");
        auto timer = get_timer(listener); // Before publication, even for a duplicate listener.
        auto entry = std::make_shared<const Entry>(Entry{std::move(listener), std::move(timer)});
        std::lock_guard<std::mutex> lock(listeners_mutex_);
        auto next = std::make_shared<Entries>(*std::atomic_load(&listeners_plus_timers_));
        next->push_back(std::move(entry));
        publish(std::move(next));
    }
    void remove_listener(const ListenerPtr &listener) {
        const auto initial = std::atomic_load(&listeners_plus_timers_);
        EntryPtr target;
        for (const auto &entry : *initial) if (entry->listener == listener) { target = entry;break; }
        if (!target) return;
        // The source first finds a tuple by listener identity, then COW.remove
        // removes the first equal tuple. Preserve both, rather than pointer-only removal.
        for (;;) {
            const auto snapshot = std::atomic_load(&listeners_plus_timers_);
            size_t index = 0;
            while (index < snapshot->size() && !entries_equal(target, (*snapshot)[index])) ++index;
            if (index == snapshot->size()) return;
            std::lock_guard<std::mutex> lock(listeners_mutex_);
            if (std::atomic_load(&listeners_plus_timers_) != snapshot) continue;
            auto next = std::make_shared<Entries>(*snapshot);
            next->erase(next->begin() + index);
            publish(std::move(next));
            return;
        }
    }
    void remove_all_listeners() {
        std::shared_ptr<const Entries> next = std::make_shared<Entries>();
        std::shared_ptr<const Entries> previous;
        {
            std::lock_guard<std::mutex> lock(listeners_mutex_);
            previous = std::atomic_exchange(&listeners_plus_timers_, std::move(next));
        }
        // Native destruction can reenter registration; release the old snapshot
        // only after the writer lock, unlike deferred JVM object reclamation.
    }
    virtual void remove_listener_on_error(const ListenerPtr &listener) { remove_listener(listener); }
    // As in the source, the caller serializes all posts onto one dispatch thread.
    void post_to_all(const E &event) {
        const auto snapshot = std::atomic_load(&listeners_plus_timers_);
        for (const auto &entry : *snapshot) {
            auto context = entry->timer ? entry->timer->time() : nullptr; // Outside source try/finally.
            std::exception_ptr pending;
            try {
                do_post_event(entry->listener, event);
                if (ThreadInterruption::interrupted()) throw EventLoopInterrupted();
            } catch (const EventLoopInterrupted &) {
                try {
                    log_listener_error(entry->listener, std::current_exception(), true);
                    remove_listener_on_error(entry->listener);
                } catch (...) { pending = std::current_exception(); }
            } catch (...) {
                const auto error = std::current_exception();
                try {
                    if (!is_non_fatal(error) || is_ignorable_exception(error)) std::rethrow_exception(error);
                    log_listener_error(entry->listener, error, false);
                } catch (...) { pending = std::current_exception(); }
            }
            // Explicit finally: stop/config/log failures replace pending failures,
            // and stop can throw without violating a native destructor's noexcept.
            if (context) {
                const auto elapsed = context->stop();
                if (log_slow_event_enabled() && elapsed > log_slow_event_threshold())
                    log_slow_event(entry->listener, event, elapsed);
            }
            if (pending) std::rethrow_exception(pending);
        }
    }
    template<class T> std::vector<std::shared_ptr<T>> find_listeners_by_class() const {
        static_assert(std::is_base_of_v<L, T>, "listener ClassTag must be a subtype");
        std::vector<std::shared_ptr<T>> result;
        for (const auto &listener : listeners()) if (typeid(*listener) == typeid(T))
            result.push_back(std::static_pointer_cast<T>(listener));
        return result;
    }
protected:
    virtual std::shared_ptr<metrics::Timer> get_timer(const ListenerPtr &) { return {}; }
    virtual void do_post_event(const ListenerPtr &, const E &) = 0;
    virtual bool is_ignorable_exception(std::exception_ptr) const { return false; }
    virtual bool is_non_fatal(std::exception_ptr error) const noexcept {
        try { std::rethrow_exception(error); }
        catch (const EventLoopInterrupted &) { return false; }
        catch (const std::bad_alloc &) { return false; }
        catch (const std::exception &) { return true; }
        catch (...) { return false; }
    }
    virtual void log_listener_error(const ListenerPtr &listener, std::exception_ptr error, bool interrupted) const {
        std::cerr << (interrupted ? "Interrupted while posting to " : "Listener ") << typeid(*listener).name() << ": ";
        try { std::rethrow_exception(error); }
        catch (const std::exception &value) { std::cerr << value.what() << '\n'; }
        catch (...) { std::cerr << "non-standard exception\n"; }
    }
    virtual void log_slow_event(const ListenerPtr &listener, const E &, int64_t elapsed) const {
        // Until payload formatting/redaction is migrated, log types only, never raw event values.
        std::clog << "Process of event " << typeid(E).name() << " by listener " << typeid(*listener).name()
            << " took " << static_cast<double>(elapsed) / 1000000.0 << "ms\n";
    }
private:
    struct Entry { const ListenerPtr listener; const std::shared_ptr<metrics::Timer> timer; };
    using EntryPtr = std::shared_ptr<const Entry>;
    using Entries = std::vector<EntryPtr>;
    static bool entries_equal(const EntryPtr &a, const EntryPtr &b) {
        if (a == b) return true;
        bool same;
        if constexpr (listener_bus_detail::HasEquals<L>::value) same = a->listener->equals(*b->listener);
        else same = a->listener == b->listener;
        return same && a->timer == b->timer;
    }
    void publish(std::shared_ptr<Entries> entries) {
        std::atomic_store(&listeners_plus_timers_, std::shared_ptr<const Entries>(std::move(entries)));
    }
    const std::shared_ptr<SparkEnv> &environment() const {
        std::call_once(env_once_, [this] { env_ = SparkEnv::get(); });
        return env_;
    }
    bool log_slow_event_enabled() const {
        std::call_once(slow_enabled_once_, [this] {
            const auto &env = environment();
            slow_enabled_ = env ? env->conf().get(*internal::config::Package::get().listener_bus_log_slow_event_enabled) : false;
        });
        return slow_enabled_;
    }
    int64_t log_slow_event_threshold() const {
        std::call_once(slow_threshold_once_, [this] {
            const auto &env = environment();
            slow_threshold_ = env ? env->conf().get(*internal::config::Package::get().listener_bus_log_slow_event_time_threshold) : INT64_MAX;
        });
        return slow_threshold_;
    }
    mutable std::mutex listeners_mutex_;
    std::shared_ptr<const Entries> listeners_plus_timers_;
    mutable std::once_flag env_once_, slow_enabled_once_, slow_threshold_once_;
    mutable std::shared_ptr<SparkEnv> env_;
    mutable bool slow_enabled_ = false;
    mutable int64_t slow_threshold_ = INT64_MAX;
};
}
