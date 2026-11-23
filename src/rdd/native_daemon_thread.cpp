/*
 * Native thread support for Spark 4.0.1 and Scala 2.13.16 DynamicVariable.
 * Licensed under Apache License 2.0. https://www.apache.org/licenses/LICENSE-2.0
 * DynamicVariable adaptation copyright EPFL and Lightbend, Inc. dba Akka.
 * Runtime references are documented in the owning scheduler contract.
 */
#include "cspark/rdd/native_daemon_thread.hpp"
#include "cspark/rdd/thread_interruption.hpp"
#include <chrono>
#include <algorithm>
#include <condition_variable>
#include <future>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
namespace cspark::util {
struct NativeDaemonThread::State {
    State(std::string value,std::function<void()> target)
        : name(std::move(value)), body(std::move(target)), inherited(ThreadContext::capture()) {}
    const std::string name;
    std::function<void()> body;
    std::optional<ThreadContext::Snapshot> inherited;
    std::mutex lock;
    std::condition_variable changed;
    std::thread worker;
    std::thread::id worker_id;
    bool starting=false,started=false,published=false,bootstrap_done=false,joining=false,joined=false;
    std::exception_ptr bootstrap_error,uncaught;
    std::promise<void> completion;
    std::shared_future<void> finished;
    ~State() {
        // Abandoning a daemon handle is not a termination fence. Its worker
        // owns the state through callback execution; deferred promise readiness
        // has its own standard-library ownership through thread-local cleanup.
        if (worker.joinable()) worker.detach();
    }
};
NativeDaemonThread::NativeDaemonThread(std::string name,std::function<void()> body)
    : state_(std::make_shared<State>(std::move(name),std::move(body))) {}
std::string NativeDaemonThread::name() const { return state_->name; }
void NativeDaemonThread::start(std::shared_ptr<void> keep_alive) {
    const auto state=state_;
    {
        std::lock_guard<std::mutex> guard(state->lock);
        if (state->starting || state->started) throw std::logic_error(state->name+" already started");
        state->completion=std::promise<void>();state->finished=state->completion.get_future().share();
        state->bootstrap_done=false;state->bootstrap_error={};state->starting=true;
    }
    std::thread worker;
    try { worker=std::thread([state,keep_alive=std::move(keep_alive)]() mutable { run(state,std::move(keep_alive)); }); }
    catch (...) {
        { std::lock_guard<std::mutex> guard(state->lock);state->starting=false; }
        state->changed.notify_all();throw;
    }
    std::unique_lock<std::mutex> guard(state->lock);
    state->changed.wait(guard,[&] { return state->bootstrap_done; });
    if (state->bootstrap_error) {
        auto error=state->bootstrap_error;guard.unlock();worker.join();guard.lock();
        state->starting=false;guard.unlock();state->changed.notify_all();std::rethrow_exception(error);
    }
    state->worker_id=worker.get_id();state->worker=std::move(worker);
    state->started=true;state->starting=false;state->published=true;
    guard.unlock();state->changed.notify_all();
}
void NativeDaemonThread::run(std::shared_ptr<State> state,std::shared_ptr<void> keep_alive) noexcept {
    // Register completion before accepting user work. Readiness is delayed until
    // all C++ thread_local destructors finish, unlike a callback-done condition.
    try { state->completion.set_value_at_thread_exit(); }
    catch (...) {
        { std::lock_guard<std::mutex> guard(state->lock);state->bootstrap_error=std::current_exception();state->bootstrap_done=true; }
        state->changed.notify_all();return;
    }
    std::function<void()> body;
    std::optional<ThreadContext::Snapshot> inherited;
    {
        std::unique_lock<std::mutex> guard(state->lock);state->bootstrap_done=true;state->changed.notify_all();
        state->changed.wait(guard,[&] { return state->published; });
        body=std::move(state->body);inherited.emplace(std::move(*state->inherited));state->inherited.reset();
    }
    std::exception_ptr error;
    try {
        auto binding=ThreadContext::bind(*inherited);inherited.reset();
        try { if (body) body(); } catch (...) { error=std::current_exception(); }
        body={};keep_alive.reset();
    } catch (...) { error=std::current_exception(); }
    body={};inherited.reset();keep_alive.reset();
    { std::lock_guard<std::mutex> guard(state->lock);state->uncaught=std::move(error); }
}
bool NativeDaemonThread::join(int64_t timeout_ms) {
    if (timeout_ms<0) throw std::invalid_argument("timeout value is negative");
    const auto state=state_;
    std::shared_future<void> finished;
    {
        std::unique_lock<std::mutex> guard(state->lock);
        state->changed.wait(guard,[&] { return !state->starting; });
        if (!state->started) return true; // NEW is not alive; a later start is still possible.
        if (state->joined) return true;
        // Native ids may be reused after exit; only a still-live worker is self.
        if (state->worker_id==std::this_thread::get_id() &&
            state->finished.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready)
            throw std::logic_error("Cannot join current native thread");
        finished=state->finished;
    }
    if (finished.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready && ThreadInterruption::interrupted())
        throw EventLoopInterrupted();
    if (!timeout_ms) finished.wait();
    else {
        constexpr int64_t maximum=24LL*60*60*1000; // Bound chrono conversion even for Long.MAX_VALUE milliseconds.
        int64_t remaining=timeout_ms;
        for (;;) {
            const auto slice=std::min(remaining,maximum);
            if (finished.wait_for(std::chrono::milliseconds(slice))==std::future_status::ready) break;
            remaining-=slice;if (!remaining) return false;
        }
    }
    std::thread worker;
    {
        std::unique_lock<std::mutex> guard(state->lock);
        state->changed.wait(guard,[&] { return !state->joining; });
        if (state->joined) return true;
        state->joining=true;worker=std::move(state->worker);
    }
    try { worker.join(); }
    catch (...) {
        { std::lock_guard<std::mutex> guard(state->lock);state->worker=std::move(worker);state->joining=false; }
        state->changed.notify_all();throw;
    }
    { std::lock_guard<std::mutex> guard(state->lock);state->joined=true;state->joining=false; }
    state->changed.notify_all();return true;
}
bool NativeDaemonThread::is_current() const {
    std::lock_guard<std::mutex> guard(state_->lock);
    return state_->started && !state_->joined && state_->worker_id==std::this_thread::get_id() &&
        state_->finished.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready;
}
bool NativeDaemonThread::is_alive() const {
    std::lock_guard<std::mutex> guard(state_->lock);
    return state_->started && !state_->joined && state_->finished.wait_for(std::chrono::milliseconds(0))!=std::future_status::ready;
}
std::exception_ptr NativeDaemonThread::uncaught_error() const { std::lock_guard<std::mutex> guard(state_->lock);return state_->uncaught; }
}
