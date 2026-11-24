#include "cspark/execution/planning_owner_executor.hpp"
#include <condition_variable>
#include <deque>
#include <mutex>
#include <stdexcept>
#include <thread>

namespace cspark::execution {
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e
// EventLoop.scala: exclusive event thread, FIFO admission, serial callbacks.
// Native adaptation: synchronous packaged tasks preserve exception identity;
// close drains accepted work instead of Spark stop's interrupted queue exit.
struct PlanningOwnerExecutor::State {
    std::mutex lock;
    std::condition_variable changed;
    std::deque<std::function<void()>> queue;
    bool closed = false;
    bool joining = false;
    bool joined = false;
    bool exited = false;
    bool executing = false;
    std::thread::id owner;
    std::thread worker;
    ~State() {
        if (worker.joinable()) {
            if (worker.get_id() == std::this_thread::get_id()) worker.detach();
            else worker.join();
        }
    }
};

PlanningOwnerExecutor::PlanningOwnerExecutor() : state_(std::make_shared<State>()) {
    const auto state = state_;
    std::lock_guard<std::mutex> guard(state->lock);
    state->worker = std::thread([state] { run(state); });
    state->owner = state->worker.get_id();
}
PlanningOwnerExecutor::~PlanningOwnerExecutor() { close(); }

bool PlanningOwnerExecutor::is_owner_thread() const {
    const auto state = state_;
    std::lock_guard<std::mutex> guard(state->lock);
    return !state->exited && state->owner == std::this_thread::get_id();
}
void PlanningOwnerExecutor::assert_owner_thread() const {
    if (!is_owner_thread()) throw std::logic_error("planning graph access requires owner thread");
}
void PlanningOwnerExecutor::dispatch(const std::shared_ptr<State> &state, std::function<void()> action) {
    bool inline_call;
    {
        std::lock_guard<std::mutex> guard(state->lock);
        inline_call = state->executing && state->owner == std::this_thread::get_id();
        if (state->closed && !inline_call) throw std::logic_error("planning owner executor is closed");
        if (!inline_call) state->queue.push_back(std::move(action));
    }
    if (inline_call) action();
    else state->changed.notify_one();
}
void PlanningOwnerExecutor::run(const std::shared_ptr<State> &state) {
    for (;;) {
        std::function<void()> action;
        {
            std::unique_lock<std::mutex> guard(state->lock);
            state->changed.wait(guard, [&] { return state->closed || !state->queue.empty(); });
            if (state->queue.empty()) {
                state->exited = true;
                state->changed.notify_all();
                return;
            }
            action = std::move(state->queue.front());
            state->queue.pop_front();
            state->executing = true;
        }
        action(); // packaged_task captures user exceptions in its future.
        {
            std::lock_guard<std::mutex> guard(state->lock);
            state->executing = false;
        }
    }
}
void PlanningOwnerExecutor::close() {
    const auto state = state_;
    std::thread worker;
    {
        std::unique_lock<std::mutex> guard(state->lock);
        state->closed = true;
        state->changed.notify_all();
        if (!state->exited && state->owner == std::this_thread::get_id()) return;
        state->changed.wait(guard, [&] { return !state->joining; });
        if (state->joined) return;
        state->joining = true;
        worker = std::move(state->worker);
    }
    try { worker.join(); }
    catch (...) {
        {
            std::lock_guard<std::mutex> guard(state->lock);
            state->worker = std::move(worker);
            state->joining = false;
        }
        state->changed.notify_all();
        throw;
    }
    {
        std::lock_guard<std::mutex> guard(state->lock);
        state->joined = true;
        state->joining = false;
    }
    state->changed.notify_all();
}
} // namespace cspark::execution
