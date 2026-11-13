#pragma once
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <type_traits>
#include <vector>
#include <utility>

namespace cspark {
class Cancelled : public std::runtime_error {
public:
    Cancelled() : std::runtime_error("query cancelled") {}
};

// Process-local cancellation. Callbacks may only signal independent wait state
// or cancel an RPC; they must never enter role locks, perform IO or join work.
class CancellationSource {
    struct Callback {
        std::mutex mutex;
        std::function<void()> action;
        void invoke() noexcept {
            std::lock_guard<std::mutex> lock(mutex);
            if (action) try { action(); } catch (...) {}
        }
    };
    struct State {
        std::mutex mutex;
        bool cancelled = false;
        std::vector<std::weak_ptr<Callback>> callbacks;
    };
    struct Subscription {
        std::shared_ptr<Callback> callback;
        ~Subscription() {
            // Drain an in-flight callback before its captured resources exit.
            std::lock_guard<std::mutex> lock(callback->mutex);
            callback->action = {};
        }
    };
public:
    class Token {
    public:
        bool cancelled() const {
            if (!state_) return false;
            std::lock_guard<std::mutex> lock(state_->mutex);
            return state_->cancelled;
        }
        std::shared_ptr<void> subscribe(std::function<void()> action) const {
            if (!state_) return {};
            auto callback = std::make_shared<Callback>(); callback->action = std::move(action);
            auto subscription = std::make_shared<Subscription>(); subscription->callback = callback;
            bool cancelled;
            {
                std::lock_guard<std::mutex> lock(state_->mutex);
                for (auto it = state_->callbacks.begin(); it != state_->callbacks.end();)
                    if (it->expired()) it = state_->callbacks.erase(it); else ++it;
                cancelled = state_->cancelled;
                if (!cancelled) state_->callbacks.push_back(callback);
            }
            if (cancelled) callback->invoke();
            return subscription;
        }
    private:
        friend class CancellationSource;
        explicit Token(std::shared_ptr<State> state) : state_(std::move(state)) {}
        std::shared_ptr<State> state_;
    };
    Token token() const { return Token(state_); }
    bool cancelled() const { return token().cancelled(); }
    void cancel() const noexcept {
        std::lock_guard<std::mutex> lock(state_->mutex);
        if (state_->cancelled) return;
        state_->cancelled = true;
        for (auto &weak : state_->callbacks) if (auto callback = weak.lock()) callback->invoke();
    }
private:
    std::shared_ptr<State> state_ = std::make_shared<State>();
};

// A check-only callback remains useful for synchronous computation. Blocking
// consumers must also carry tokens for every asynchronously mutable stop source.
class CancellationContext {
public:
    CancellationContext() = default;
    template<class F, std::enable_if_t<!std::is_same_v<std::decay_t<F>, CancellationContext>, int> = 0>
    CancellationContext(F &&check) : check_(std::forward<F>(check)) {}
    CancellationContext with(CancellationSource::Token token) const {
        auto result = *this; result.tokens_.push_back(std::move(token)); return result;
    }
    void operator()() const {
        for (const auto &token : tokens_) if (token.cancelled()) throw Cancelled();
        if (check_) check_();
    }
    explicit operator bool() const { return bool(check_) || !tokens_.empty(); }
    operator std::function<void()>() const { return [copy=*this] { copy(); }; }
    std::shared_ptr<void> subscribe(const std::function<void()> &wake) const {
        if (tokens_.empty()) return {};
        auto subscriptions = std::make_shared<std::vector<std::shared_ptr<void>>>();
        subscriptions->reserve(tokens_.size());
        for (const auto &token : tokens_) subscriptions->push_back(token.subscribe(wake));
        return subscriptions;
    }
private:
    std::function<void()> check_;
    std::vector<CancellationSource::Token> tokens_;
};

// Generation is captured BEFORE checking a predicate or calling an external
// cancellation check. Thus notification-before-wait remains observable.
class CancellationEvent {
    struct State {
        std::mutex mutex;
        std::condition_variable changed;
        uint64_t generation = 0;
        void notify() {
            { std::lock_guard<std::mutex> lock(mutex); ++generation; }
            changed.notify_all();
        }
    };
public:
    uint64_t version() const {
        std::lock_guard<std::mutex> lock(state_->mutex); return state_->generation;
    }
    std::function<void()> notifier() const { return [state=state_] { state->notify(); }; }
    void notify_all() const { state_->notify(); }
    template<class Mutex> void wait(std::unique_lock<Mutex> &owner, uint64_t seen) const {
        owner.unlock();
        try {
            std::unique_lock<std::mutex> lock(state_->mutex);
            state_->changed.wait(lock, [&] { return state_->generation != seen; });
        } catch (...) { owner.lock(); throw; }
        owner.lock();
    }
    template<class Mutex> void wait(std::unique_lock<Mutex> &owner) const { wait(owner, version()); }
    template<class Mutex> void wait_until(std::unique_lock<Mutex> &owner,
        std::chrono::steady_clock::time_point deadline) const {
        const auto seen = version();
        owner.unlock();
        try {
            std::unique_lock<std::mutex> lock(state_->mutex);
            state_->changed.wait_until(lock, deadline, [&] { return state_->generation != seen; });
        } catch (...) { owner.lock(); throw; }
        owner.lock();
    }
private:
    std::shared_ptr<State> state_ = std::make_shared<State>();
};
} // namespace cspark
