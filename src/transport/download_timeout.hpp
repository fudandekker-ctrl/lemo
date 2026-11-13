#pragma once
#include <grpcpp/alarm.h>
#include <grpcpp/client_context.h>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <memory>
#include <mutex>

namespace cspark::transport_detail {
// Per-stream progress on gRPC's shared timer engine. No download owns a thread
// or queues a timer per chunk; only the current alarm is outstanding.
class DownloadTimeout {
    using Clock = std::chrono::steady_clock;
    struct State {
        explicit State(grpc::ClientContext &value, int timeout)
            : context(value), interval(timeout), expires(Clock::now() + interval) {}
        grpc::ClientContext &context;
        const std::chrono::milliseconds interval;
        Clock::time_point expires;
        std::mutex mutex;
        std::condition_variable changed;
        bool done = false;
        bool waiting = true;
        bool pending = false;
        bool expired = false;
        std::exception_ptr error;
    };
    std::shared_ptr<State> state_;
    grpc::Alarm alarm_;

    // Called with State::mutex held, including rearming from a callback. Set
    // and Cancel must never race (grpc::Alarm's public API contract).
    static void arm(const std::shared_ptr<State> &state, grpc::Alarm *alarm) {
        const auto remaining = state->expires - Clock::now();
        // Use a monotonic deadline even when wall time is adjusted.
        const auto nanos = std::chrono::duration_cast<std::chrono::nanoseconds>(remaining).count();
        const auto deadline = gpr_time_add(gpr_now(GPR_CLOCK_MONOTONIC),
            gpr_time_from_nanos(nanos, GPR_TIMESPAN));
        alarm->Set(deadline, [state, alarm](bool ok) { fired(state, alarm, ok); });
        state->pending = true;
    }
    // Own a copy before rearming: Set replaces the Alarm's old callback and
    // destroys its captures while the old invocation is still returning.
    static void fired(std::shared_ptr<State> state, grpc::Alarm *alarm, bool ok) {
        std::lock_guard<std::mutex> lock(state->mutex);
        state->pending = false;
        if (!state->done && ok && state->waiting) {
            if (Clock::now() >= state->expires) {
                state->expired = true;
                state->context.TryCancel();
            } else {
                try { arm(state, alarm); }
                catch (...) {
                    // Allocation failure while rearming cannot escape a
                    // gRPC callback or leave a blocking reader unbounded.
                    state->error = std::current_exception();
                    state->context.TryCancel();
                }
            }
        }
        state->changed.notify_all();
    }

public:
    DownloadTimeout(grpc::ClientContext &context, int timeout)
        : state_(std::make_shared<State>(context, timeout)) {
        std::lock_guard<std::mutex> lock(state_->mutex);
        arm(state_, &alarm_);
    }
    DownloadTimeout(const DownloadTimeout &) = delete;
    DownloadTimeout &operator=(const DownloadTimeout &) = delete;
    ~DownloadTimeout() {
        std::unique_lock<std::mutex> lock(state_->mutex);
        state_->done = true;
        if (state_->pending) alarm_.Cancel();
        state_->changed.wait(lock, [&] { return !state_->pending; });
        // The callback has no access to context or alarm after unlocking. Its
        // shared State remains alive until gRPC releases the callback itself.
    }
    void received() {
        std::lock_guard<std::mutex> lock(state_->mutex);
        if (state_->error) std::rethrow_exception(state_->error);
        // Local consumption is not a network stall. The next Read/Finish
        // resumes a fresh bounded wait; completed bytes alone are not success.
        state_->waiting = false;
    }
    void resume() {
        std::lock_guard<std::mutex> lock(state_->mutex);
        if (state_->error) std::rethrow_exception(state_->error);
        state_->waiting = true;
        state_->expires = Clock::now() + state_->interval;
        if (!state_->pending && !state_->expired) arm(state_, &alarm_);
    }
    bool expired() const {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->expired;
    }
    void rethrow_error() const {
        std::lock_guard<std::mutex> lock(state_->mutex);
        if (state_->error) std::rethrow_exception(state_->error);
    }
};
} // namespace cspark::transport_detail
