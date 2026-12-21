#pragma once

#include <algorithm>
#include <chrono>

namespace lemo::read_detail {

// All accesses are serialized by the manager lock. A notification only makes a
// scope eligible for another check. The journal determines whether it can close.
class ReadPollSchedule {
public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    TimePoint due() const {
        return polling_ ? TimePoint::max() : deadline_;
    }
    void notify(TimePoint now, bool awaiting_workers = false) {
        if (backoff_) return;
        // Coordinator already initiated CloseQuery. Give the Worker reaper a
        // turn before Registry's first probe, without blocking either thread.
        const auto due = awaiting_workers ? now + std::chrono::milliseconds(20) : now;
        deadline_ = std::min(deadline_, due);
    }
    void begin() {
        polling_ = true;
        backoff_ = false;
        deadline_ = TimePoint::max();
    }
    void complete(TimePoint now, bool failed) {
        polling_ = false;
        const auto fallback = now + std::chrono::milliseconds(250);
        // Keep progress reported during a poll, but never turn a failed RPC
        // or journal write into an immediate retry.
        backoff_ = failed;
        deadline_ = failed ? fallback : std::min(deadline_, fallback);
    }

private:
    TimePoint deadline_{};
    bool polling_ = false;
    bool backoff_ = false;
};

}
