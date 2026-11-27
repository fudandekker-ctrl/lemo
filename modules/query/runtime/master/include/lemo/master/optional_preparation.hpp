#pragma once

#include "lemo/query/execution_preparation.hpp"
#include <algorithm>
#include <optional>
#include <stdexcept>

namespace lemo {
// Query-local admission aid. It never owns a data dependency, resource permit,
// TaskSet or output selection. A callback may request a delay, not a dispatch.
class OptionalPreparation {
public:
    using Clock = PreparationClock;
    using Time = PreparationTime;

    explicit OptionalPreparation(std::chrono::milliseconds limit = std::chrono::milliseconds(1000))
        : limit_(limit) {
        if (limit.count() < 0 || limit > std::chrono::milliseconds(1000))
            throw std::invalid_argument("optional preparation limit must be 0..1000ms");
    }

    // The first requested deadline bounds all later requests. Extensions cannot
    // indefinitely postpone a runnable Stage by returning a moving deadline.
    bool ready(Time now, std::optional<Time> requested) {
        if (finished_) return true;
        if (!requested || *requested <= now || limit_.count() == 0) {
            finished_ = true;
            return true;
        }
        if (!deadline_) deadline_ = std::min(*requested, now + limit_);
        if (now >= *deadline_) {
            finished_ = true;
            return true;
        }
        return false;
    }

    bool finished() const noexcept { return finished_; }
    std::optional<Time> deadline() const noexcept { return finished_ ? std::optional<Time>{} : deadline_; }

private:
    std::chrono::milliseconds limit_;
    std::optional<Time> deadline_;
    bool finished_ = false;
};
} // namespace lemo
