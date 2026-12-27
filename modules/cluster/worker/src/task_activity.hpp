#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <thread>

namespace lemo::worker_detail {

// Events are serialized by the observer, including the clock read. Count the
// union, not thread time. A writer only suspends work on its own thread.
class TaskActivity {
public:
    enum class Event { Start, Stop, EnterWriter, LeaveWriter };
    enum class GapEdge { None, Begin, NewLongest };
    struct Summary {
        uint64_t first_ns = 0, last_ns = 0, active_ns = 0, starts = 0;
        uint64_t between_tasks_ns = 0, longest_gap_begin_ns = 0, longest_gap_ns = 0;
    };

    GapEdge observe(std::thread::id thread, Event event, uint64_t now) {
        if (now < previous_ns_) {
            invalid_ = true;
            return GapEdge::None;
        }
        if (running_) summary_.active_ns += now - previous_ns_;
        previous_ns_ = now;

        auto &state = threads_[thread];
        const bool was_running = state.running();
        auto edge = GapEdge::None;
        switch (event) {
        case Event::Start:
            if (!summary_.starts) summary_.first_ns = now;
            else if (!open_tasks_) {
                // A gap is closed only by a new task. Writer callbacks between
                // tasks do not turn this interval into a scheduler wait.
                const auto gap = now - summary_.last_ns;
                summary_.between_tasks_ns += gap;
                if (gap > summary_.longest_gap_ns) {
                    summary_.longest_gap_ns = gap;
                    summary_.longest_gap_begin_ns = summary_.last_ns;
                    edge = GapEdge::NewLongest;
                }
            }
            ++open_tasks_;
            ++summary_.starts;
            ++state.tasks;
            break;
        case Event::Stop:
            if (!state.tasks) invalid_ = true;
            else {
                --state.tasks;
                if (!--open_tasks_) edge = GapEdge::Begin;
            }
            summary_.last_ns = now;
            break;
        case Event::EnterWriter:
            ++state.writers;
            break;
        case Event::LeaveWriter:
            if (!state.writers) invalid_ = true;
            else --state.writers;
            break;
        }
        if (!was_running && state.running()) ++running_;
        if (was_running && !state.running()) --running_;
        if (!state.tasks && !state.writers) threads_.erase(thread);
        return edge;
    }

    std::optional<Summary> summary() const {
        if (invalid_ || !threads_.empty() || !summary_.starts) return {};
        return summary_;
    }

private:
    struct Depth {
        std::size_t tasks = 0, writers = 0;
        bool running() const { return tasks && !writers; }
    };
    std::map<std::thread::id, Depth> threads_;
    std::size_t running_ = 0;
    std::size_t open_tasks_ = 0;
    uint64_t previous_ns_ = 0;
    bool invalid_ = false;
    Summary summary_;
};

} // namespace lemo::worker_detail
