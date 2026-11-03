#pragma once
#include "cspark/common/query_trace.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <ostream>
#include <vector>

namespace cspark {
// Advisory, query-local wall intervals. Neither records nor timing failures
// authorize execution, selection, recovery or a change in scheduling order.
class ControlTimings {
public:
    enum Phase { AqeDecision, AqeRecord, AqeActivate, TaskBuild, TaskAdmission,
        TaskPrepare, TaskReserve, TaskWorkerCheck, TaskPrepareCallback, TaskRequestSave, TaskSubmit,
        ResultStatus, ResultValidate, ResultSelect, ResultCheckpoint, ResultPublish,
        ResultApply, ResultCollect, ResultCommit, ResultLifecycle, SchedulerTurn, SchedulerRefresh, SchedulerReady, DagPoll, PhaseCount };
    struct Span { Phase phase; uint64_t begin, end; };
    struct Summary {
        std::array<uint64_t, PhaseCount> calls{}, elapsed_ns{};
        // Bit 0 AQE, bit 1 preparation/dispatch, bit 2 completion. Mask zero
        // is uninstrumented time; concurrent groups retain their own masks.
        std::array<uint64_t, 8> coverage_ns{};
    };
    class Scope {
    public:
        Scope(ControlTimings &owner, Phase phase) : owner_(owner.enabled_ ? &owner : nullptr), phase_(phase), begin_(owner_ ? owner.now() : 0) {}
        Scope(const Scope &) = delete;
        Scope &operator=(const Scope &) = delete;
        ~Scope() { stop(); }
        void stop() noexcept {
            if (!owner_) return;
            owner_->record(phase_, begin_, owner_->now()); owner_ = nullptr;
        }
    private:
        ControlTimings *owner_;
        Phase phase_;
        uint64_t begin_;
    };
    bool enabled() const noexcept { return enabled_; }
    uint64_t now() const noexcept {
        if (!enabled_) return 0;
        return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now()-origin_).count());
    }
    void observe(Phase phase, uint64_t elapsed) noexcept { if (!enabled_) return; const auto end = now(); record(phase, end >= elapsed ? end-elapsed : 0, end); }
    Scope measure(Phase phase) { return Scope(*this, phase); }
    static Summary summarize(const std::vector<Span> &spans, uint64_t begin, uint64_t end) {
        Summary result;
        if (end <= begin) return result;
        struct Event { uint64_t at; unsigned group; int change; };
        std::vector<Event> events;
        for (const auto &span : spans) {
            const auto lo = std::max(begin, span.begin), hi = std::min(end, span.end);
            if (hi <= lo) continue;
            ++result.calls[span.phase]; result.elapsed_ns[span.phase] += hi-lo;
            if (span.phase >= SchedulerTurn) continue; // Nested diagnostic detail does not change coverage.
            const unsigned group = span.phase <= AqeActivate ? 0 : span.phase <= TaskSubmit ? 1 : 2;
            events.push_back({lo, group, 1}); events.push_back({hi, group, -1});
        }
        std::sort(events.begin(), events.end(), [](const auto &a, const auto &b) { return a.at < b.at; });
        std::array<int, 3> active{};
        uint64_t previous = begin;
        for (const auto &event : events) {
            unsigned mask = 0;
            for (unsigned i = 0; i < 3; ++i) if (active[i]) mask |= 1U << i;
            result.coverage_ns[mask] += event.at-previous;
            active[event.group] += event.change; previous = event.at;
        }
        result.coverage_ns[0] += end-previous;
        return result;
    }
    void write_json(std::ostream &out, uint64_t begin, uint64_t end) const {
        std::vector<Span> spans;
        { std::lock_guard<std::mutex> guard(mutex_); spans = spans_; }
        const auto summary = summarize(spans, begin, end);
        static constexpr const char *names[] = {"aqe_decision", "aqe_record", "aqe_activate",
            "task_build", "task_admission", "task_prepare", "task_reserve", "task_worker_check",
            "task_prepare_callback", "task_request_save", "task_submit", "result_status",
            "result_validate", "result_select", "result_checkpoint", "result_publish", "result_apply", "result_collect", "result_commit", "result_lifecycle", "scheduler_turn", "scheduler_refresh", "scheduler_ready", "dag_poll"};
        out << "{\"version\":1,\"window_ns\":" << (end > begin ? end-begin : 0)
            << ",\"dropped_spans\":" << dropped_.load() << ",\"phases\":{";
        for (unsigned i = 0; i < PhaseCount; ++i) {
            if (i) out << ',';
            out << '"' << names[i] << "\":{\"calls\":" << summary.calls[i]
                << ",\"cumulative_ns\":" << summary.elapsed_ns[i] << '}';
        }
        out << "},\"coverage_ns\":[";
        for (unsigned i = 0; i < 8; ++i) { if (i) out << ','; out << summary.coverage_ns[i]; }
        out << "]}";
    }
    // Raw intervals are a separate optional diagnostic; ordinary coverage is unchanged.
    void write_intervals(std::ostream &out, uint64_t begin, uint64_t end) const {
        std::vector<Span> spans;
        { std::lock_guard<std::mutex> guard(mutex_); spans = spans_; }
        out << "{\"version\":1,\"epoch_ns\":" << epoch_ns_ << ",\"begin_ns\":" << begin
            << ",\"end_ns\":" << end << ",\"dropped_spans\":" << dropped_.load() << ",\"spans\":[";
        bool first=true;
        for (const auto &span : spans) {
            if (!first) out << ',';
            first=false;out << '[' << unsigned(span.phase) << ',' << span.begin << ',' << span.end << ']';
        }
        out << "]}";
    }
private:
    bool enabled_ = cspark_query_trace_enabled();
    void record(Phase phase, uint64_t begin, uint64_t end) noexcept {
        try {
            std::lock_guard<std::mutex> guard(mutex_);
            if (spans_.size() < 100000) spans_.push_back({phase, begin, end});
            else ++dropped_;
        } catch (...) { ++dropped_; }
    }
    std::chrono::steady_clock::time_point origin_ = enabled_ ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point{};
    uint64_t epoch_ns_ = !enabled_ ? 0 : std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    mutable std::mutex mutex_;
    std::vector<Span> spans_;
    std::atomic<uint64_t> dropped_{0};
};
} // namespace cspark
