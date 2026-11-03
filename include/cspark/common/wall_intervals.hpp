#pragma once
#include "cspark/common/query_trace.h"
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ostream>
#include <vector>
#include <utility>

namespace cspark {
template<class F> class TraceFinally {
public:
    explicit TraceFinally(F fn) : fn_(std::move(fn)) {}
    TraceFinally(const TraceFinally &)=delete;
    ~TraceFinally() noexcept { fn_(); }
private:
    F fn_;
};
template<class F> auto trace_finally(F fn) { return TraceFinally<F>(std::move(fn)); }

// Optional owner-thread diagnostics. Epoch plus monotonic offsets permits
// same-host alignment; these intervals never authorize runtime behavior.
class WallIntervals {
public:
    using Clock = std::chrono::steady_clock;
    class Scope {
    public:
        Scope(WallIntervals &owner, const char *name) : owner_(&owner), name_(name),
            begin_(owner.enabled() ? Clock::now() : Clock::time_point{}) {}
        Scope(const Scope &) = delete;
        ~Scope() { stop(); }
        void stop() noexcept { if(owner_) { owner_->record(name_,begin_); owner_=nullptr; } }
    private:
        WallIntervals *owner_; const char *name_; Clock::time_point begin_;
    };
    Scope scope(const char *name) { return Scope(*this,name); }
    struct Span { const char *name; uint64_t begin, end; };
    bool enabled() const noexcept { return enabled_; }
    void record(const char *name, Clock::time_point begin) noexcept {
        if (!enabled_) return;
        const auto end = Clock::now();
        try { if (spans_.size() < 100000) spans_.push_back({name, stamp(begin), stamp(end)}); else ++dropped_; } catch (...) { ++dropped_; }
    }
    uint64_t duration_ns(const char *name) const noexcept {
        uint64_t result=0;
        for(const auto &span:spans_)if(std::strcmp(span.name,name)==0)result+=span.end-span.begin;
        return result;
    }
    void write_json(std::ostream &out) const {
        out << "{\"version\":1,\"dropped_spans\":" << dropped_ << ",\"spans\":[";
        bool first = true;
        for (const auto &span : spans_) {
            if (!first) out << ',';
            first = false;
            out << "[\"" << span.name << "\"," << span.begin << ',' << span.end << ']';
        }
        out << "]}";
    }
private:
    uint64_t stamp(Clock::time_point point) const noexcept {
        return epoch_ + std::chrono::duration_cast<std::chrono::nanoseconds>(point-origin_).count();
    }
    bool enabled_ = cspark_query_trace_enabled();
    Clock::time_point origin_ = enabled_ ? Clock::now() : Clock::time_point{};
    uint64_t epoch_ = !enabled_ ? 0 : std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    std::vector<Span> spans_;
    uint64_t dropped_ = 0;
};
}
