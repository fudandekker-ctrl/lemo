#pragma once
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <ostream>
#include <vector>

namespace cspark {
// Optional owner-thread diagnostics. Epoch plus monotonic offsets permits
// same-host alignment; these intervals never authorize runtime behavior.
class WallIntervals {
public:
    using Clock = std::chrono::steady_clock;
    struct Span { const char *name; uint64_t begin, end; };
    bool enabled() const noexcept { return enabled_; }
    void record(const char *name, Clock::time_point begin) noexcept {
        if (!enabled_) return;
        const auto end = Clock::now();
        try { spans_.push_back({name, stamp(begin), stamp(end)}); } catch (...) { ++dropped_; }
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
    bool enabled_ = std::getenv("CSPARK_QUERY_INTERVAL_TRACE") != nullptr;
    Clock::time_point origin_ = Clock::now();
    uint64_t epoch_ = std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    std::vector<Span> spans_;
    uint64_t dropped_ = 0;
};
}
