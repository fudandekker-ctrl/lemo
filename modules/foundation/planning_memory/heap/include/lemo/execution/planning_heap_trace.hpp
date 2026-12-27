#pragma once

#include <cstdint>
#include <string>

namespace lemo::execution::heap_detail {
// One observation per private heap, after the collector has been destroyed.
// Only a native label crosses the owner boundary, never a planning lease.
struct ShutdownTiming {
    uint64_t begin_steady_ns;
    uint64_t collect_begin_steady_ns;
    uint64_t collect_end_steady_ns;
    uint64_t end_steady_ns;
    uint64_t objects_before_collection;
};
using ShutdownObserver = void (*)(const std::string &, const ShutdownTiming &) noexcept;
void observe_current_heap_shutdown(std::string label, ShutdownObserver observer);
} // namespace lemo::execution::heap_detail
