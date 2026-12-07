#pragma once
#include <atomic>
#include <cstdint>
#include <limits>
#include <stdexcept>
namespace lemo::native_physical {
// One existing process-local compilation identity allocator, shared by both
// entry paths. This is neither an RDD/ExprId conversion nor a Stage/Task ID.
// Zero is never issued; exhaustion rejects without wrapping or reusing IDs.
inline uint64_t compilation_identity() {
    static std::atomic<uint64_t> next{1};
    auto value = next.load();
    for (;;) {
        if (value == std::numeric_limits<uint64_t>::max())
            throw std::overflow_error("physical compilation identity exhausted");
        if (next.compare_exchange_weak(value, value + 1)) return value;
    }
}
} // namespace lemo::native_physical
