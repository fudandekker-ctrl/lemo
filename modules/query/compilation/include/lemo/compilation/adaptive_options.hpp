#pragma once
#include <stdexcept>
#include <cstdint>
#include <string>

namespace lemo {
// Submission policy only. Live candidate and selected-output validation remain
// mandatory regardless of which optional optimization rules are enabled.
struct AdaptiveOptimizationOptions {
    bool coalesce = true;
    bool broadcast = true;
    bool skew = true;
    // Internal physical candidates only. Production read plans carry a
    // Shuffle read policy and cannot install Cartesian region revisions.
    bool non_equi_split = true;
    uint64_t non_equi_target_pairs = 100000000;
    uint64_t target_bytes = 64ULL * 1024 * 1024;
    // Planning capacity, supplied from the scheduler's live eligible registrations.
    // Busy slots still count; this is not a resource reservation or free-slot count.
    uint32_t coalesce_parallelism = 1;
    uint64_t coalesce_min_bytes = 1024 * 1024;
    uint64_t broadcast_bytes = 1024 * 1024;
    uint64_t replication_bytes = 256ULL * 1024 * 1024;
    uint32_t skew_factor = 5;
};
inline void set_adaptive_rule(AdaptiveOptimizationOptions &options, const std::string &name, bool enabled) {
    if (name == "coalesce") options.coalesce = enabled;
    else if (name == "broadcast") options.broadcast = enabled;
    else if (name == "skew") options.skew = enabled;
    else throw std::invalid_argument("unknown AQE rule: " + name);
}
} // namespace lemo
