#pragma once
#include <cstdint>
#include <optional>

namespace lemo::adaptive_detail {
// Missing bytes means the estimate exceeds even UINT64_MAX. Keep representable
// over-budget estimates for diagnostics without committing a partial charge.
struct ReplicationCost {
    std::optional<uint64_t> bytes;

    bool fits(uint64_t budget) const { return bytes && *bytes <= budget; }
};

inline ReplicationCost replication_cost(uint64_t used, uint64_t bytes, uint64_t copies) {
    if (copies && bytes > (UINT64_MAX - used) / copies) return {};
    return {used + bytes * copies};
}

// All left/right groups are paired. Each side was already read once.
inline ReplicationCost split_replication_cost(uint64_t used, uint64_t left_bytes, uint64_t right_bytes,
                                              uint64_t left_groups, uint64_t right_groups) {
    if (!left_groups || !right_groups) return {};
    const auto left = replication_cost(used, left_bytes, right_groups - 1);
    if (!left.bytes) return {};
    return replication_cost(*left.bytes, right_bytes, left_groups - 1);
}
} // namespace lemo::adaptive_detail
