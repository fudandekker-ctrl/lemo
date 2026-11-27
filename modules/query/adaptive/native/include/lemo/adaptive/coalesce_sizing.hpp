#pragma once
#include <cstdint>
#include <vector>

namespace lemo {
// Spark ShufflePartitionsUtil's contiguous, size-based read arrangement.
std::vector<uint32_t> coalesce_shuffle_boundaries(const std::vector<uint64_t> &sizes,
    uint64_t target_bytes, uint64_t minimum_bytes);

// Spark parallelism-first sizing, apportioned across independent read groups.
std::vector<uint32_t> coalesce_group_parallelism(const std::vector<uint64_t> &group_bytes, uint32_t parallelism);
std::vector<uint64_t> coalesce_shuffle_targets(const std::vector<uint64_t> &group_bytes,
    uint64_t advisory_bytes, uint64_t minimum_bytes, uint32_t parallelism);

} // namespace lemo
