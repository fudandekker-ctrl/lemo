#include "lemo/adaptive/coalesce_sizing.hpp"
#include <algorithm>
#include <stdexcept>
#include <string>

namespace lemo {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("dataset graph: ") + message);
}
}
// Spark 4.0.1 CoalesceShufflePartitions + ShufflePartitionsUtil: divide the
// parallelism budget by independent-group size, then bound each target by the
// advisory and minimum sizes. Integer arithmetic also handles uint64 limits.
std::vector<uint32_t> coalesce_group_parallelism(const std::vector<uint64_t> &group_bytes, uint32_t parallelism) {
    require(parallelism > 0, "zero coalesce parallelism");
    unsigned __int128 total = 0;
    for (auto size : group_bytes) total += size;
    std::vector<uint32_t> budgets;
    for (auto size : group_bytes) {
        const auto share = total ? (static_cast<unsigned __int128>(size) * parallelism + total / 2) / total : parallelism;
        budgets.push_back(static_cast<uint32_t>(std::max<uint64_t>(1, static_cast<uint64_t>(share))));
    }
    return budgets;
}

std::vector<uint64_t> coalesce_shuffle_targets(const std::vector<uint64_t> &group_bytes,
    uint64_t advisory_bytes, uint64_t minimum_bytes, uint32_t parallelism) {
    require(advisory_bytes > 0 && minimum_bytes > 0 && parallelism > 0,
        "invalid parallelism-first coalesce policy");
    const auto budgets = coalesce_group_parallelism(group_bytes,parallelism);
    std::vector<uint64_t> targets;
    for (size_t index = 0; index < group_bytes.size(); ++index) {
        const auto size = group_bytes[index];
        const auto partitions = budgets[index];
        const auto per_task = size / partitions + (size % partitions != 0);
        targets.push_back(std::max(minimum_bytes, std::min(advisory_bytes, per_task)));
    }
    return targets;
}

// Spark 4.0.1 ShufflePartitionsUtil.coalescePartitions (without skew).
// Keep empty physical Parquet blocks in the adjacent interval: their headers
// and complete selected-output coverage are part of lemo's read contract.
std::vector<uint32_t> coalesce_shuffle_boundaries(const std::vector<uint64_t> &sizes,
    uint64_t target_bytes, uint64_t minimum_bytes) {
    require(target_bytes > 0 && minimum_bytes <= target_bytes, "invalid coalesce size policy");
    if (sizes.empty()) return {};
    std::vector<uint32_t> boundaries{0};
    uint64_t current = 0, previous = 0;
    const auto add = [](uint64_t a, uint64_t b) {
        require(b <= UINT64_MAX - a, "coalesce statistics overflow"); return a + b;
    };
    for (uint32_t i = 0; i < sizes.size(); ++i) {
        const auto next = sizes[i];
        if (i > boundaries.back() && (next > target_bytes || current > target_bytes - next)) {
            if (current < minimum_bytes) {
                if (previous > 0 && previous < next) {
                    boundaries.back() = i; previous = add(previous, current); current = next;
                } else current = add(current, next);
            } else {
                boundaries.push_back(i); previous = current; current = next;
            }
        } else current = add(current, next);
    }
    if (boundaries.size() > 1 && current < minimum_bytes) boundaries.pop_back();
    boundaries.push_back(static_cast<uint32_t>(sizes.size()));
    return boundaries;
}

} // namespace lemo
