#pragma once
#include "cspark/plan/plan.hpp"
#include <optional>
#include <string>
#include <vector>

namespace cspark {
// Compile-time values only; scan policy remains owned by master planning.
struct NativeScanPartitionPlan {
    std::vector<std::vector<PlanInput>> groups;
    std::optional<uint64_t> target_bytes;
    std::string reason;
};
} // namespace cspark
