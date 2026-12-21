#pragma once
#include "lemo/protocol/execution_capacity.hpp"

namespace lemo {
// The plan header has a tighter bound than a Task or RDD partition domain.
// Zero still requires a separately proven empty Result.
inline constexpr bool fits_plan_partition_limit(uint64_t count) { return count <= 10000; }

inline constexpr uint64_t max_rdd_partition_entries = 4000000;
inline constexpr uint64_t max_validation_task_visits = 4000000;
}
