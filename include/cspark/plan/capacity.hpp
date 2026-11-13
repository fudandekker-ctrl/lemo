#pragma once
#include <cstdint>

namespace cspark {
// Cartesian domains are actual task counts, separate from exchange bucket counts.
inline constexpr uint64_t max_execution_partitions = 65536;
inline constexpr uint64_t max_rdd_partition_entries = 1000000;
}
