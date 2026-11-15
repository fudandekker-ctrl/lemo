#pragma once
#include <cstdint>

namespace cspark {
// Execution partition counts also bound shared Shuffle map ranges.
inline constexpr uint64_t max_execution_partitions = 131072;
}
