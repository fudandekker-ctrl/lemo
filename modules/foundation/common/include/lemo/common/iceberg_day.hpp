#pragma once

#include <cstdint>

namespace lemo {
// Iceberg day uses floor division of timestamp microseconds by a UTC day.
constexpr int32_t iceberg_day(int64_t micros) {
    constexpr int64_t micros_per_day = 86400000000LL;
    return static_cast<int32_t>(micros / micros_per_day - (micros % micros_per_day < 0));
}
} // namespace lemo
