/*
 * Native runtime-metric primitive adaptation, licensed under Apache License 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
// Native Java primitive contracts used only by the runtime metrics port.
#pragma once
#include <cmath>
#include <cstdint>
namespace cspark::metrics::detail {
inline int64_t signed_long(uint64_t bits) {
    return bits <= uint64_t(INT64_MAX) ? static_cast<int64_t>(bits)
        : -1 - static_cast<int64_t>(UINT64_MAX - bits);
}
inline int64_t subtract(int64_t left, int64_t right) {
    return signed_long(static_cast<uint64_t>(left) - static_cast<uint64_t>(right));
}
inline int compare_double(double left, double right) {
    if (left < right) return -1;
    if (left > right) return 1;
    if (std::isnan(left)) return std::isnan(right) ? 0 : 1;
    if (std::isnan(right)) return -1;
    if (left == 0 && std::signbit(left) != std::signbit(right)) return std::signbit(left) ? -1 : 1;
    return 0;
}
}
