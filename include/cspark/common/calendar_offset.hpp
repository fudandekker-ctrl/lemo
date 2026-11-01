#pragma once
#include "cspark/common/expression.hpp"
#include <optional>

namespace cspark {
struct CalendarOffset {
    int32_t months = 0, days = 0;
    int64_t micros = 0;
    int32_t infinity = 0; // -1, 0, +1; finite components are zero for infinities.
    // 0 literal, 1 NULL, 2 add, 3 subtract, 4 negate, 5 scale, 6 divide.
    uint32_t operation = 0;
    std::vector<CalendarOffset> arguments = {};
    std::optional<Expression> factor = {};
};
} // namespace cspark
