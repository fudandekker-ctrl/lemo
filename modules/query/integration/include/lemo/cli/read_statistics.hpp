#pragma once
#include <cstddef>
#include <functional>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace lemo {
struct NativeQuery;

// Positions in the single pinned source, in expression visitation order.
// Only a direct, unfiltered GROUP BY may request whole-input group samples.
struct ProjectionColumns {
    std::string table;
    std::vector<size_t> ordinals;
    std::optional<size_t> group_ordinal = {};
};
using ReadStatisticsInput = std::variant<std::reference_wrapper<const NativeQuery>, ProjectionColumns>;
} // namespace lemo
