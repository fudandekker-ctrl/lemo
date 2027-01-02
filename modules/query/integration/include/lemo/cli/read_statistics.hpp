#pragma once
#include <cstddef>
#include <functional>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace lemo {
struct NativeQuery;

// Positions relative to each pinned schema before DuckDB optimization.
// Only a direct, unfiltered GROUP BY may request whole-input group samples.
struct ProjectionColumns {
    std::string table;
    std::vector<size_t> ordinals;
    std::optional<size_t> group_ordinal = {};
    struct Join {
        std::string table;
        size_t left_key, right_key;
        std::vector<size_t> ordinals;
        std::optional<size_t> right_group_ordinal = {};
    };
    std::optional<Join> join = {};
    // Whole-file samples cannot represent the population after WHERE.
    bool filtered = false;
};
using ReadStatisticsInput = std::variant<std::reference_wrapper<const NativeQuery>, ProjectionColumns>;
} // namespace lemo
