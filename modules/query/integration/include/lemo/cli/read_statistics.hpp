#pragma once
#include <cstddef>
#include <functional>
#include <string>
#include <variant>
#include <vector>

namespace lemo {
struct NativeQuery;

// Positions in the single pinned source, in predicate then projection
// order. Keep no expressions, DuckDB handles, file lists or read leases.
struct ProjectionColumns {
    std::string table;
    std::vector<size_t> ordinals;
};
using ReadStatisticsInput = std::variant<std::reference_wrapper<const NativeQuery>, ProjectionColumns>;
} // namespace lemo
