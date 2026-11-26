#pragma once
#include "lemo/common/expression.hpp"
#include <optional>

namespace lemo {
// Inclusive signed-series admission. Zero step leaves the error to execution;
// a strict NULL argument yields an empty domain before checking the step.
std::optional<uint64_t> integer_series_cardinality(const std::vector<Expression> &arguments);
} // namespace lemo
