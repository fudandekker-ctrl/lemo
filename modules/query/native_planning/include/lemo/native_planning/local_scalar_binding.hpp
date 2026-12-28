#pragma once

#include "lemo/common/expression.hpp"
#include <duckdb/planner/expression.hpp>

namespace duckdb { class Connection; }

namespace lemo {
// Bind a batch of scalar roots in one already resolved NativeQuery scope.
// Inputs are in relation-id order (one-based). Output references address the
// concatenated fields by zero-based position. No output declaration is used
// to constrain computed expressions. Literal types and CAST targets are real.
// Accepts columns, typed literals, NULL, CAST, binary +, -, *, comparisons,
// CASE, COALESCE and ABS. Does not resolve private query block markers.
// The caller exclusively borrows a configured planning connection. Reuse
// of immutable roots ends with this call. Each returned tree is independent.
duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> bind_local_scalar_batch(
    duckdb::Connection &connection, const std::vector<LogicalSchema> &inputs,
    const std::vector<Expression> &roots);
} // namespace lemo
