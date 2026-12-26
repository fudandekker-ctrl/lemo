#pragma once

#include "lemo/common/sql_dialect.hpp"
#include <duckdb/common/unique_ptr.hpp>

namespace duckdb {
class Connection;
class Expression;
struct LogicalType;
}

namespace lemo {
struct NativeExpressionSnapshot;

namespace binding_detail {
// Slot zero is the original VARCHAR. A BLOB result prevents a downstream
// binder from applying the default collation to an already prepared key.
duckdb::unique_ptr<duckdb::Expression> binary_key_template(duckdb::Connection &,
    const duckdb::LogicalType &, ComparisonKeyUse);
bool same_snapshot(const NativeExpressionSnapshot &a, const NativeExpressionSnapshot &b);

// String predicates and unary string functions check callbacks and properties.
bool same_string_kernels(const duckdb::Expression &a, const duckdb::Expression &b);
// LIKE and floating-point normalization also check bind data and lambda captures.
bool same_bound_kernels(const duckdb::Expression &a, const duckdb::Expression &b);
} // namespace binding_detail
} // namespace lemo
