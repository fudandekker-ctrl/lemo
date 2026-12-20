#pragma once

namespace duckdb {
class Expression;
}

namespace lemo {
struct NativeExpressionSnapshot;

namespace binding_detail {
bool same_snapshot(const NativeExpressionSnapshot &a, const NativeExpressionSnapshot &b);

// String predicates and unary string functions check callbacks and properties.
bool same_string_kernels(const duckdb::Expression &a, const duckdb::Expression &b);
// LIKE and floating-point normalization also check bind data and lambda captures.
bool same_bound_kernels(const duckdb::Expression &a, const duckdb::Expression &b);
} // namespace binding_detail
} // namespace lemo
