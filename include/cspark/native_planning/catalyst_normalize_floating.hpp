#pragma once
#include "cspark/catalyst/expressions/normalize_nan_and_zero.hpp"
#include "cspark/duckdb/semantic.hpp"
namespace cspark {
execution::PlanningBorrow<const catalyst::NormalizeNaNAndZero> bind_native_normalize_nan_and_zero(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::NormalizeNaNAndZero> &);
// Returns a verified native template with exactly one external child slot.
// Lambda-local slots remain scoped inside the persisted native lambda.
duckdb::unique_ptr<duckdb::Expression> restore_native_normalize_nan_and_zero(
    duckdb::Connection &, const catalyst::NormalizeNaNAndZero &);
} // namespace cspark
