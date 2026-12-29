#pragma once
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/common/sql_dialect.hpp"
#include <duckdb/main/connection.hpp>
namespace lemo {
// Fixed intrinsic overload selection for native expression templates. This
// bypasses user catalog overloads while retaining DuckDB casts and bind data.
duckdb::unique_ptr<duckdb::Expression> bind_native_binary_intrinsic(duckdb::Connection &,
    catalyst::BinaryArithmeticKind, duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>);
execution::PlanningBorrow<const catalyst::UnaryArithmeticExpression> bind_native_unary_arithmetic(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::UnaryArithmeticExpression> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_unary_arithmetic(
    duckdb::Connection &, const catalyst::UnaryArithmeticExpression &);
// Type-only intrinsic overload preparation; never evaluates the supplied probes
// or publishes an executable definition. Execution/restore policies still apply.
std::optional<std::vector<catalyst::AnnotatedType>> native_binary_arithmetic_input_types(
    duckdb::Connection &, catalyst::BinaryArithmeticKind,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> probes);
execution::PlanningBorrow<const catalyst::BinaryArithmetic> bind_native_binary_arithmetic(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::BinaryArithmetic> &);
// Bind query arithmetic from the original operands, retaining the PG
// declaration of typed literals. The prepared Catalyst entry above retains
// explicit Cast nodes and equal-width division.
execution::PlanningBorrow<const catalyst::BinaryArithmetic> bind_native_sql_arithmetic(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::BinaryArithmetic> &);
// Restores the operation over value slots [left,right], including its TRY
// boundary when selected. Compile actual operands outside that boundary.
duckdb::unique_ptr<duckdb::Expression> restore_native_binary_arithmetic(
    duckdb::Connection &, const catalyst::BinaryArithmetic &);
catalyst::EvalMode native_division_mode(duckdb::Connection &);
// A guarded SQL operator keeps the IEEE callback for nonzero inputs.
DivisionPolicy native_division_guard(const catalyst::BinaryArithmetic &);
// Preserve native constant-NULL pruning while executing the frozen modulo kernel.
duckdb::unique_ptr<duckdb::Expression> compile_native_remainder(duckdb::Connection &,
    const catalyst::Remainder &, duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>);
duckdb::unique_ptr<duckdb::Expression> bind_native_date_days(
    duckdb::Connection &, bool subtract, duckdb::unique_ptr<duckdb::Expression> start_date,
    duckdb::unique_ptr<duckdb::Expression> days);
} // namespace lemo
