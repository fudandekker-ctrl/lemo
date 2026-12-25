#pragma once

#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/scalar_selection.hpp"
#include <stdexcept>

namespace lemo::binding_detail {
// Only the local binder owns the expression. Plans keep its native snapshot
// and the selected kernel, never a catalog entry or callback address.
struct ResolvedScalar {
    duckdb::unique_ptr<duckdb::Expression> expression;
    NativeScalarKernel kernel;
};
ResolvedScalar resolve_numeric_udf(duckdb::Connection &, catalyst::BinaryArithmeticKind,
    const std::string &name, duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>);
std::optional<NativeScalarSelection> round_selection(const catalyst::NativeScalarFunction &);
std::optional<NativeScalarSelection> binary_selection(const catalyst::NativeScalarFunction &);
void check_numeric_kernel(const duckdb::Expression &, const duckdb::Expression &, NativeScalarKernel);
constexpr const char *numeric_logical_name(catalyst::BinaryArithmeticKind kind) {
    switch (kind) {
    case catalyst::BinaryArithmeticKind::Remainder: return "REMAINDER";
    case catalyst::BinaryArithmeticKind::Divide: return "DIVIDE";
    case catalyst::BinaryArithmeticKind::IntegralDivide: return "INTEGRAL_DIVIDE";
    default: throw std::invalid_argument("unqualified numeric scalar operation");
    }
}
} // namespace lemo::binding_detail
