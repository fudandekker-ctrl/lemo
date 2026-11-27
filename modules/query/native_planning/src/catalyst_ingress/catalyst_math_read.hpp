#pragma once
#include "lemo/native_planning/catalyst_math.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include <typeinfo>

namespace lemo::native_read_detail {
// Authenticate the prepared provider even when relational or lexical lowering
// defers compilation. Only concrete source nodes enter these native families.
inline bool validate_native_read_math(const catalyst::Expression::Ptr &expression,
        duckdb::Connection &connection) {
    namespace c = catalyst;
    auto access = c::CurrentAccess::get();
    const auto &kind = typeid(*expression);
    if(kind == typeid(c::ApplyFunctionExpression)) {
        const auto function=access.cast<const c::ApplyFunctionExpression>(expression)->function();
        if(!function || !is_native_round_function(*function))return false;
        (void)restore_native_scalar_function(connection,*function);
    } else if (kind == typeid(c::EulerNumber) || kind == typeid(c::Pi)) {
        (void)restore_native_leaf_math(connection, *access.cast<const c::LeafMathExpression>(expression));
    } else if (kind == typeid(c::Atan2) || kind == typeid(c::Pow) ||
            kind == typeid(c::Hypot) || kind == typeid(c::Logarithm)) {
        (void)restore_native_binary_math(connection, *access.cast<const c::BinaryMathExpression>(expression));
    } else if (kind == typeid(c::Acos) || kind == typeid(c::Asin) || kind == typeid(c::Atan) ||
            kind == typeid(c::Cbrt) || kind == typeid(c::Ceil) || kind == typeid(c::Cos) ||
            kind == typeid(c::Sec) || kind == typeid(c::Cosh) || kind == typeid(c::Acosh) ||
            kind == typeid(c::Exp) || kind == typeid(c::Expm1) || kind == typeid(c::Floor) ||
            kind == typeid(c::Log) || kind == typeid(c::Log2) || kind == typeid(c::Log10) ||
            kind == typeid(c::Log1p) || kind == typeid(c::Rint) || kind == typeid(c::Signum) ||
            kind == typeid(c::Sin) || kind == typeid(c::Csc) || kind == typeid(c::Sinh) ||
            kind == typeid(c::Asinh) || kind == typeid(c::Sqrt) || kind == typeid(c::Tan) ||
            kind == typeid(c::Cot) || kind == typeid(c::Tanh) || kind == typeid(c::Atanh) ||
            kind == typeid(c::ToDegrees) || kind == typeid(c::ToRadians)) {
        (void)restore_native_unary_math(connection, *access.cast<const c::UnaryMathExpression>(expression));
    } else if (kind == typeid(c::Factorial)) {
        (void)restore_native_factorial(connection, *access.cast<const c::Factorial>(expression));
    } else if (kind == typeid(c::Bin)) {
        (void)restore_native_bin(connection, *access.cast<const c::Bin>(expression));
    } else if (kind == typeid(c::Hex)) {
        (void)restore_native_hex(connection, *access.cast<const c::Hex>(expression));
    } else if (kind == typeid(c::Round) || kind == typeid(c::BRound)) {
        (void)restore_native_round(connection, *access.cast<const c::RoundBase>(expression));
    } else if (kind == typeid(c::Least)) {
        (void)restore_native_least(connection, *access.cast<const c::Least>(expression));
    } else if (kind == typeid(c::Greatest)) {
        (void)restore_native_greatest(connection, *access.cast<const c::Greatest>(expression));
    } else if (kind != typeid(c::UnaryPositive)) {
        return false;
    }
    // UnaryPositive's prepared numeric/interval child is its replacement;
    // it needs no extra native kernel or independent binding descriptor.
    if (!expression->resolved() || expression->check_input_data_types().is_failure())
        throw std::invalid_argument("native read math expression requires its resolved bound input types");
    return true;
}
} // namespace lemo::native_read_detail
