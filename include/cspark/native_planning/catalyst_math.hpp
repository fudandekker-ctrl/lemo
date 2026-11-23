#pragma once
#include "cspark/catalyst/expressions/math_expressions.hpp"
#include <duckdb/main/connection.hpp>
namespace cspark {
std::shared_ptr<const catalyst::UnaryMathExpression> bind_native_unary_math(
    duckdb::Connection &, const std::shared_ptr<const catalyst::UnaryMathExpression> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_unary_math(duckdb::Connection &, const catalyst::UnaryMathExpression &);
std::shared_ptr<const catalyst::LeafMathExpression> bind_native_leaf_math(
    duckdb::Connection &, const std::shared_ptr<const catalyst::LeafMathExpression> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_leaf_math(duckdb::Connection &, const catalyst::LeafMathExpression &);
std::shared_ptr<const catalyst::BinaryMathExpression> bind_native_binary_math(
    duckdb::Connection &, const std::shared_ptr<const catalyst::BinaryMathExpression> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_binary_math(duckdb::Connection &, const catalyst::BinaryMathExpression &);
std::shared_ptr<const catalyst::Factorial> bind_native_factorial(
    duckdb::Connection &, const std::shared_ptr<const catalyst::Factorial> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_factorial(duckdb::Connection &, const catalyst::Factorial &);
std::shared_ptr<const catalyst::Bin> bind_native_bin(
    duckdb::Connection &, const std::shared_ptr<const catalyst::Bin> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_bin(duckdb::Connection &, const catalyst::Bin &);
std::shared_ptr<const catalyst::Hex> bind_native_hex(
    duckdb::Connection &, const std::shared_ptr<const catalyst::Hex> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_hex(duckdb::Connection &, const catalyst::Hex &);
std::shared_ptr<const catalyst::RoundBase> bind_native_round(
    duckdb::Connection &, const std::shared_ptr<const catalyst::RoundBase> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_round(duckdb::Connection &, const catalyst::RoundBase &);
} // namespace cspark
