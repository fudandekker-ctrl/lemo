#pragma once
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include <duckdb/main/connection.hpp>
namespace lemo {
execution::PlanningBorrow<const catalyst::UnaryMathExpression> bind_native_unary_math(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::UnaryMathExpression> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_unary_math(duckdb::Connection &, const catalyst::UnaryMathExpression &);
execution::PlanningBorrow<const catalyst::LeafMathExpression> bind_native_leaf_math(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::LeafMathExpression> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_leaf_math(duckdb::Connection &, const catalyst::LeafMathExpression &);
execution::PlanningBorrow<const catalyst::BinaryMathExpression> bind_native_binary_math(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::BinaryMathExpression> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_binary_math(duckdb::Connection &, const catalyst::BinaryMathExpression &);
// Explicit binary POW/LOG rebind actual arguments to retain native NULL pruning.
duckdb::unique_ptr<duckdb::Expression> compile_native_binary_math(duckdb::Connection &,
    const catalyst::BinaryMathExpression &, std::vector<duckdb::unique_ptr<duckdb::Expression>>);
execution::PlanningBorrow<const catalyst::Factorial> bind_native_factorial(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Factorial> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_factorial(duckdb::Connection &, const catalyst::Factorial &);
execution::PlanningBorrow<const catalyst::Bin> bind_native_bin(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Bin> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_bin(duckdb::Connection &, const catalyst::Bin &);
execution::PlanningBorrow<const catalyst::Hex> bind_native_hex(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::Hex> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_hex(duckdb::Connection &, const catalyst::Hex &);
execution::PlanningBorrow<const catalyst::RoundBase> bind_native_round(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::RoundBase> &);
duckdb::unique_ptr<duckdb::Expression> restore_native_round(duckdb::Connection &, const catalyst::RoundBase &);
// LP preparation consumes the already-evaluated scale; never execute its
// original foldable expression again while normalizing the read plan.
execution::PlanningBorrow<const catalyst::RoundBase> freeze_native_round_scale(
    duckdb::Connection &, const execution::PlanningBorrow<const catalyst::RoundBase> &);
} // namespace lemo
