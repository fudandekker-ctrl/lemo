// Task-local lowering of Spark 4.0.1 ElementAt. No evaluator is stored in its AST.
#pragma once
#include "lemo/catalyst/expressions/element_at.hpp"
#include "lemo/duckdb/semantic.hpp"
namespace lemo {
// input_types is the actual compiler lexical slot layout. It is needed to
// defer right's computation until left is known non-NULL, without reevaluation.
duckdb::unique_ptr<duckdb::Expression> bind_native_element_at(duckdb::Connection &,
    const catalyst::ElementAt &, duckdb::unique_ptr<duckdb::Expression> left,
    duckdb::unique_ptr<duckdb::Expression> right, const std::vector<duckdb::LogicalType> &input_types);
} // namespace lemo
