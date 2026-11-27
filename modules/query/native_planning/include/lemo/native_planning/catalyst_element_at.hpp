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
// Prepared array membership/position. The lexical layout preserves left-to-right
// NULL short-circuit and evaluates each operand once through native invoke.
// Scoped unary transforms evaluate their argument once, then use native vectors.
// Source strict min/max fold retains the first equal value and ignores NULL elements.
duckdb::unique_ptr<duckdb::Expression> bind_native_array_extremum(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> input, bool maximum);
duckdb::unique_ptr<duckdb::Expression> bind_native_reverse(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> input);
duckdb::unique_ptr<duckdb::Expression> bind_native_flatten(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> input);
// Ternary NULL short-circuit is array -> start -> length, then parameter validation.
duckdb::unique_ptr<duckdb::Expression> bind_native_slice(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> array, duckdb::unique_ptr<duckdb::Expression> start,
    duckdb::unique_ptr<duckdb::Expression> length, const std::vector<duckdb::LogicalType> &input_types);
// Count-first ArrayRepeat.eval policy, with the source allocation limit.
duckdb::unique_ptr<duckdb::Expression> bind_native_array_repeat(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> element, duckdb::unique_ptr<duckdb::Expression> count,
    const std::vector<duckdb::LogicalType> &input_types);
// Optional replacement is absent when its native pointer is empty. Source eval
// order is array -> delimiter -> replacement, each with NULL short-circuit.
duckdb::unique_ptr<duckdb::Expression> bind_native_array_join(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> array, duckdb::unique_ptr<duckdb::Expression> delimiter,
    duckdb::unique_ptr<duckdb::Expression> replacement, const std::vector<duckdb::LogicalType> &input_types);
// Source natural stable ordering; the foldable Boolean is evaluated under the array guard.
duckdb::unique_ptr<duckdb::Expression> bind_native_sort_array(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> array, duckdb::unique_ptr<duckdb::Expression> ascending,
    const std::vector<duckdb::LogicalType> &input_types);
duckdb::unique_ptr<duckdb::Expression> bind_native_array_compact(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> array);
// Source ArrayInsert evaluates array -> position -> item; NULL item is retained.
duckdb::unique_ptr<duckdb::Expression> bind_native_array_insert(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> array, duckdb::unique_ptr<duckdb::Expression> position,
    duckdb::unique_ptr<duckdb::Expression> item, bool legacy_negative_index,
    const std::vector<duckdb::LogicalType> &input_types);
enum class NativeArraySetKind { Distinct, Union, Intersect, Except };
// right is absent for Distinct. Binary operands retain left-first NULL short-circuit.
duckdb::unique_ptr<duckdb::Expression> bind_native_array_set(duckdb::Connection &, NativeArraySetKind,
    duckdb::unique_ptr<duckdb::Expression> left, duckdb::unique_ptr<duckdb::Expression> right,
    const std::vector<duckdb::LogicalType> &input_types);
enum class NativeArraySearchKind { Contains, Position, Overlap, Remove };
duckdb::unique_ptr<duckdb::Expression> bind_native_array_search(duckdb::Connection &, NativeArraySearchKind,
    duckdb::unique_ptr<duckdb::Expression> array, duckdb::unique_ptr<duckdb::Expression> value,
    const std::vector<duckdb::LogicalType> &input_types);
}
