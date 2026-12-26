#pragma once

#include "lemo/common/sql_dialect.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/expression.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <string>
#include <optional>

namespace duckdb { class BoundWindowExpression; }

namespace lemo {
void validate_native_value_window_kernel(const duckdb::BoundWindowExpression &, const duckdb::LogicalType &,
    bool ignore_nulls, duckdb::ExpressionType);
void validate_native_lead_lag_window(const duckdb::BoundWindowExpression &);
void validate_native_last_value_window(const duckdb::BoundWindowExpression &);
void validate_native_nth_value_window(const duckdb::BoundWindowExpression &);
// Mirrors native UnpivotResolveTypes: ordered type merge and NormalizeType.
// Incompatible types return no result; engine/configuration failures propagate.
std::optional<duckdb::LogicalType> find_native_unpivot_type(duckdb::Connection &, const std::vector<duckdb::LogicalType> &);
// Fixed native positional set-operation binder type fold. The caller fixes
// Binder.CanContainNulls for its query scope; errors are not "no common type".
duckdb::LogicalType find_native_set_operation_type(duckdb::Connection &, const std::vector<duckdb::LogicalType> &,
    bool can_contain_nulls = false);
// Mirrors Binder's IN/ANY subquery pair merge (TryGetMaxLogicalType).
// This deliberately differs from scalar comparison and positional set binding.
std::optional<duckdb::LogicalType> find_native_subquery_comparison_type(duckdb::Connection &,
    const duckdb::LogicalType &, const duckdb::LogicalType &);
// Engine facts, not lemo implementations of expression semantics. NULL
// proofs remain separate: DuckDB's return type alone does not prove NOT NULL.
struct NativeExpressionProperties {
    duckdb::LogicalType type;
    bool foldable = false;
    bool consistent = false;
    bool volatile_expression = false;
    bool can_throw = true;
};
NativeExpressionProperties native_expression_properties(const duckdb::Expression &);
// Aggregate binding facts, not a distributed-execution capability certificate.
// The generic native Expression methods omit some aggregate-function facts;
// aggregate callbacks therefore remain conservatively throwable.
struct NativeAggregateProperties {
    NativeExpressionProperties expression;
    std::vector<duckdb::LogicalType> argument_types;
    duckdb::FunctionStability stability;
    duckdb::FunctionErrors declared_errors;
    duckdb::AggregateOrderDependent order_dependency;
    duckdb::AggregateDistinctDependent distinct_dependency;
    bool has_combine;
    bool distinct;
    bool has_filter;
    bool has_order_by;
};
NativeAggregateProperties native_aggregate_properties(const duckdb::BoundAggregateExpression &);
// Evaluate a type-driven builtin over a native empty relation. Argument slots
// contain no user data. Requires an exclusively borrowed, idle connection;
// it runs a fixed local native plan, not an entire user query/SQL parser.
duckdb::Value evaluate_native_empty_aggregate(duckdb::Connection &,
    const duckdb::BoundAggregateExpression &, const std::vector<duckdb::LogicalType> &argument_types);


duckdb::unique_ptr<duckdb::Expression> bind_native_scalar(
    duckdb::Connection &, const std::string &schema, const std::string &name,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments, bool is_operator = false);
// Fixed system error kernel, preserving its native volatile/throw properties.
duckdb::unique_ptr<duckdb::Expression> bind_native_error(
    duckdb::Connection &, duckdb::unique_ptr<duckdb::Expression> message);
// Native TRY may repeat a vector expression per row after an execution error.
// Admit the fixed pure-throw error kernel, but still reject other volatile
// work and subqueries, including executable bodies in lambda bind data.
bool native_try_child_is_repeatable(duckdb::Connection &, const duckdb::Expression &);
// Native named-argument binding to catalog struct_pack; duplicate/empty
// logical names use native row/TUPLE with positional Schema attachments.
duckdb::unique_ptr<duckdb::Expression> bind_native_struct(
    duckdb::Connection &, const std::vector<std::string> &names,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> values);
duckdb::unique_ptr<duckdb::Expression> bind_native_cast(
    duckdb::Connection &, duckdb::unique_ptr<duckdb::Expression>,
    const duckdb::LogicalType &target, bool try_cast = false);
duckdb::unique_ptr<duckdb::BoundAggregateExpression> bind_native_aggregate(
    duckdb::Connection &, const std::string &schema, const std::string &name,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments,
    duckdb::unique_ptr<duckdb::Expression> filter = nullptr, bool distinct = false);
duckdb::unique_ptr<duckdb::BoundAggregateExpression> export_native_aggregate_state(
    duckdb::Connection &, duckdb::unique_ptr<duckdb::BoundAggregateExpression>);
// Operands must already have the same native type. The binder validates the
// type and prepares collation before constructing native comparison.
duckdb::unique_ptr<duckdb::Expression> bind_native_comparison(
    duckdb::Connection &, duckdb::unique_ptr<duckdb::Expression> left,
    duckdb::unique_ptr<duckdb::Expression> right, duckdb::ExpressionType operation);
// Inputs have explicit, identical native types. Uses the native IN binder's
// type/cast/collation preparation; an empty list is lowered to native false without constructing an invalid one-child COMPARE_IN.
duckdb::unique_ptr<duckdb::Expression> bind_native_in(
    duckdb::Connection &, duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> children);
// Builds native invoke/lambda/CASE nodes. Collection and ordinal are each
// evaluated once; a NULL collection skips ordinal evaluation. Index conversion
// uses native BIGINT rules, with zero-based nonnegative access.
duckdb::unique_ptr<duckdb::Expression> bind_native_array_item(
    duckdb::Connection &, duckdb::unique_ptr<duckdb::Expression> array,
    duckdb::unique_ptr<duckdb::Expression> ordinal,
    const std::vector<duckdb::LogicalType> &input_types, bool fail_on_error);
// Does the dialect itself require a computed key before native collation?
bool native_dialect_transforms_key(duckdb::ClientContext &, const duckdb::LogicalType &,
    ComparisonKeyUse use);
// Within the caller's binding transaction, apply the effective comparison
// key once. Explicit collation overrides the dialect default. DuckDB
// resolves collation and computes the key separately from the original value.
bool apply_native_comparison_key(duckdb::ClientContext &, duckdb::unique_ptr<duckdb::Expression> &,
    ComparisonKeyUse);
// Can an unprepared input slot be used directly for equality-based routing?
// A negative result requires a materialized comparison key or another plan.
bool native_direct_hash_key(duckdb::Connection &, const duckdb::LogicalType &);
// Prepares native collation and validates each native nested type through
// zero-row sort-key kernel dispatch. No user expression or data is evaluated.
duckdb::unique_ptr<duckdb::Expression> prepare_native_order_key(duckdb::Connection &,duckdb::unique_ptr<duckdb::Expression>);
// Native group binder preparation. If collation transforms the key, a caller
// selecting the original group value must retain it via native first(original),
// as BindSelectNode does; the transformed key is not that selected value.
struct PreparedNativeGroupingKey {
    duckdb::unique_ptr<duckdb::Expression> key;
    bool requires_representative = false;
};
PreparedNativeGroupingKey prepare_native_grouping_key(duckdb::Connection &, duckdb::unique_ptr<duckdb::Expression>);
// Native collation, equality binding and zero-row hash dispatch validate a
// grouping key type without reading or evaluating user data.
bool native_grouping_type_supported(duckdb::Connection &, const duckdb::LogicalType &);
// No planning-time execution of volatile, statement-stable or input-dependent
// expressions. All actual evaluation is performed by DuckDB.
duckdb::Value evaluate_native_constant(duckdb::Connection &, const duckdb::Expression &);
// Caller keeps the binding context stable through compilation, snapshot and
// execution. These facts do not replace complete query environment identity.
int32_t native_expression_dialect(duckdb::Connection &);
// Body slots: [element,captures...] or [native BIGINT index,element,captures...].
// Captures are appended as ordinary native function children, exactly as the
// native ExpressionBinder does; all execution remains inside DuckDB.
duckdb::unique_ptr<duckdb::Expression> bind_native_list_transform(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> argument, duckdb::unique_ptr<duckdb::Expression> body,
    duckdb::idx_t parameter_count, duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> captures = {});
// Stable comparator sort. Native body slots [right element,left element,captures...].
// Preserve LIST/ARRAY representation; reached NULL comparator results always reject.
duckdb::unique_ptr<duckdb::Expression> bind_native_list_sort(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> argument, duckdb::unique_ptr<duckdb::Expression> comparator,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> captures = {});
// Same lexical layout; keep only TRUE predicates and preserve the input LIST's
// element type/order. Fixed ARRAY and implicit non-BOOLEAN predicates reject.
duckdb::unique_ptr<duckdb::Expression> bind_native_list_filter(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> argument, duckdb::unique_ptr<duckdb::Expression> predicate,
    duckdb::idx_t parameter_count, duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> captures = {});
// Predicate slots: [element,reserved BOOLEAN accumulator,captures...]. Native
// reduction preserves EXISTS short circuit and three-valued NULL predicates.
duckdb::unique_ptr<duckdb::Expression> bind_native_list_exists(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> argument, duckdb::unique_ptr<duckdb::Expression> predicate,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> captures = {});
duckdb::unique_ptr<duckdb::Expression> bind_native_list_for_all(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> argument, duckdb::unique_ptr<duckdb::Expression> predicate,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> captures = {});
// Fold slots: [element,accumulator,captures...]. Struct field names may differ
// recursively; native positional casts retain initial's layout without widening.
duckdb::unique_ptr<duckdb::Expression> bind_native_list_fold(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> argument, duckdb::unique_ptr<duckdb::Expression> initial,
    duckdb::unique_ptr<duckdb::Expression> merge,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> captures = {});
// Evaluate argument once, then body with slots [argument,captures...]. A NULL
// argument still invokes the body, which owns the caller's explicit NULL guard.
duckdb::unique_ptr<duckdb::Expression> bind_native_lambda_invoke(duckdb::Connection &,
    duckdb::unique_ptr<duckdb::Expression> argument, duckdb::unique_ptr<duckdb::Expression> body,
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> captures = {});
// The adapter describes the expression built for this connection, never a
// caller-supplied dialect override.
enum class LambdaIndexAdapter { SubtractOne, Direct };
struct NativeLambdaIndex {
    duckdb::unique_ptr<duckdb::Expression> expression;
    LambdaIndexAdapter adapter;
};
NativeLambdaIndex resolve_native_zero_based_lambda_index(duckdb::Connection &, duckdb::idx_t ordinal);
duckdb::unique_ptr<duckdb::Expression> bind_native_zero_based_lambda_index(duckdb::Connection &, duckdb::idx_t ordinal = 0);
} // namespace lemo
