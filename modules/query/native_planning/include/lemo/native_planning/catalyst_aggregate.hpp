#pragma once
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::catalyst { class UnscaledValue; }
namespace lemo {
// Exact definition identity is issued only by the actual private native owner.
// Restores function and exported state in this environment; no IO codec role.
std::string native_aggregate_definition_identity(
    duckdb::Connection &, const catalyst::NativeAggregateFunction &);
// These builtins are type-driven. This is not a generic constant-dependent
// UDAF binder. DuckDB retains all binding casts, derived keys and bind data.
// Count, collection and generic aggregate default-result bindings evaluate a native empty-input
// plan: borrow an exclusive idle connection, outside an active query or
// ClientContext transaction callback.
// Native MinBy preserves NULL value arguments while ignoring NULL ordering.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_min_by(duckdb::Connection &, catalyst::Expression::Ptr value, catalyst::Expression::Ptr ordering);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_max_by(duckdb::Connection &, catalyst::Expression::Ptr value, catalyst::Expression::Ptr ordering);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_max(duckdb::Connection &, catalyst::Expression::Ptr);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_first(duckdb::Connection &, catalyst::Expression::Ptr, bool ignore_nulls);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_count(duckdb::Connection &, catalyst::Expression::Ptr);
// Source CollectList: non-NULL elements and a non-NULL empty-list default.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_collect_list(duckdb::Connection &, catalyst::Expression::Ptr);
// Source CollectSet: unique non-NULL elements, including across state merges.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_collect_set(duckdb::Connection &, catalyst::Expression::Ptr);
// CountIf lowers to the existing nullable-input Count, retaining its zero default.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_count_if(duckdb::Connection &, catalyst::Expression::Ptr);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_count_star(duckdb::Connection &);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_sum(duckdb::Connection &, catalyst::Expression::Ptr);
// Source Product; native Double multiplication, nullable state and merge semantics.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_product(duckdb::Connection &, catalyst::Expression::Ptr);
// Source paired statistics; policy applies after pairwise NULL skipping and merge.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_covar_samp(duckdb::Connection &, catalyst::Expression::Ptr, catalyst::Expression::Ptr, bool null_on_divide_by_zero = true);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_corr(duckdb::Connection &, catalyst::Expression::Ptr, catalyst::Expression::Ptr, bool null_on_divide_by_zero = true);
// Source sample statistics; the bound singleton policy is part of native identity.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_var_samp(duckdb::Connection &, catalyst::Expression::Ptr, bool null_on_divide_by_zero = true);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_stddev_samp(duckdb::Connection &, catalyst::Expression::Ptr, bool null_on_divide_by_zero = true);
// Source population moments; bound zero-variance policy, native error/rounding semantics.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_skewness(duckdb::Connection &, catalyst::Expression::Ptr, bool null_on_divide_by_zero = true);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_kurtosis(duckdb::Connection &, catalyst::Expression::Ptr, bool null_on_divide_by_zero = true);
// Bind an already admitted aggregate instruction through the native semantic
// owner. Multi-argument COUNT retains its argument tuple and uses a native NULL
// FILTER mask; this is not permission to accept arbitrary frontend function names.
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_catalyst_aggregate(
    duckdb::Connection &, const std::string &, catalyst::Expression::Children);
// Exact intrinsic identity plus Decimal(38, scale) result and original input domain.
bool native_decimal_sum_qualified(duckdb::Connection &, const catalyst::AggregateFunction &);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_unscaled_decimal_sum(
    duckdb::Connection &, const catalyst::PlanningBorrow<const catalyst::UnscaledValue> &, const catalyst::AggregateFunction &);
// A backend-owned identity, not a match on a display name or child count.
// Arguments is the unary builtin Count; Star is never Spark legacy Count(empty).
enum class NativeCountRole { None, Arguments, Star };
NativeCountRole native_count_role(const catalyst::AggregateFunction &);
// Exact multi-DISTINCT plus ordinary COUNTs rewrite with integer grouping keys, including gid=0.
bool native_mixed_multi_count_distinct_input(const catalyst::Aggregate &);
std::optional<size_t> native_mixed_multi_count_distinct_keys(const catalyst::Expand::Projections &,
    const catalyst::LogicalPlan::Attributes &, const catalyst::LogicalPlan::Attributes &);
bool native_mixed_multi_count_distinct_regular(const catalyst::AggregateExpression &,
    const catalyst::Expand::Projections &, const catalyst::LogicalPlan::Attributes &, const catalyst::LogicalPlan::Attributes &);
bool native_mixed_multi_count_distinct_expansion(const catalyst::Expand::Projections &,
    const catalyst::LogicalPlan::Attributes &, const catalyst::LogicalPlan::Attributes &);
bool native_mixed_multi_count_distinct_filters(duckdb::Connection &,
    const std::vector<catalyst::PlanningBorrow<const catalyst::AggregateExpression>> &,
    const catalyst::LogicalPlan::Attributes &, size_t groups);
bool native_mixed_multi_count_distinct_inner(const catalyst::Aggregate &);
bool native_mixed_multi_count_distinct_rewrite(duckdb::Connection &, const catalyst::Aggregate &);
// Ordinary complete COUNT outputs over a tuple of direct INTEGER/BIGINT
// grouping attributes. Child algorithms are admitted recursively by their owner.
// This authenticates native definitions and result identities, not display names.
bool native_ordinary_count_aggregate_input(const catalyst::Aggregate &);
// Source DISTINCT / grouping-only Aggregate admission. Outputs may project a
// subset (including none) of the keys, but cannot change the grouping domain.
bool native_distinct_key_attributes(const catalyst::LogicalPlan::Attributes &);
bool native_key_only_aggregate_input(const catalyst::Aggregate &);
// Exact multi-set COUNT DISTINCT closure: distinct integer columns, no SQL FILTER,
// regular aggregates, integer grouping keys. Uses identities, never names.
bool native_multi_count_distinct_input(const catalyst::Aggregate &);
bool native_multi_count_distinct_expansion(const catalyst::Expand::Projections &,
    const catalyst::LogicalPlan::Attributes &, const catalyst::LogicalPlan::Attributes &);
bool native_multi_count_distinct_filters(const std::vector<catalyst::PlanningBorrow<const catalyst::AggregateExpression>> &,
    const catalyst::LogicalPlan::Attributes &);
bool native_multi_count_distinct_rewrite(const catalyst::Aggregate &);
// Provider-owned fixed builtin identity, including the bound NULL policy.
// A name-only or foreign aggregate definition cannot obtain this qualification.
std::optional<bool> native_first_ignore_nulls(duckdb::Connection &, const catalyst::AggregateFunction &);
std::optional<bool> native_last_ignore_nulls(duckdb::Connection &, const catalyst::AggregateFunction &);
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_last(
    duckdb::Connection &, catalyst::Expression::Ptr, bool ignore_nulls = false);
// Private Count(y,x,...) definition: its COUNTSTAR filter refers to every
// argument slot. Window consumers evaluate those occurrences once beforehand.
bool native_tuple_count(const catalyst::AggregateFunction &);
bool native_regression_count(const catalyst::NativeAggregateFunction &);
// Fixed regression states have source-defined merge semantics. Keep their
// native floating-point order-dependence metadata; this is not a sort proof.
bool native_regression_combinable(duckdb::Connection &, const catalyst::AggregateFunction &);
// Numeric Sum/Avg, moments (including population Kurtosis), covariance/correlation and regression:
// authenticate fixed kernels and native state without claiming order invariance.
bool native_statistical_combinable(duckdb::Connection &, const catalyst::AggregateFunction &);
// Source-defined native state merges: numeric statistics, integral bit and
// First (both NULL policies), MinBy/MaxBy. The private provider authenticates each callable
// and exported state; this does not certify order independence.
bool native_source_combinable_aggregate(duckdb::Connection &, const catalyst::AggregateFunction &);
// Exact BOOLEAN first(..., false), required by predicate-subquery wrappers.
// Its native order dependence remains visible; this does not certify sorting.
bool native_boolean_first(duckdb::Connection &,const catalyst::AggregateFunction &);
// Exact source OptimizeMetadataOnlyQuery Min/Max/First/Last qualification.
// Unknown native owners are not evidence; known restoration errors propagate.
bool native_metadata_only_aggregate(duckdb::Connection &, const catalyst::AggregateFunction &);
// Evaluate the bound aggregate after initialization and zero updates. Borrow an
// exclusive idle connection as for Count binding; actual call arguments are not
// evaluated. Restoration validates provider, environment and argument identity.
duckdb::Value evaluate_native_aggregate_empty_result(
    duckdb::Connection &, const catalyst::NativeAggregateFunction &);
// Native BindSelectNode grouping adaptation, after analysis and before physical
// aggregation extraction. Ordinary Aggregate only; grouping-set lowering must
// implement its own missing-key/null representative handling.
catalyst::PlanningBorrow<const catalyst::Aggregate> prepare_native_aggregate_grouping(
    duckdb::Connection &, const catalyst::PlanningBorrow<const catalyst::Aggregate> &);
// Restores a slot-based native function definition, not an executable Task.
// The Task backend must project/fix the call inputs and rebase its slots.
duckdb::unique_ptr<duckdb::BoundAggregateExpression> restore_native_aggregate_function(
    duckdb::Connection &, const catalyst::NativeAggregateFunction &, bool export_state = false);
} // namespace lemo
