#pragma once
#include "lemo/execution/aggregate/agg_utils.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace lemo {
// Allocated by the owning whole-Task builder, distinct from every table index
// in its input subtree. This builder does not create a second index authority.
struct NativeAggregateIndexes {
    duckdb::TableIndex groups, aggregates, evaluated, results;
};
enum class NativeAggregateDistinctInput { NoDistinct, PreparedByPlanner };
// Native capability facts for the planning-time HashAggregate constructor.
// This does not select an implementation or relax distribution requirements.
execution::aggregate::HashAggregateSupport qualify_native_hash_aggregate(
    duckdb::Connection &,const execution::aggregate::AggregateExecRequest &);
// Authenticated key provenance through physical projection/transport/aggregate.
// These are planning proofs, never caller-provided execution capability flags.
bool native_prepared_group_key(duckdb::Connection &, catalyst::Expression::Ptr,
    const execution::SparkPlan::Ptr &);
// A Partial First(false) may restore only the original value of its own
// prepared grouping key. Final must inherit the exact actual Partial producer.
std::optional<uint32_t> native_grouping_representative_key(duckdb::Connection &,
    const execution::aggregate::AggregateExecRequest &, size_t function_index);
bool native_grouping_representative_first(duckdb::Connection &,
    const execution::aggregate::AggregateExecRequest &, size_t function_index);
// Certify the singleton gid=0 First in the exact mixed multi-DISTINCT physical tree.
bool native_mixed_multi_count_distinct_phase(duckdb::Connection &,
    const execution::aggregate::AggregateExecRequest &);
// Compile one already-planned batch phase, never plan distribution or execute.
// DISTINCT markers require explicit upstream deduplication; this is not a
// distinct implementation/capability certificate. Input and output stay native
// relational trees, with no compulsory materialization between operators.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_aggregate_phase(
    duckdb::Connection &, const execution::aggregate::AggregateExecRequest &,
    duckdb::unique_ptr<duckdb::LogicalOperator> input, NativeAggregateIndexes,
    NativeAggregateDistinctInput);
} // namespace lemo
