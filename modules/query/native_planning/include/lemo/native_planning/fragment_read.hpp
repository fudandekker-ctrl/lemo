#pragma once

#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/plan/source_partitions.hpp"

namespace lemo {

class BoundProjectionRead;
struct DuckDBProjection;
// The caller owns the policy check and pinned read. A stale source is an
// error, while an unsupported predicate or nullable mapping may decline.
bool has_fragment_projection(const DuckDBProjection &, const BoundRelation &,
    const TableCatalog &, const LogicalSchema &output);

// Check request structure and pinned inputs before binding the DuckDB plan.
bool has_fragment_inputs(const NativeQuery &, const TableCatalog &);

// Internal read compiler for already authorized, pinned sources. The caller
// retains the read lease through execution. No SQL parsing or catalog lookup.
ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, JoinStrategy strategy = JoinStrategy::Auto);

// Only the validation handle survives Job construction. An optimized-away
// scan has no runtime port, so retain its bound identity until the caller
// has checked it against the independently captured request.
struct FragmentReadProof {
    std::shared_ptr<const ExecutionPlanValidation> validation;
    std::optional<NativeTaskSource> eliminated_scan;
};

// A committed handoff cannot decline into a second compilation.
ExecutionPlan compile_bound_projection(const BoundProjectionRead &, const TableCatalog &,
    NativePlanningRuntime &, uint32_t partitions, FragmentReadProof &,
    const physical::SourceDomainSplitProvider &, const NativePlanningCancellation & = {});

// Call the split provider once per surviving source. A proven empty single-
// table projection needs no splits. Unsupported plans return nullopt before
// expansion. Binding and compilation errors propagate.
std::optional<ExecutionPlan> try_compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, FragmentReadProof &proof,
    const physical::SourceDomainSplitProvider &split, std::optional<TaskMetricsBinding> output_rows = {},
    const NativePlanningCancellation &cancellation = {}, JoinStrategy strategy = JoinStrategy::Auto,
    bool reuse_hash_partitioning = true);

} // namespace lemo
