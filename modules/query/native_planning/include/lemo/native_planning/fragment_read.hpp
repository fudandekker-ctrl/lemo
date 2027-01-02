#pragma once

#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/plan/source_partitions.hpp"

#include <functional>
#include <variant>

namespace duckdb { class LogicalOperator; }
namespace lemo {

class BoundProjectionRead;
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
    std::vector<NativeTaskSource> eliminated_scans;
    // Original scan positions in left-then-right order, before optimization.
    std::optional<uint32_t> group_ordinal = {};
    std::optional<std::pair<size_t, size_t>> join_keys = {};
    bool filtered = false;
    bool shared = false;
};

// An authorized receiver can pin against the restored, unoptimized LP.
// The callback is synchronous and returns the caller's lease-backed catalog.
// Already pinned callers supply that catalog directly.
using ProjectionPin = std::function<const TableCatalog &(duckdb::LogicalOperator &)>;
using ProjectionSources = std::variant<std::reference_wrapper<const TableCatalog>, ProjectionPin>;

// A committed handoff cannot decline into a second compilation.
ExecutionPlan compile_bound_projection(const BoundProjectionRead &, const ProjectionSources &,
    NativePlanningRuntime &, uint32_t partitions, FragmentReadProof &,
    const physical::SourceDomainSplitProvider &, const NativePlanningCancellation & = {},
    std::vector<size_t> *references = nullptr, JoinStrategy strategy = JoinStrategy::Auto,
    bool reuse_hash_partitioning = true, bool allow_shared_join = true);

// Call the split provider once per surviving source. A proven empty single-
// table projection needs no splits. Unsupported plans return nullopt before
// expansion. Binding and compilation errors propagate.
std::optional<ExecutionPlan> try_compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
    NativePlanningRuntime &runtime, uint32_t shuffle_buckets, FragmentReadProof &proof,
    const physical::SourceDomainSplitProvider &split, std::optional<TaskMetricsBinding> output_rows = {},
    const NativePlanningCancellation &cancellation = {}, JoinStrategy strategy = JoinStrategy::Auto,
    bool reuse_hash_partitioning = true);

} // namespace lemo
