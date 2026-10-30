#pragma once
#include "cspark/plan/plan.hpp"
#include "cspark/plan/logical.hpp"
#include "cspark/native_planning/fragment.hpp"
#include "cspark/plan/native_scan.hpp"
#include "cspark/plan/native_join.hpp"

namespace cspark {
struct NativeSourceFiles {
    NativeTaskSource source;
    std::vector<std::filesystem::path> files;
    std::vector<std::string> object_uris;
    std::optional<NativeScanPartitionPlan> partitions;
    std::optional<TableStatistics> statistics; // Compile-only fixed bag evidence; no selectivity inference.
    // Internal shared-CTE output bound proved from fixed footers and operator
    // semantics. Never populate this from optimizer cardinality estimates.
    std::optional<uint64_t> proven_row_upper_bound;
};
std::vector<std::vector<PlanInput>> native_source_partition_groups(const NativeSourceFiles &);
// Lower source-local pipelines or recursively split native equi Join trees.
// The original graph is unchanged. No SQL parsing, location selection or scheduling here.
ExecutionPlan lower_native_query(duckdb::Connection &connection, const NativeLogicalPlan &plan,
    const std::vector<NativeSourceFiles> &sources, Schema output_schema, uint32_t buckets, JoinStrategy strategy = JoinStrategy::Auto, const NativeJoinSelector &join_selector = {});
// Hash a materialized group key before complete grouped aggregation; global aggregation uses Gather.
ExecutionPlan lower_native_aggregate(duckdb::Connection &connection, const NativeLogicalPlan &plan,
    const std::vector<NativeSourceFiles> &sources, Schema output_schema, uint32_t buckets, JoinStrategy strategy = JoinStrategy::Auto, const NativeJoinSelector &join_selector = {});
// Global ordering/slicing preserves the original top operator chain after a complete Gather.
// Base rows/aggregates still use their existing distributed stages; no per-partition offset.
ExecutionPlan lower_native_order(duckdb::Connection &connection, const NativeLogicalPlan &plan,
    const std::vector<NativeSourceFiles> &sources, Schema output_schema, uint32_t buckets, bool aggregate = false, JoinStrategy strategy = JoinStrategy::Auto, const NativeJoinSelector &join_selector = {}, bool terminal_range = false);
// Lower an explicitly bounded two-input native Join into the existing Stage graph.
// Each source file is a producer Task; no location/Attempt is selected here.
// left/right correspond to join.sources[0]/[1], independent of optimizer child order.
ExecutionPlan native_hash_join_stages(const NativeTaskFragment &left,
    const std::vector<std::filesystem::path> &left_files, const NativeTaskFragment &right,
    const std::vector<std::filesystem::path> &right_files, const NativeTaskFragment &join,
    uint32_t buckets);
} // namespace cspark
