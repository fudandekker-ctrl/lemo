#pragma once
#include "lemo/query/compiled_query.hpp"
#include "lemo/common/source_snapshot.hpp"
#include "lemo/plan/physical_types.hpp"
#include "lemo/catalyst/plans/plan_schema.hpp"
#include "lemo/catalyst/expressions/expr_id.hpp"
#include <vector>

namespace lemo {
// Query-local coordinates issued by native RDD lowering after region fusion.
// The fixed source resolver separately owns the selected snapshot's file keys.
struct NativeBroadcastPartitionPruning {
    SourceSnapshot snapshot;
    uint32_t field, build_stage, build_port, build_column, scan_stage, scan_port, exchange;
};

// Exact membership from an existing Broadcast to an exclusive upstream scan.
// Coordinates belong only to the lowered plan that proved the candidate.
struct NativeBroadcastRowFilter {
    uint32_t build_stage, build_port, build_column, scan_stage, scan_port, scan_column, exchange;
};

// Compiler/frontend metadata, not result rows or an owner-local planning graph.
// Storage labels remain independent of public names and repeated output slots.
struct NativeReadCompilationResult {
    CompiledQuery query;
    physical::ResultContract result;
    catalyst::PlanSchema public_schema;
    std::vector<catalyst::ExprId> output_expr_ids;
    std::vector<NativeBroadcastPartitionPruning> partition_pruning;
    std::vector<NativeBroadcastRowFilter> row_filters = {};
};
} // namespace lemo
