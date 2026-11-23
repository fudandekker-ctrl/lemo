#pragma once
#include "cspark/plan/logical.hpp"
#include "cspark/plan/source_partitions.hpp"
namespace cspark::native_query_detail {
// Pure query-owned descriptor checks; returns a borrowed entry in fixed. Never
// resolves sources, refreshes a snapshot, scans a file or acquires a read pin.
const TableDefinition &require_fixed_native_source(const BoundRelation &,
    const TableCatalog &fixed, bool analysis_only = false);
// Convert the existing fixed footer facts to occurrence ranges. The physical
// schema is used only for the file_row_number helper collision qualification;
// no SourceId/ValueId or distributed plan is invented here.
std::vector<physical::SourceRange> fixed_source_ranges(const TableDefinition &,
    const Schema &physical_schema);
} // namespace cspark::native_query_detail
