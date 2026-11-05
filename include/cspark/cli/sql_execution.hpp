#pragma once
#include "cspark/master/planning.hpp"
#include "cspark/master/compiled_query.hpp"
#include "cspark/native_planning/query.hpp"

namespace cspark {
// Per-request fixed source acquisition; reuse only matching name/schema/snapshot.
// Each occurrence retains its binding identity and cooperative cancellation checks.
TableCatalog resolve_native_sources(const NativeQuery &,
    const std::function<TableDefinition(const std::string &, const std::optional<SourceSnapshot> &)> &,
    const PlanningCheck & = {});
// Entry-owned injection of master policy; no role state or runtime authority.
CompiledQuery compile_native_query(const NativeQuery &, const TableCatalog &, uint32_t buckets,
    const NativePlanningOptions & = {});
NativePlanningOptions native_entry_options(JoinStrategy strategy = JoinStrategy::Auto,
                                          NativeOptimizerOptions optimizer = {});
} // namespace cspark
