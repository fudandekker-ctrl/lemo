#pragma once
#include "cspark/native_planning/query.hpp"
#include "cspark/master/compiled_query.hpp"

namespace cspark {
// Per-request fixed source acquisition; reuse only matching name/schema/snapshot.
// Each occurrence retains its binding identity and cooperative cancellation checks.
TableCatalog resolve_native_sources(const NativeQuery &,
    const std::function<TableDefinition(const std::string &, const std::optional<SourceSnapshot> &)> &,
    const PlanningCheck & = {});
NativePlanningOptions native_entry_options(JoinStrategy strategy = JoinStrategy::Auto,
                                          NativeOptimizerOptions optimizer = {});
} // namespace cspark
