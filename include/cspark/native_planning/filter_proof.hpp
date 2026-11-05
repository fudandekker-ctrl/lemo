#pragma once
#include "cspark/native_planning/physical.hpp"

namespace cspark {
// Conservative semantic proof for an optional restriction crossing an opaque
// native region. The caller separately proves physical slot lineage.
bool native_scan_filter_path_proven(NativePlanningSession &, const physical::PhysicalNode &,
    physical::ValueId);
// Planning evidence only: excludes equality-derived IS NOT NULL guards.
// A predicate is not a promise of measured selectivity or net runtime benefit.
bool native_scan_filter_has_predicate(NativePlanningSession &, const physical::PhysicalNode &, const NativeQuery &);
} // namespace cspark
