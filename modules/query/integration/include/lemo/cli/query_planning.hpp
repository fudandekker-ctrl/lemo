#pragma once

#include "lemo/native_planning/physical.hpp"
#include "lemo/cli/query_compilation.hpp"

namespace lemo {
// Resolve Join policy once for both the split LP/PP API and complete compilation.
NativeLogicalBuild build_native_logical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions & = {});

// Entry-owned composition of logical planning, physical construction and the
// existing bounded Join-order candidates. Returns the selected unprepared PP.
NativePhysicalBuild build_native_physical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions & = {});
} // namespace lemo
