#pragma once

#include "lemo/native_planning/physical.hpp"
#include "lemo/master/compiled_query.hpp"
#include "lemo/configuration/config_provider.hpp"

namespace lemo {
// Process bootstrap, before the first SQLConf companion access. The native host
// supplies the actual property source and scheduler-thread observation; no implicit empty/JVM property provider
// or default Session is invented. CLI main uses exact process-environment keys.
// Embedded planning consumers must call this explicitly before SQLConf use.
void install_native_planning_sql_conf_runtime(
    internal::config::SystemProvider, bool (&scheduler_thread)() noexcept);

// Resolve Join policy once for both the split LP/PP API and complete compilation.
NativeLogicalBuild build_native_logical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions & = {});

// Entry-owned composition of logical planning, physical construction and the
// existing bounded Join-order candidates. Returns the selected unprepared PP.
NativePhysicalBuild build_native_physical_query(
    const NativeQuery &, const TableCatalog &, const PhysicalBuildOptions & = {});
// Query compilation owns phase order and bounded compile-time retries. The
// returned EP carries validation, AQE and optional execution-preparation attachments.
CompiledQuery compile_native_query(const NativeQuery &, const TableCatalog &, uint32_t buckets,
    const NativePlanningOptions & = {});
} // namespace lemo
