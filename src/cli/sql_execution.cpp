#include "cspark/cli/sql_execution.hpp"
#include "cspark/native_planning/physical.hpp"
#include <stdexcept>

namespace cspark {
namespace {
PhysicalBuildOptions build_options(uint32_t buckets, const NativePlanningOptions &options) {
    if (!buckets || buckets > 4096) throw physical::InvalidPhysicalPlan("bucket count must be 1..4096");
    if (options.join_strategy != JoinStrategy::Auto && options.join_strategy != JoinStrategy::Shuffle)
        throw physical::PhysicalCapabilityUnavailable("only fixed Shuffle Join construction is connected");
    PhysicalBuildOptions result; result.buckets = buckets; result.optimizer = options.optimizer;
    result.source_layout = options.source_layout; return result;
}
ExecutionPlan compile_physical(NativePhysicalBuild build) {
    auto draft = physical::optimize_physical_plan(std::move(build.plan)); // No rules implemented.
    auto prepared = physical::prepare_physical_plan(std::move(draft));
    auto partitioned = physical::lower_physical_partitions(prepared);
    auto lowered = physical::lower_physical_stages(prepared, partitioned,
        [&](const physical::FragmentRequest &request) { return encode_native_region(*build.session, request); });
    validate_plan(lowered.execution); return std::move(lowered.execution);
}
} // namespace
NativePlanningOptions native_entry_options(JoinStrategy strategy, ScanPlanningOptions scan,
                                          NativeOptimizerOptions optimizer) {
    scan.validate();
    const ScanPlanningOptions defaults;
    if (scan.max_partition_bytes != defaults.max_partition_bytes || scan.open_cost_bytes != defaults.open_cost_bytes ||
        scan.minimum_partitions != defaults.minimum_partitions)
        throw physical::PhysicalCapabilityUnavailable("scan size policy is not connected to the fixed-range provider");
    NativePlanningOptions options; options.join_strategy = strategy; options.optimizer = std::move(optimizer);
    // Source splitting has its own fixed-range provider seam. No old scan or
    // Join policy is injected into the native logical builder.
    return options;
}
ExecutionPlan compile_native_query(const BoundPlan &query, const TableCatalog &tables,
                                   uint32_t buckets, const NativePlanningOptions &options) {
    return compile_physical(build_native_physical_query(query, tables, build_options(buckets, options)));
}
ExecutionPlan compile_native_sql(const std::string &sql, const TableCatalog &tables,
                                 uint32_t buckets, const NativePlanningOptions &options) {
    return compile_physical(build_native_physical_sql(sql, tables, build_options(buckets, options)));
}
ExecutionPlan compile_native_entry(const BoundPlan &query, const TableCatalog &tables,
                                   uint32_t partitions, const NativePlanningOptions &options) {
    if (!query.native_query) throw physical::PhysicalCapabilityUnavailable("owned native Query is required");
    return compile_native_query(query, tables, partitions, options);
}
ExecutionPlan compile_sql(const std::string &sql, const TableCatalog &tables, uint32_t partitions, JoinStrategy strategy, ScanPlanningOptions scan) {
    return compile_native_entry(bind_sql(sql, tables), tables, partitions, native_entry_options(strategy, scan));
}
ExecutionPlan compile_entry_plan(const BoundPlan &query, const TableCatalog &tables, uint32_t partitions,
                                 JoinStrategy strategy, ScanPlanningOptions scan) {
    return compile_native_entry(query, tables, partitions, native_entry_options(strategy, scan));
}
} // namespace cspark
