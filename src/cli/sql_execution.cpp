#include "cspark/cli/sql_execution.hpp"
#include "cspark/master/planning.hpp"
#include <stdexcept>

namespace cspark {
NativePlanningOptions native_entry_options(JoinStrategy strategy, ScanPlanningOptions scan,
                                          NativeOptimizerOptions optimizer) {
    scan.validate();
    NativePlanningOptions options;
    options.join_strategy = strategy;
    options.optimizer = std::move(optimizer);
    options.join_selector = select_native_join_build;
    options.source_partitioner = [scan](const TableDefinition &source) {
        return plan_source_partitions(source, scan);
    };
    return options;
}
ExecutionPlan compile_native_entry(const BoundPlan &query, const TableCatalog &tables,
                                   uint32_t partitions, const NativePlanningOptions &options) {
    if (!query.native_query)
        throw std::invalid_argument("native query handoff required; recompile the query with the native frontend");
    return compile_native_query(query, tables, partitions, options);
}
ExecutionPlan compile_sql(const std::string &sql, const TableCatalog &tables, uint32_t partitions, JoinStrategy strategy, ScanPlanningOptions scan) {
    return compile_native_entry(bind_sql(sql, tables), tables, partitions, native_entry_options(strategy, scan));
}
ExecutionPlan compile_entry_plan(const BoundPlan &query, const TableCatalog &tables, uint32_t partitions,
                                 JoinStrategy strategy, ScanPlanningOptions scan) {
    if (query.native_query)
        return compile_native_entry(query, tables, partitions, native_entry_options(strategy, scan));
    return lower_bound_plan(query, tables, partitions, strategy, scan);
}
} // namespace cspark
