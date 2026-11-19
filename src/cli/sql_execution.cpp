#include "cspark/common/startup_trace.hpp"
#include "cspark/cli/sql_execution.hpp"

namespace cspark {
namespace {
bool same_fixed_snapshot(const std::optional<SourceSnapshot> &a, const std::optional<SourceSnapshot> &b) {
    return bool(a)==bool(b) && (!a || (a->table_id==b->table_id &&
        a->catalog_revision==b->catalog_revision && a->metadata_uri==b->metadata_uri &&
        a->snapshot_id==b->snapshot_id));
}
}
TableCatalog resolve_native_sources(const NativeQuery &query,
        const std::function<TableDefinition(const std::string &, const std::optional<SourceSnapshot> &)> &resolve,
        const PlanningCheck &check_cancelled) {
    if (check_cancelled) check_cancelled();
    TableCatalog fixed;
    if (const auto *relations = bound_relations(query)) for (const auto &relation : *relations) {
        if (check_cancelled) check_cancelled();
        const auto existing = fixed.find(relation.table);
        // Reuse only the already fixed descriptor. Each relation occurrence is
        // still bound separately; incompatible signatures retain the old path
        // and are rejected by native source binding before execution.
        if (existing != fixed.end() && existing->second.schema == relation.definition.schema &&
            same_fixed_snapshot(existing->second.snapshot, relation.definition.snapshot)) continue;
        auto table = resolve(relation.table, relation.definition.snapshot);
        if (check_cancelled) check_cancelled();
        log_planning_decision("planning","source_statistics",[&](LogRecord &record) {
            record.field("source",relation.table).field("source_id",uint64_t(relation.id))
                .field("file_occurrences",uint64_t(table.files.size()+table.object_uris.size()));
            if(!table.statistics) {record.field("reason","missing-table-statistics");return;}
            const auto &stats=*table.statistics;
            if(stats.rows_known)record.field("rows",stats.rows);
            if(stats.data_bytes_known)record.field("stored_bytes",stats.data_bytes);
            record.field("column_evidence",statistics_unavailable_name(stats.column_evidence.unavailable))
                .field("column_entries",uint64_t(stats.columns.size()));
        });
        fixed.emplace(relation.table, std::move(table));
    }
    if (check_cancelled) check_cancelled();
    return fixed;
}
NativePlanningOptions native_entry_options(JoinStrategy strategy,
                                          NativeOptimizerOptions optimizer) {
    NativePlanningOptions options; options.join_strategy = strategy; options.optimizer = std::move(optimizer);
    return options;
}
} // namespace cspark
