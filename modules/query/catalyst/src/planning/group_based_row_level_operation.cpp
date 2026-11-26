// Spark 4.0.1 GroupBasedRowLevelOperation in patterns.scala; Apache 2.0.
#include "lemo/catalyst/planning/group_based_row_level_operation.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"

namespace lemo::catalyst {
std::optional<GroupBasedRowLevelOperation::Result> GroupBasedRowLevelOperation::unapply(
        const LogicalPlan::Ptr &plan) {
    auto access = CurrentAccess::get();
    const auto command = access.cast<const ReplaceData>(plan);
    if (!command) return {};
    const auto table_relation = access.cast<const DataSourceV2Relation>(command->table());
    if (!table_relation) return {};
    const auto table = table_relation->table();
    const bool allow_multiple = command->operation()->command() == connector::RowLevelOperation::Command::UPDATE;
    LogicalPlan::Children reads;
    // Collect occurrences, including repeated references to the same relation.
    // A local-relation rewrite can legitimately leave no source read at all.
    const auto collect = [&](const auto &self, const LogicalPlan::Ptr &node) -> void {
        if (const auto relation = access.cast<const DataSourceV2Relation>(node)) {
            if (access.same_identity(relation->table(), table)) reads.push_back(node);
        } else if (const auto relation = access.cast<const DataSourceV2ScanRelation>(node)) {
            if (access.same_identity(relation->relation()->table(), table)) reads.push_back(node);
        }
        for (const auto &child : node->children()) self(self, child);
    };
    collect(collect, command->query());
    if (reads.empty()) return {};
    bool valid = reads.size() == 1;
    if (reads.size() == 2 && allow_multiple) {
        const auto first = access.cast<const DataSourceV2Relation>(reads[0]);
        const auto second = access.cast<const DataSourceV2Relation>(reads[1]);
        const auto planned_first = access.cast<const DataSourceV2ScanRelation>(reads[0]);
        const auto planned_second = access.cast<const DataSourceV2ScanRelation>(reads[1]);
        valid = (first && second && access.same_identity(first->table(), second->table())) ||
            (planned_first && planned_second && access.same_identity(planned_first->scan(), planned_second->scan()));
    }
    if (!valid) {
        std::string other = "List(";
        for (size_t i = 0; i < reads.size(); ++i) {
            if (i) other += ", ";
            other += reads[i]->tree_string();
        }
        other += ')';
        throw AnalysisException("_LEGACY_ERROR_TEMP_3056", "",
            {{"allowMultipleReads", allow_multiple ? "true" : "false"}, {"other", other}},
            command->origin(), "Unexpected reads in a group-based row-level operation: " + other);
    }
    return Result{command, command->condition(), command->group_filter_condition(), reads.front()};
}
} // namespace lemo::catalyst
