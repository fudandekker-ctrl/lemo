#include "../shared/fixed_source.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/plan/fixed_statistics.hpp"
#include <duckdb/common/identifier.hpp>
#include <algorithm>

namespace lemo::native_query_detail {
namespace {
namespace p = physical;
namespace d = duckdb;
void require(bool condition, const std::string &message) {
    if (!condition) throw p::InvalidPhysicalPlan(message);
}
}
CheckedRead::CheckedRead(const NativeQuery &query) : query_(query) {
    StartupTrace timing("master", "query.check_native_read");
    validate_native_query(query_);
}

const TableDefinition &require_fixed_native_source(const BoundRelation &relation,
    const TableCatalog &fixed, bool analysis_only) {
    const auto found=fixed.find(relation.table);
    if(found==fixed.end())throw NativeQueryPlanningError("source_binding","unresolved_source","unresolved native source: "+relation.table);
    const auto &actual=found->second;
    if(actual.schema!=relation.definition.schema || bool(actual.snapshot)!=bool(relation.definition.snapshot))
        throw NativeQueryPlanningError("source_binding","stale_source_signature","stale native source signature: "+relation.table);
    if(actual.snapshot) {
        const auto &a=*actual.snapshot,&b=*relation.definition.snapshot;
        if(a.table_id!=b.table_id || a.catalog_revision!=b.catalog_revision || a.snapshot_id!=b.snapshot_id || a.metadata_uri!=b.metadata_uri)
            throw NativeQueryPlanningError("source_binding","stale_source_snapshot","stale native source snapshot: "+relation.table);
    }
    if((!actual.files.empty() && !actual.object_uris.empty()) ||
        (actual.empty_source?(!actual.files.empty() || !actual.object_uris.empty()):
            (!analysis_only && actual.files.empty() && actual.object_uris.empty())))
        throw NativeQueryPlanningError("source_binding","unsupported_source","native Query requires fixed files or objects/typed empty: "+relation.table);
    return actual;
}
std::vector<physical::SourceRange> fixed_source_ranges(const TableDefinition &fixed,
    const LogicalSchema &physical_schema) {
    std::vector<physical::SourceRange> ranges;
    size_t group_budget = 100000;
    // The native file_row_number helper cannot coexist with a real column of that name.
    const bool row_number_available = std::none_of(physical_schema.begin(), physical_schema.end(),
        [](const auto &field) { return d::Identifier(field.name) == d::Identifier("file_row_number"); });
    const auto add_occurrence = [&](const std::string &location) {
        p::SourceRange range{location, {}};
        const auto metrics = fixed_file_statistics(fixed, ranges.size()).summary;
        range.file_bytes = metrics.stored_bytes;
        const auto groups = fixed.file_row_groups.find(location);
        if (groups != fixed.file_row_groups.end()) {
            if (!metrics.rows) {
                ranges.push_back(std::move(range));
                return; // Optional hints cannot establish a complete row domain without its fixed count.
            }
            uint64_t position = 0;
            for (const auto &group : groups->second) {
                require(group.row_start == position && group.rows <= uint64_t(INT64_MAX) - position,
                    "fixed row-group metadata has a gap/overlap or row overflow");
                position += group.rows;
            }
            require(position == *metrics.rows, "fixed row groups differ from fixed row count");
            if (row_number_available && position && groups->second.size() <= group_budget) {
                for (const auto &group : groups->second) if (group.rows)
                    range.row_groups.push_back({{group.row_start, group.row_start + group.rows}, group.compressed_bytes});
                group_budget -= range.row_groups.size();
            }
        }
        ranges.push_back(std::move(range));
    };
    for (const auto &file : fixed.files) add_occurrence(file.string());
    for (const auto &uri : fixed.object_uris) add_occurrence(uri);
    return ranges;
}
} // namespace lemo::native_query_detail

namespace lemo {
NativeQueryPlanningError::NativeQueryPlanningError(std::string phase_value, std::string code_value, const std::string &reason_value)
    : std::invalid_argument("native planning [" + phase_value + "/" + code_value + "]: " + reason_value),
      phase(std::move(phase_value)), code(std::move(code_value)), reason(reason_value) {}
} // namespace lemo
