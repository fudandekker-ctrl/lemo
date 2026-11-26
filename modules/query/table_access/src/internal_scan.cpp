#include "lemo/table/internal.hpp"
#include "lemo/table/parquet.hpp"

namespace lemo {
namespace {
void require(bool ok) { if (!ok) throw std::invalid_argument("invalid lemo internal snapshot"); }
}
PlannedScan InternalTableFormat::plan(const CatalogSnapshot &ref, const FileIO &io) const {
    // First implementation deliberately requires local storage; never reinterpret external metadata.
    const auto *local = dynamic_cast<const LocalFileIO *>(&io);
    require(local != nullptr);
    auto s = decode_internal_snapshot(io.read_metadata(ref.metadata_uri));
    require(s.table_id == ref.table_id && s.name == ref.name && s.revision == ref.revision && s.schema == ref.schema);
    PlannedScan result;
    result.catalog_snapshot = ref;
    result.table_snapshot_id = s.revision;
    result.table.schema = s.schema;
    result.table.snapshot = SourceSnapshot{ref.table_id, ref.revision, ref.metadata_uri, s.revision};
    result.table.statistics = TableStatistics{};
    const auto files = internal_snapshot_files(s, io);
    for (const auto &f : files) {
        result.table.files.push_back(local->local_path(f.path));
        result.table.file_statistics.emplace(result.table.files.back().string(), TableStatistics{f.rows, f.fingerprint.bytes});
        add_statistics(*result.table.statistics, {f.rows, f.fingerprint.bytes});
    }
    result.table.empty_source = files.empty();
    collect_local_row_groups(result.table);
    return result;
}
} // namespace lemo
