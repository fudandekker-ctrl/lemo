#include "lemo/table/parquet.hpp"
#include "lemo/storage/parquet.hpp"
#include <utility>

namespace lemo {
namespace {
ParquetMetadataView metadata_view(TableDefinition &source) {
    return {source.files, source.object_uris, source.empty_source, source.schema,
        source.statistics, source.file_statistics, source.file_row_groups};
}
TableDefinition table_definition(ParquetSourceMetadata source) {
    TableDefinition result;
    result.files = std::move(source.files);
    result.object_uris = std::move(source.object_uris);
    result.empty_source = source.empty_source;
    result.schema = std::move(source.schema);
    result.statistics = std::move(source.statistics);
    result.file_statistics = std::move(source.file_statistics);
    result.file_row_groups = std::move(source.file_row_groups);
    return result;
}
} // namespace
void collect_local_row_groups(TableDefinition &source, uint64_t max_groups) {
    collect_parquet_row_groups(metadata_view(source), max_groups);
}
void collect_parquet_footer_statistics(TableDefinition &source, uint64_t max_entries, std::string_view source_name) {
    collect_parquet_metadata_statistics(metadata_view(source), max_entries, source_name);
}
TableDefinition discover_parquet_table(const std::vector<std::filesystem::path> &files, std::string_view source_name) {
    return table_definition(inspect_parquet_files(files, source_name));
}
TableDefinition discover_shared_parquet_table(const std::vector<std::filesystem::path> &files, std::string_view source_name) {
    return table_definition(inspect_shared_parquet_files(files, source_name));
}
TableDefinition discover_object_parquet_table(const std::vector<std::string> &uris, const FileIO &io,
    uint64_t max_entries, std::string_view source_name) {
    return table_definition(inspect_parquet_objects(uris, io, max_entries, source_name));
}
} // namespace lemo
