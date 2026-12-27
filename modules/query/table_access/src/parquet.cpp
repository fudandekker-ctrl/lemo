#include "lemo/table/parquet.hpp"
#include "lemo/storage/parquet.hpp"
#include <utility>

namespace lemo {
namespace {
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
TableDefinition discover_parquet_table(const std::vector<std::filesystem::path> &files, std::string_view source_name) {
    return table_definition(inspect_parquet_files(files, source_name));
}
} // namespace lemo
