#include "cspark/table/scan.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/table/table.hpp"
#include "cspark/executor/executor.hpp"
#include <algorithm>
#include <charconv>
#include <fstream>
#include <set>
#include <unistd.h>

namespace cspark {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(std::string("scan planner: ") + message); }
std::string text(duckdb_data_chunk chunk, idx_t column, idx_t row) {
    const auto vector = duckdb_data_chunk_get_vector(chunk, column);
    auto validity = duckdb_vector_get_validity(vector);
    require(!validity || duckdb_validity_row_is_valid(validity, row), "missing metadata field");
    auto data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return {duckdb_string_t_data(&data[row]), duckdb_string_t_length(data[row])};
}
int64_t integer(const std::string &value) {
    int64_t number = 0; const auto result = std::from_chars(value.data(), value.data() + value.size(), number);
    require(result.ec == std::errc{} && result.ptr == value.data() + value.size() && number >= 0, "invalid metadata integer");
    return number;
}
DataType iceberg_type(std::string type) {
    if (type == "int") return {TypeKind::Integer};
    if (type == "date") return {TypeKind::Date};
    if (type == "long") return {};
    if (type == "string") return {TypeKind::Varchar};
    if (type == "boolean") return {TypeKind::Boolean};
    type.erase(std::remove(type.begin(), type.end(), ' '), type.end());
    if (type.rfind("decimal(", 0) == 0 && type.back() == ')') {
        const auto comma = type.find(',');
        require(comma != std::string::npos, "invalid decimal");
        auto precision = integer(type.substr(8, comma - 8)), scale = integer(type.substr(comma + 1, type.size() - comma - 2));
        require(precision <= 38 && scale <= 38, "unsupported decimal");
        DataType result{TypeKind::Decimal, static_cast<uint32_t>(precision), static_cast<uint32_t>(scale)};
        type_sql(result); return result;
    }
    throw std::runtime_error("scan planner: unsupported Iceberg type " + type);
}
struct Temporary {
    fs::path path;
    Temporary() {
        auto name = (fs::temp_directory_path() / "cspark-iceberg-XXXXXX").string();
        require(mkdtemp(name.data()) != nullptr, "temporary directory failed"); path = name;
    }
    ~Temporary() { std::error_code error; fs::remove_all(path, error); }
};
}
fs::path LocalFileIO::local_path(const std::string &uri) const {
    require(!uri.empty() && uri.find('\0') == std::string::npos, "invalid URI");
    std::string value = uri;
    if (value.rfind("file://", 0) == 0) value = value.substr(7);
    require(value.find("://") == std::string::npos, "local FileIO does not support remote URI");
    const fs::path path(value);
    require(path.is_absolute() && path == path.lexically_normal(), "expected normalized absolute local path");
    return path;
}
std::string LocalFileIO::read_metadata(const std::string &uri) const {
    const auto path = local_path(uri);
    const auto size = fs::file_size(path);
    require(size > 0 && size <= 8 * 1024 * 1024, "metadata size outside 1..8 MiB");
    std::ifstream in(path, std::ios::binary); require(bool(in), "cannot open metadata");
    std::string result(size, '\0'); in.read(result.data(), static_cast<std::streamsize>(size));
    require(in.gcount() == static_cast<std::streamsize>(size) && in.peek() == EOF, "metadata changed while reading");
    return result;
}
std::string LocalFileIO::canonical_uri(const std::string &uri) const { return local_path(uri).string(); }
std::string LocalFileIO::scan_location(const std::string &uri) const { return canonical_uri(uri); }
S3FileIO::S3FileIO(fs::path directory) : extension_directory_(std::move(directory)) {}
void S3FileIO::configure(DuckDBExecutor &executor) const { configure_s3(executor, extension_directory_); }
std::string S3FileIO::canonical_uri(const std::string &uri) const { validate_s3_uri(uri); return uri; }
std::string S3FileIO::scan_location(const std::string &uri) const { return canonical_uri(uri); }
std::string S3FileIO::read_metadata(const std::string &uri) const {
    validate_s3_uri(uri);
    Temporary temporary; DuckDBExecutor executor((temporary.path / "spill").string()); configure(executor);
    std::string result;
    executor.query("SELECT content FROM read_text(" + sql_string(uri) + ") WHERE size > 0 AND size <= 8388608",
        [&](duckdb_data_chunk chunk) {
            require(duckdb_data_chunk_get_size(chunk) == 1 && result.empty(), "expected one metadata object");
            result = text(chunk, 0, 0); return true;
        });
    require(!result.empty() && result.size() <= 8388608, "metadata size outside 1..8 MiB");
    return result;
}
IcebergTableFormat::IcebergTableFormat(fs::path extensions) : extension_directory_(fs::absolute(extensions).lexically_normal()) {}
PlannedScan IcebergTableFormat::plan(const CatalogSnapshot &snapshot, const FileIO &io) const {
    require(snapshot.revision > 0 && !snapshot.table_id.empty(), "invalid Catalog snapshot");
    validate_schema(snapshot.schema);
    const auto metadata = io.read_metadata(snapshot.metadata_uri);
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    require(DuckDBExecutor::version() == "v2.0.0", "unvalidated DuckDB version");
    executor.query("LOAD " + sql_string((extension_directory_ / "httpfs.duckdb_extension").string()));
    executor.query("LOAD " + sql_string((extension_directory_ / "avro.duckdb_extension").string()));
    io.configure(executor);
    executor.query("CREATE TEMP TABLE metadata AS SELECT " + sql_string(metadata) + "::JSON AS doc");
    PlannedScan result; result.catalog_snapshot = snapshot;
    executor.query("SELECT json_extract_string(doc,'$.\"format-version\"'), json_extract_string(doc,'$.\"table-uuid\"'), "
                   "COALESCE(json_extract_string(doc,'$.\"current-snapshot-id\"'),'0'), "
                   "CAST(COALESCE(json_array_length(doc,'$.snapshots'),0) AS VARCHAR) FROM metadata", [&](duckdb_data_chunk chunk) {
        require(text(chunk, 0, 0) == "2", "only Iceberg v2 is supported");
        require(text(chunk, 1, 0) == snapshot.table_id, "table UUID differs from Catalog identity");
        const auto id = text(chunk, 2, 0);
        result.table_snapshot_id = id == "-1" ? 0 : integer(id);
        require(result.table_snapshot_id > 0 || integer(text(chunk, 3, 0)) == 0, "missing current snapshot with nonempty history");
        return true;
    });
    Schema schema;
    executor.query("SELECT json_extract_string(f.value,'$.id'), json_extract_string(f.value,'$.name'), "
        "json_extract_string(f.value,'$.type'), json_extract_string(f.value,'$.required') "
        "FROM metadata, json_each(doc,'$.schemas') s, json_each(s.value,'$.fields') f "
        "WHERE json_extract(s.value,'$.\"schema-id\"') = json_extract(doc,'$.\"current-schema-id\"') ORDER BY CAST(f.key AS BIGINT)",
        [&](duckdb_data_chunk chunk) {
            for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                const auto id = integer(text(chunk, 0, row)); require(id > 0 && id <= UINT32_MAX, "invalid Iceberg field ID");
                const auto required = text(chunk, 3, row); require(required == "true" || required == "false", "invalid required flag");
                schema.push_back({static_cast<uint32_t>(id), text(chunk, 1, row), iceberg_type(text(chunk, 2, row)), required == "false"});
            }
            return true;
        });
    require(schema == snapshot.schema, "Iceberg schema differs from Catalog schema");
    // Resolve every metadata edge through FileIO; never let an extension bypass
    // its URI mapping by recursively opening paths from the pinned JSON.
    std::vector<std::string> manifests;
    std::set<std::string> manifest_seen;
    if (result.table_snapshot_id > 0) {
        std::string list;
        executor.query("SELECT json_extract_string(s.value,'$.\"manifest-list\"') FROM metadata,json_each(doc,'$.snapshots') s "
            "WHERE json_extract_string(s.value,'$.\"snapshot-id\"')=" + sql_string(std::to_string(result.table_snapshot_id)),
            [&](duckdb_data_chunk chunk) {
                require(list.empty() && duckdb_data_chunk_get_size(chunk) == 1, "ambiguous current snapshot");
                list = io.canonical_uri(text(chunk, 0, 0)); return true;
            });
        require(!list.empty(), "current snapshot missing manifest list");
        executor.query("SELECT manifest_path,CAST(content AS VARCHAR) FROM read_avro(" +
            sql_string(io.scan_location(list)) + ")", [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                    require(text(chunk, 1, row) == "0", "delete manifests are not supported");
                    const auto manifest = io.canonical_uri(text(chunk, 0, row));
                    require(manifest_seen.insert(manifest).second, "duplicate manifest");
                    require(manifests.size() < 10000, "too many manifests");
                    manifests.push_back(manifest);
                }
                return true;
            });
    }
    std::set<std::string> unique;
    std::vector<std::string> identities;
    size_t entries = 0;
    for (const auto &manifest : manifests) {
        executor.query("SELECT CAST(status AS VARCHAR),CAST(data_file.content AS VARCHAR),"
            "data_file.file_path,data_file.file_format FROM read_avro(" + sql_string(io.scan_location(manifest)) + ")",
            [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                    require(++entries <= 100000, "too many manifest entries");
                    const auto status = text(chunk, 0, row);
                    require(status == "0" || status == "1" || status == "2", "unknown manifest status");
                    if (status == "2") continue;
                    require(text(chunk, 1, row) == "0", "delete files are not supported");
                    require(text(chunk, 3, row) == "PARQUET", "only Parquet data files supported");
                    const auto identity = io.canonical_uri(text(chunk, 2, row));
                    require(unique.insert(identity).second, "duplicate live data file");
                    identities.push_back(identity);
                    if (identity.rfind("s3://", 0) == 0 || identity.rfind("hdfs://", 0) == 0) {
                        validate_object_uri(identity);
                        result.table.object_uris.push_back(identity);
                    } else result.table.files.push_back(identity);
                    require(identities.size() <= 10000, "too many scan files");
                }
                return true;
            });
    }
    result.table.empty_source = identities.empty();
    result.table.statistics = TableStatistics{};
    uint64_t remaining_groups = 10000;
    for (const auto &identity : identities) {
        const auto file = io.scan_location(identity);
        const auto statistics = parquet_statistics(executor, file);
        result.table.file_statistics.emplace(identity, statistics);
        if (remaining_groups) {
            auto groups = parquet_row_groups(executor, file, statistics.rows, remaining_groups);
            if (groups.size() > 1) {
                remaining_groups -= groups.size();
                result.table.file_row_groups.emplace(identity, std::move(groups));
            }
        }
        add_statistics(*result.table.statistics, statistics);
        size_t column = 0;
        executor.query("DESCRIBE SELECT * FROM read_parquet(" + sql_string(file) + ")", [&](duckdb_data_chunk chunk) {
            for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                require(column < schema.size() && text(chunk, 0, row) == schema[column].name &&
                        text(chunk, 1, row) == type_sql(schema[column].type), "schema evolution requires field mapping");
                ++column;
            }
            return true;
        });
        require(column == schema.size(), "schema evolution requires field mapping");
        size_t ordinal = 0;
        executor.query("SELECT name, CAST(field_id AS VARCHAR) FROM parquet_schema(" + sql_string(file) +
                       ") WHERE type IS NOT NULL", [&](duckdb_data_chunk chunk) {
            for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                require(ordinal < schema.size() && text(chunk, 0, row) == schema[ordinal].name &&
                        integer(text(chunk, 1, row)) == schema[ordinal].id, "Parquet field ID mapping mismatch");
                ++ordinal;
            }
            return true;
        });
        require(ordinal == schema.size(), "Parquet field count mismatch");
    }
    result.table.schema = schema;
    result.table.snapshot = SourceSnapshot{snapshot.table_id, snapshot.revision, snapshot.metadata_uri, result.table_snapshot_id};
    return result;
}
ScanPlanner::ScanPlanner(CatalogClient &catalog, const TableFormat &format, const FileIO &io)
    : catalog_(catalog), format_(format), io_(io) {}
PlannedScan ScanPlanner::plan(const std::string &table, std::optional<int64_t> revision) const {
    return format_.plan(catalog_.load(table, revision), io_);
}
} // namespace cspark
