#include "cspark/table/scan.hpp"
#include "cspark/executor/executor.hpp"
#include <deque>
#include <set>
#include <unistd.h>

namespace cspark {
namespace fs = std::filesystem;
namespace {
void require(bool value, const char *message) { if (!value) throw std::runtime_error(std::string("Iceberg references: ") + message); }
std::string text(duckdb_data_chunk chunk, idx_t column, idx_t row) {
    const auto vector = duckdb_data_chunk_get_vector(chunk, column);
    const auto validity = duckdb_vector_get_validity(vector);
    require(!validity || duckdb_validity_row_is_valid(validity, row), "missing reference field");
    const auto data = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return {duckdb_string_t_data(&data[row]), duckdb_string_t_length(data[row])};
}
struct Temporary {
    fs::path path;
    Temporary() {
        auto pattern = (fs::temp_directory_path() / "cspark-references-XXXXXX").string();
        require(::mkdtemp(pattern.data()) != nullptr, "cannot create temporary directory"); path = pattern;
    }
    ~Temporary() { std::error_code error; fs::remove_all(path, error); }
};
}
std::vector<std::string> collect_iceberg_references(const std::string &metadata_uri,
    const std::string &table_id, const fs::path &extension_directory, const FileIO &io) {
    Temporary temporary; DuckDBExecutor executor((temporary.path / "spill").string());
    require(DuckDBExecutor::version() == "v1.4.3", "unvalidated DuckDB version");
    executor.query("SET autoinstall_known_extensions=false"); executor.query("SET autoload_known_extensions=false");
    executor.query("LOAD " + sql_string((extension_directory / "avro.duckdb_extension").string()));
    io.configure(executor);
    std::set<std::string> references, metadata_seen, lists_seen, manifests_seen;
    size_t uri_bytes = 0, metadata_bytes = 0, edges = 0;
    const auto add = [&](const std::string &uri) {
        require(++edges <= 100000, "reference traversal edge limit exceeded");
        const auto path = io.canonical_uri(uri);
        require(path.size() <= 16384 && (path.rfind("s3://", 0) == 0 || fs::path(path).has_filename()), "invalid object path");
        if (references.insert(path).second) uri_bytes += path.size();
        require(references.size() <= 10000 && uri_bytes <= 1024 * 1024, "reference limits exceeded");
        return path;
    };
    std::deque<std::string> pending{add(metadata_uri)};
    while (!pending.empty()) {
        const auto path = pending.front(); pending.pop_front();
        if (!metadata_seen.insert(path).second) continue;
        const auto json = io.read_metadata(path);
        metadata_bytes += json.size(); require(metadata_bytes <= 64 * 1024 * 1024, "metadata traversal byte limit exceeded");
        const auto prefix = "WITH metadata AS (SELECT " + sql_string(json) + "::JSON AS doc) ";
        executor.query(prefix + "SELECT json_type(doc),json_extract_string(doc,'$.\"format-version\"'),"
            "json_extract_string(doc,'$.\"table-uuid\"') FROM metadata", [&](duckdb_data_chunk chunk) {
                require(text(chunk, 0, 0) == "OBJECT" && text(chunk, 1, 0) == "2" && text(chunk, 2, 0) == table_id,
                    "unsupported format or metadata UUID mismatch"); return true;
            });
        executor.query(prefix + "SELECT CAST(count(*) AS VARCHAR) FROM (SELECT fullkey FROM metadata,json_tree(doc) "
            "GROUP BY fullkey HAVING count(*)>1)", [&](duckdb_data_chunk chunk) {
                require(text(chunk, 0, 0) == "0", "duplicate metadata JSON keys"); return true;
            });
        executor.query(prefix + "SELECT CAST(count(*) AS VARCHAR) FROM metadata,json_each(doc,'$.refs') r WHERE NOT EXISTS "
            "(SELECT 1 FROM json_each(doc,'$.snapshots') s WHERE json_extract(s.value,'$.\"snapshot-id\"')="
            "json_extract(r.value,'$.\"snapshot-id\"'))", [&](duckdb_data_chunk chunk) {
                require(text(chunk, 0, 0) == "0", "reference points to absent snapshot"); return true;
            });
        for (const auto &array : {"snapshots", "metadata-log", "statistics", "partition-statistics"}) {
            const auto location = sql_string(std::string("$.\"") + array + "\"");
            executor.query(prefix + "SELECT CAST(json_type(doc," + location + ") IS NULL OR (json_type(doc," + location +
                ")='ARRAY' AND json_array_length(doc," + location + ")<=10000) AS VARCHAR) FROM metadata",
                [&](duckdb_data_chunk chunk) { require(text(chunk, 0, 0) == "true", "invalid reference array"); return true; });
        }
        std::vector<std::string> lists;
        executor.query(prefix + "SELECT json_extract_string(s.value,'$.\"manifest-list\"') FROM metadata,json_each(doc,'$.snapshots') s",
            [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) lists.push_back(add(text(chunk, 0, row)));
                return true;
            });
        executor.query(prefix + "SELECT json_extract_string(m.value,'$.\"metadata-file\"') FROM metadata,json_each(doc,'$.\"metadata-log\"') m",
            [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) pending.push_back(add(text(chunk, 0, row)));
                return true;
            });
        for (const auto &array : {"statistics", "partition-statistics"})
            executor.query(prefix + "SELECT json_extract_string(s.value,'$.\"statistics-path\"') FROM metadata,json_each(doc," +
                sql_string(std::string("$.\"") + array + "\"") + ") s", [&](duckdb_data_chunk chunk) {
                    for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) add(text(chunk, 0, row));
                    return true;
                });
        for (const auto &list : lists) {
            if (!lists_seen.insert(list).second) continue;
            std::vector<std::string> manifests;
            executor.query("SELECT manifest_path FROM read_avro(" + sql_string(io.scan_location(list)) + ")", [&](duckdb_data_chunk chunk) {
                for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) manifests.push_back(add(text(chunk, 0, row)));
                return true;
            });
            for (const auto &manifest : manifests) {
                if (!manifests_seen.insert(manifest).second) continue;
                // Retain every entry, including deleted data/delete files. This
                // intentionally over-retains instead of assuming old records are unreachable.
                executor.query("SELECT data_file.file_path FROM read_avro(" + sql_string(io.scan_location(manifest)) + ")", [&](duckdb_data_chunk chunk) {
                    for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) add(text(chunk, 0, row));
                    return true;
                });
            }
        }
    }
    return {references.begin(), references.end()};
}
std::vector<std::string> collect_local_iceberg_references(const std::string &metadata_uri,
    const std::string &table_id, const fs::path &extension_directory) {
    return collect_iceberg_references(metadata_uri, table_id, extension_directory, LocalFileIO{});
}
} // namespace cspark
