#include "cspark/table/iceberg_write.hpp"
#include <charconv>
#include <limits>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(std::string("Iceberg append metadata: ") + message);
}
void uri(const std::string &value) {
    require(!value.empty() && value.size() <= 16384 && value.find('\0') == std::string::npos, "invalid URI");
}
}
std::string build_iceberg_append_metadata(DuckDBExecutor &executor,
    const std::string &previous_json, const IcebergAppendMetadata &request) {
    require(!previous_json.empty() && previous_json.size() <= 8388608, "metadata size outside 1..8 MiB");
    require(!request.table_id.empty() && request.table_id.find('\0') == std::string::npos, "missing table UUID");
    require(request.expected_snapshot_id >= 0 && request.expected_sequence_number >= 0 &&
        request.expected_sequence_number < std::numeric_limits<int64_t>::max() && request.snapshot_id > 0 &&
        request.timestamp_ms > 0 && request.added_files >= 0 && request.added_rows >= 0, "invalid append identity/counts");
    require(request.deleted_files >= 0 && request.deleted_rows >= 0 &&
        (request.overwrite || (request.deleted_files == 0 && request.deleted_rows == 0)), "invalid deletion counts/mode");
    uri(request.previous_metadata_uri); uri(request.manifest_list_uri);
    const std::string prefix = "WITH metadata AS (SELECT " + sql_string(previous_json) + "::JSON AS doc) ";
    const auto scalar = [&](const std::string &query) {
        std::string value;
        size_t rows = 0;
        executor.query(prefix + query, [&](duckdb_data_chunk chunk) {
            rows += duckdb_data_chunk_get_size(chunk);
            require(rows == 1, "expected one metadata value");
            auto vector = duckdb_data_chunk_get_vector(chunk, 0);
            auto validity = duckdb_vector_get_validity(vector);
            require(!validity || duckdb_validity_row_is_valid(validity, 0), "missing metadata value");
            auto strings = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
            value.assign(duckdb_string_t_data(strings), duckdb_string_t_length(strings[0]));
            return true;
        });
        require(rows == 1, "missing metadata row");
        return value;
    };
    const auto field = [&](const std::string &name) {
        return scalar("SELECT json_extract_string(doc," + sql_string("$.\"" + name + "\"") + ") FROM metadata");
    };
    const auto number = [&](const std::string &name) {
        const auto path = sql_string("$.\"" + name + "\"");
        const auto kind = scalar("SELECT json_type(doc," + path + ") FROM metadata");
        require(kind == "UBIGINT" || kind == "BIGINT", "integer field has wrong JSON type");
        const auto value = field(name);
        int64_t result = 0;
        const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
        require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size() && result >= 0, "invalid metadata integer");
        return result;
    };
    require(scalar("SELECT json_type(doc) FROM metadata") == "OBJECT", "expected JSON object");
    require(scalar("SELECT CAST(count(*) AS VARCHAR) FROM (SELECT fullkey FROM metadata, json_tree(doc) GROUP BY fullkey HAVING count(*) > 1)") == "0",
        "duplicate JSON keys");
    require(number("format-version") == 2, "only format v2 supported");
    require(field("table-uuid") == request.table_id, "table UUID mismatch");
    require(number("last-sequence-number") == request.expected_sequence_number, "stale sequence number");
    const auto updated = number("last-updated-ms");
    require(request.timestamp_ms >= updated, "timestamp moves backwards");
    const auto schema_id = number("current-schema-id");
    require(scalar("SELECT CAST(json_type(doc,'$.schemas')='ARRAY' AND json_array_length(doc,'$.schemas')=1 "
        "AND json_extract(doc,'$.schemas[0].\"schema-id\"')=json_extract(doc,'$.\"current-schema-id\"') AS VARCHAR) FROM metadata") == "true",
        "schema evolution is unsupported");
    require(scalar("SELECT CAST(json_type(doc,'$.\"partition-specs\"')='ARRAY' AND json_array_length(doc,'$.\"partition-specs\"')=1 "
        "AND json_type(doc,'$.\"partition-specs\"[0].fields')='ARRAY' AND json_array_length(doc,'$.\"partition-specs\"[0].fields')=0 "
        "AND json_extract(doc,'$.\"partition-specs\"[0].\"spec-id\"')=json_extract(doc,'$.\"default-spec-id\"') AS VARCHAR) FROM metadata") == "true",
        "partitioning or partition evolution is unsupported");
    const auto current = scalar("SELECT COALESCE(json_extract_string(doc,'$.\"current-snapshot-id\"'),'0') FROM metadata");
    require((request.expected_snapshot_id == 0 && (current == "0" || current == "-1")) ||
        (request.expected_snapshot_id > 0 && number("current-snapshot-id") == request.expected_snapshot_id), "stale snapshot ID");
    for (const auto &name : {"snapshots", "snapshot-log", "metadata-log"}) {
        const auto path = sql_string(std::string("$.\"") + name + "\"");
        require(scalar("SELECT CAST(json_type(doc," + path + ") IS NULL OR (json_type(doc," + path +
            ")='ARRAY' AND json_array_length(doc," + path + ")<=10000) AS VARCHAR) FROM metadata") == "true", "invalid history array");
    }
    const auto snapshot_count = [&](const std::string &predicate) {
        return scalar("SELECT CAST(count(*) AS VARCHAR) FROM metadata, json_each(doc,'$.snapshots') s WHERE " + predicate);
    };
    require(snapshot_count("json_extract_string(s.value,'$.\"snapshot-id\"')=" + sql_string(std::to_string(request.snapshot_id))) == "0",
        "snapshot ID already exists");
    require(snapshot_count("true") == "0" || request.expected_snapshot_id != 0, "empty head with snapshot history unsupported");
    if (request.expected_snapshot_id > 0)
        require(snapshot_count("json_extract_string(s.value,'$.\"snapshot-id\"')=" + sql_string(current)) == "1", "head snapshot missing or ambiguous");
    require(scalar("SELECT CAST(json_type(doc,'$.refs') IS NULL OR json_type(doc,'$.refs')='OBJECT' AS VARCHAR) FROM metadata") == "true", "invalid refs");
    require(scalar("SELECT CAST(json_type(doc,'$.refs.main') IS NULL OR (json_type(doc,'$.refs.main')='OBJECT' "
        "AND json_extract_string(doc,'$.refs.main.type')='branch' AND json_extract_string(doc,'$.refs.main.\"snapshot-id\"')=" +
        sql_string(current) + ") AS VARCHAR) FROM metadata") == "true", "main reference differs from head");
    const auto new_id = std::to_string(request.snapshot_id), timestamp = std::to_string(request.timestamp_ms);
    const auto sequence = std::to_string(request.expected_sequence_number + 1);
    const auto snapshot = scalar("SELECT json_object('snapshot-id'," + new_id +
        (request.expected_snapshot_id ? ",'parent-snapshot-id'," + std::to_string(request.expected_snapshot_id) : "") +
        ",'sequence-number'," + sequence + ",'timestamp-ms'," + timestamp +
        ",'manifest-list'," + sql_string(request.manifest_list_uri) + ",'schema-id'," + std::to_string(schema_id) +
        ",'summary',json_object('operation'," + sql_string(request.overwrite ? "overwrite" : "append") + ",'added-data-files'," + sql_string(std::to_string(request.added_files)) +
        ",'added-records'," + sql_string(std::to_string(request.added_rows)) +
        (request.overwrite ? ",'deleted-data-files'," + sql_string(std::to_string(request.deleted_files)) +
            ",'deleted-records'," + sql_string(std::to_string(request.deleted_rows)) : "") + ")) FROM metadata");
    const auto append_array = [&](const std::string &name, const std::string &entry) {
        const auto array = scalar("SELECT CAST(COALESCE(json_extract(doc," + sql_string("$.\"" + name + "\"") + "),'[]'::JSON) AS VARCHAR) FROM metadata");
        const auto length = scalar("SELECT CAST(COALESCE(json_array_length(doc," + sql_string("$.\"" + name + "\"") + "),0) AS VARCHAR) FROM metadata");
        auto result = array;
        result.pop_back();
        if (length != "0") result += ',';
        return result + entry + ']';
    };
    const auto snapshots = append_array("snapshots", snapshot);
    const auto log = append_array("snapshot-log", "{\"timestamp-ms\":" + timestamp + ",\"snapshot-id\":" + new_id + "}");
    const auto previous = scalar("SELECT json_object('timestamp-ms'," + std::to_string(updated) + ",'metadata-file'," +
        sql_string(request.previous_metadata_uri) + ") FROM metadata");
    const auto metadata_log = append_array("metadata-log", previous);
    // Merge only the changed fields. Arrays replace arrays; refs.main merges its
    // new head while retaining branch retention settings and unrelated references.
    const auto result = scalar("SELECT json_merge_patch(doc,json_object('last-sequence-number'," + sequence +
        ",'last-updated-ms'," + timestamp + ",'current-snapshot-id'," + new_id +
        ",'snapshots',json(" + sql_string(snapshots) + "),'snapshot-log',json(" + sql_string(log) +
        "),'metadata-log',json(" + sql_string(metadata_log) + "),'refs',json_object('main',json_object('snapshot-id'," +
        new_id + ",'type','branch')))) FROM metadata");
    require(result.size() <= 8388608, "result exceeds metadata size limit");
    return result;
}
} // namespace cspark
