#include "cspark/table/iceberg_write.hpp"
#include "cspark/storage/s3_write.hpp"
#include <limits>
#include <set>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(std::string("Iceberg data writer: ") + message);
}
std::string text(duckdb_data_chunk chunk, idx_t column, idx_t row) {
    const auto vector = duckdb_data_chunk_get_vector(chunk, column);
    const auto validity = duckdb_vector_get_validity(vector);
    require(!validity || duckdb_validity_row_is_valid(validity, row), "missing result field");
    auto values = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return {duckdb_string_t_data(&values[row]), duckdb_string_t_length(values[row])};
}
void check_schema(const Schema &schema) {
    validate_schema(schema);
    for (const auto &column : schema)
        require(column.id <= INT32_MAX, "Iceberg field ID exceeds signed int");
}
std::string schema_json(DuckDBExecutor &executor, const Schema &schema, int32_t schema_id) {
    std::string fields;
    for (const auto &column : schema) {
        if (!fields.empty()) fields += ',';
        std::string type;
        switch (column.type.kind) {
        case TypeKind::BigInt: type = "long"; break;
        case TypeKind::SmallInt:throw std::invalid_argument("Iceberg has no SMALLINT source type");
        case TypeKind::Blob:throw std::invalid_argument("Iceberg writes of BLOB are not supported yet");
        case TypeKind::Timestamp:throw std::invalid_argument("Iceberg writes of TIMESTAMP are not supported yet");
        case TypeKind::Time:throw std::invalid_argument("Iceberg writes of TIME are not supported yet");
        case TypeKind::TinyInt:throw std::invalid_argument("Iceberg writes of TINYINT are not supported yet");
        case TypeKind::UTinyInt:throw std::invalid_argument("Iceberg writes of UTINYINT are not supported yet");
        case TypeKind::USmallInt:throw std::invalid_argument("Iceberg writes of USMALLINT are not supported yet");
        case TypeKind::UInteger:throw std::invalid_argument("Iceberg writes of UINTEGER are not supported yet");
        case TypeKind::UBigInt:throw std::invalid_argument("Iceberg writes of UBIGINT are not supported yet");
        case TypeKind::TimestampTz:throw std::invalid_argument("Iceberg writes of TIMESTAMP WITH TIME ZONE are not supported yet");
        case TypeKind::Uuid:throw std::invalid_argument("Iceberg writes of UUID are not supported yet");
        case TypeKind::Float:throw std::invalid_argument("Iceberg writes of FLOAT are not supported yet");
        case TypeKind::Double: case TypeKind::Date: case TypeKind::Integer:
            throw std::invalid_argument("Iceberg writes of DOUBLE/DATE/INTEGER are not supported yet");
        case TypeKind::Boolean: type = "boolean"; break;
        case TypeKind::Varchar: type = "string"; break;
        case TypeKind::Decimal: type = "decimal(" + std::to_string(column.type.precision) + "," + std::to_string(column.type.scale) + ")"; break;
        }
        fields += "json_object('id'," + std::to_string(column.id) + ",'name'," + sql_string(column.name) +
            ",'required'," + (column.nullable ? "false" : "true") + ",'type'," + sql_string(type) + ')';
    }
    std::string result;
    executor.query("SELECT json_object('type','struct','schema-id'," + std::to_string(schema_id) +
        ",'fields',json_array(" + fields + "))", [&](duckdb_data_chunk chunk) {
        require(duckdb_data_chunk_get_size(chunk) == 1, "expected schema JSON scalar");
        result = text(chunk, 0, 0); return true;
    });
    return result;
}
int64_t inspect_parquet(DuckDBExecutor &executor, const Schema &schema, const std::string &path) {
    check_schema(schema);
    size_t ordinal = 0;
    executor.query("DESCRIBE SELECT * FROM read_parquet(" + sql_string(path) + ")", [&](duckdb_data_chunk chunk) {
        for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
            require(ordinal < schema.size() && text(chunk, 0, row) == schema[ordinal].name &&
                text(chunk, 1, row) == type_sql(schema[ordinal].type), "Parquet schema mismatch");
            ++ordinal;
        }
        return true;
    });
    require(ordinal == schema.size(), "Parquet column count mismatch");
    const auto scan = "read_parquet(" + sql_string(path) + ")";
    std::string invalid = "false";
    for (const auto &column : schema)
        if (!column.nullable) invalid += " OR " + sql_identifier(column.name) + " IS NULL";
    int64_t rows = -1;
    executor.query("SELECT COUNT(*)::BIGINT, COUNT(*) FILTER (WHERE " + invalid + ")::BIGINT FROM " + scan,
        [&](duckdb_data_chunk chunk) {
            require(duckdb_data_chunk_get_size(chunk) == 1, "expected row count");
            rows = static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)))[0];
            require(static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 1)))[0] == 0,
                "NULL in required column");
            return true;
        });
    require(rows >= 0, "missing row count");
    ordinal = 0;
    executor.query("SELECT name, CAST(field_id AS VARCHAR) FROM parquet_schema(" + sql_string(path) +
        ") WHERE type IS NOT NULL", [&](duckdb_data_chunk chunk) {
        for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
            require(ordinal < schema.size() && text(chunk, 0, row) == schema[ordinal].name &&
                text(chunk, 1, row) == std::to_string(schema[ordinal].id), "Parquet field ID mismatch");
            ++ordinal;
        }
        return true;
    });
    require(ordinal == schema.size(), "Parquet column count mismatch");
    return rows;
}

}
IcebergDataFile write_iceberg_parquet(DuckDBExecutor &executor, const std::string &select_sql,
    const Schema &schema, const std::filesystem::path &staging, const std::filesystem::path &destination) {
    check_schema(schema);
    require(!select_sql.empty(), "empty SELECT fragment");
    std::string ids;
    for (const auto &column : schema) {
        if (!ids.empty()) ids += ',';
        ids += sql_identifier(column.name) + ':' + std::to_string(column.id);
    }
    // No coercion: mismatching types/names are rejected, rather than silently
    // truncating decimal values or changing the table's column interpretation.
    size_t ordinal = 0;
    executor.query("DESCRIBE SELECT * FROM (" + select_sql + ") cspark_input", [&](duckdb_data_chunk chunk) {
        for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
            require(ordinal < schema.size() && text(chunk, 0, row) == schema[ordinal].name &&
                text(chunk, 1, row) == type_sql(schema[ordinal].type), "SELECT schema mismatch");
            ++ordinal;
        }
        return true;
    });
    require(ordinal == schema.size(), "SELECT column count mismatch");
    executor.query("COPY (SELECT * FROM (" + select_sql + ") cspark_input) TO " + sql_string(staging.string()) +
        " (FORMAT PARQUET, FIELD_IDS {" + ids + "})");
    const auto rows = inspect_parquet(executor, schema, staging.string());
    require(std::filesystem::file_size(staging) <= static_cast<uint64_t>(INT64_MAX), "data file too large");
    const auto receipt = publish_local_file(staging, destination);
    return {receipt.path.string(), rows, static_cast<int64_t>(receipt.bytes)};
}
IcebergDataFile import_iceberg_parquet(DuckDBExecutor &executor, const Schema &schema,
    const std::filesystem::path &source, const std::filesystem::path &destination,
    int64_t expected_rows, const FileFingerprint &expected) {
    require(expected_rows >= 0 && expected.bytes > 0 && expected.bytes <= static_cast<uint64_t>(INT64_MAX) &&
        expected.sha256.size() == 64 && expected.sha256.find_first_not_of("0123456789abcdef") == std::string::npos,
        "invalid expected data descriptor");
    const auto matches = [&](const FileFingerprint &actual) {
        return actual.bytes == expected.bytes && actual.sha256 == expected.sha256;
    };
    require(matches(fingerprint_local_file(source)), "selected data fingerprint mismatch");
    const auto rows = inspect_parquet(executor, schema, source.string());
    require(rows == expected_rows, "selected data row count mismatch");
    require(matches(fingerprint_local_file(source)), "selected data changed during validation");
    const auto receipt = publish_local_file(source, destination);
    if (!matches(fingerprint_local_file(destination)))
        throw PublicationUncertain("Iceberg data import: published bytes differ; retain and reconcile destination");
    return {receipt.path.string(), rows, static_cast<int64_t>(receipt.bytes)};
}
IcebergDataFile inspect_published_iceberg_parquet(DuckDBExecutor &executor, const Schema &schema,
    const std::string &uri, int64_t expected_rows, const FileFingerprint &expected) {
    require(expected_rows >= 0 && expected.bytes > 0, "invalid published data descriptor");
    require(verify_s3_receipt(uri, expected), "published data fingerprint mismatch");
    const auto rows = inspect_parquet(executor, schema, uri);
    require(rows == expected_rows, "published data row count mismatch");
    require(verify_s3_receipt(uri, expected), "published data changed during validation");
    return {uri, rows, static_cast<int64_t>(expected.bytes)};
}
IcebergManifest write_iceberg_data_manifest(DuckDBExecutor &executor, const Schema &schema,
    int32_t schema_id, int32_t spec_id, int64_t snapshot_id, int64_t sequence_number,
    const std::vector<IcebergDataFile> &files, const std::filesystem::path &staging,
    const std::filesystem::path &destination, const std::vector<IcebergDeletedDataFile> &deleted) {
    check_schema(schema);
    require(schema_id >= 0 && spec_id >= 0 && snapshot_id > 0 && sequence_number > 0,
        "invalid manifest identity");
    require(!files.empty() && files.size() <= 10000 && deleted.size() <= 10000 - files.size(), "manifest requires 1..10000 data files");
    std::set<std::string> unique;
    int64_t rows = 0;
    std::string values;
    for (const auto &file : files) {
        require(!file.path.empty() && file.path.size() <= 16384 && file.path.find('\0') == std::string::npos &&
            unique.insert(file.path).second && file.bytes > 0 && file.rows >= 0, "invalid/duplicate data descriptor");
        require(file.rows <= INT64_MAX - rows, "manifest row count overflow");
        rows += file.rows;
        if (!values.empty()) values += ',';
        values += '(' + sql_string(file.path) + "::VARCHAR," + std::to_string(file.rows) + "::BIGINT," +
            std::to_string(file.bytes) + "::BIGINT,1::INTEGER,NULL::BIGINT,NULL::BIGINT)";
    }
    int64_t deleted_rows = 0;
    for (const auto &entry : deleted) {
        const auto &file = entry.file;
        require(!file.path.empty() && file.path.size() <= 16384 && file.path.find('\0') == std::string::npos &&
            unique.insert(file.path).second && file.bytes > 0 && file.rows >= 0, "invalid/duplicate deleted descriptor");
        require(entry.sequence_number >= 0 && entry.file_sequence_number >= 0 &&
            entry.sequence_number <= entry.file_sequence_number && entry.file_sequence_number < sequence_number,
            "invalid original sequence numbers");
        require(file.rows <= INT64_MAX - deleted_rows, "deleted row count overflow");
        deleted_rows += file.rows;
        values += ",(" + sql_string(file.path) + "::VARCHAR," + std::to_string(file.rows) + "::BIGINT," +
            std::to_string(file.bytes) + "::BIGINT,2::INTEGER," + std::to_string(entry.sequence_number) +
            "::BIGINT," + std::to_string(entry.file_sequence_number) + "::BIGINT)";
    }
    const auto required = [](int id) { return "{__duckdb_field_id:" + std::to_string(id) + ",__duckdb_nullable:false}"; };
    const std::string fields = "{status:" + required(0) + ",snapshot_id:1,sequence_number:3,file_sequence_number:4,"
        "data_file:{__duckdb_field_id:2,__duckdb_nullable:false,content:" + required(134) +
        ",file_path:" + required(100) + ",file_format:" + required(101) + ",partition:" + required(102) +
        ",record_count:" + required(103) + ",file_size_in_bytes:" + required(104) + "}}";
    executor.query("COPY (SELECT status," + std::to_string(snapshot_id) +
        "::BIGINT AS snapshot_id,sequence_number,file_sequence_number,"
        "{content:0::INTEGER,file_path:path,file_format:'PARQUET',partition:{__duckdb_empty_struct_marker:NULL::INTEGER},"
        "record_count:rows,file_size_in_bytes:bytes} AS data_file FROM (VALUES " + values + ") f(path,rows,bytes,status,sequence_number,file_sequence_number)) TO " +
        sql_string(staging.string()) + " (FORMAT AVRO, ROOT_NAME 'manifest_entry', FIELD_IDS " + fields +
        ", METADATA {'schema':" + sql_string(schema_json(executor, schema, schema_id)) +
        ",'schema-id':" + sql_string(std::to_string(schema_id)) + ",'partition-spec':'[]','partition-spec-id':" +
        sql_string(std::to_string(spec_id)) + ",'format-version':'2','content':'data'})");
    require(std::filesystem::file_size(staging) <= static_cast<uint64_t>(INT64_MAX), "manifest too large");
    const auto receipt = publish_local_file(staging, destination);
    return {receipt.path.string(), static_cast<int64_t>(receipt.bytes), spec_id, sequence_number, sequence_number,
        snapshot_id, static_cast<int32_t>(files.size()), 0, static_cast<int32_t>(deleted.size()), rows, 0, deleted_rows};
}
} // namespace cspark
