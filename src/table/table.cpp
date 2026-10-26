#include "cspark/table/table.hpp"
#include "cspark/executor/executor.hpp"
#include <charconv>
#include <cstdlib>
#include <unistd.h>
#include <set>
#include <map>
#include <limits>
#include <stdexcept>

namespace cspark {
namespace fs = std::filesystem;
namespace {
std::string text_at(duckdb_vector vector, idx_t row) {
    auto validity = duckdb_vector_get_validity(vector);
    if (validity && !duckdb_validity_row_is_valid(validity, row)) throw std::runtime_error("NULL in Parquet schema");
    auto values = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return {duckdb_string_t_data(&values[row]), duckdb_string_t_length(values[row])};
}
DataType parse_type(const std::string &text) {
    if (text == "BIGINT") return {};
    if (text == "DATE") return {TypeKind::Date};
    if (text == "UUID") return {TypeKind::Uuid};
    if (text == "BLOB") return {TypeKind::Blob};
    if (text == "TIMESTAMP") return {TypeKind::Timestamp};
    if (text == "TIME") return {TypeKind::Time};
    if (text == "TINYINT") return {TypeKind::TinyInt};
    if (text == "UTINYINT") return {TypeKind::UTinyInt};
    if (text == "USMALLINT") return {TypeKind::USmallInt};
    if (text == "UINTEGER") return {TypeKind::UInteger};
    if (text == "UBIGINT") return {TypeKind::UBigInt};
    if (text == "TIMESTAMP WITH TIME ZONE") return {TypeKind::TimestampTz};
    if (text == "FLOAT" || text == "REAL") return {TypeKind::Float};
    if (text == "DOUBLE") return {TypeKind::Double};
    if (text == "SMALLINT") return {TypeKind::SmallInt};
    if (text == "INTEGER") return {TypeKind::Integer};
    if (text == "VARCHAR") return {TypeKind::Varchar};
    if (text == "BOOLEAN") return {TypeKind::Boolean};
    if (text.rfind("DECIMAL(", 0) == 0 && text.back() == ')') {
        const auto comma = text.find(',', 8);
        if (comma != std::string::npos) {
            uint32_t precision = 0, scale = 0;
            const auto p = std::from_chars(text.data() + 8, text.data() + comma, precision);
            const auto s = std::from_chars(text.data() + comma + 1, text.data() + text.size() - 1, scale);
            if (p.ec == std::errc{} && s.ec == std::errc{} && p.ptr == text.data() + comma && s.ptr == text.data() + text.size() - 1) {
                DataType type{TypeKind::Decimal, precision, scale}; type_sql(type); return type;
            }
        }
    }
    throw std::invalid_argument("unsupported Parquet type: " + text);
}
struct Temporary {
    fs::path path;
    Temporary() {
        auto pattern = (fs::temp_directory_path() / "cspark-schema-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("cannot create schema inspection directory");
        path = pattern;
    }
    ~Temporary() { std::error_code error; fs::remove_all(path, error); }
};
}
TableStatistics parquet_statistics(DuckDBExecutor &executor, const std::string &location) {
    TableStatistics result;
    size_t records = 0;
    executor.query("SELECT CAST(num_rows AS VARCHAR), CAST(file_size_bytes AS VARCHAR) FROM parquet_file_metadata(" +
        sql_string(location) + ")", [&](duckdb_data_chunk chunk) {
        for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
            if (++records != 1) throw std::runtime_error("expected one Parquet footer");
            const auto value = [&](idx_t column) {
                const auto text = text_at(duckdb_data_chunk_get_vector(chunk, column), row);
                uint64_t number = 0;
                const auto parsed = std::from_chars(text.data(), text.data() + text.size(), number);
                if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size()) throw std::runtime_error("invalid Parquet statistics");
                return number;
            };
            result.rows = value(0); result.data_bytes = value(1);
        }
        return true;
    });
    if (records != 1 || !result.data_bytes) throw std::runtime_error("missing Parquet statistics");
    return result;
}
void add_statistics(TableStatistics &total, const TableStatistics &file) {
    if (file.rows > UINT64_MAX - total.rows || file.data_bytes > UINT64_MAX - total.data_bytes)
        throw std::runtime_error("table statistics overflow");
    total.rows += file.rows; total.data_bytes += file.data_bytes;
}
std::vector<ParquetRowGroup> parquet_row_groups(DuckDBExecutor &executor, const std::string &location, uint64_t expected_rows, uint64_t max_groups) {
    if (max_groups > 10000) throw std::invalid_argument("row-group budget exceeds limit");
    if (!max_groups) return {};
    std::vector<ParquetRowGroup> groups;
    uint64_t row_start = 0;
    uint64_t group_count = 0;
    // parquet_metadata emits one record per column, so aggregate columns once
    // per group. Never infer row offsets from compressed byte offsets.
    executor.query("SELECT CAST(row_group_id AS VARCHAR), CAST(MIN(row_group_num_rows) AS VARCHAR), "
        "CAST(MAX(row_group_num_rows) AS VARCHAR), CAST(SUM(total_compressed_size) AS VARCHAR) "
        "FROM parquet_metadata(" + sql_string(location) + ") GROUP BY row_group_id ORDER BY row_group_id",
        [&](duckdb_data_chunk chunk) {
            for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                const auto value = [&](idx_t column) {
                    const auto text = text_at(duckdb_data_chunk_get_vector(chunk, column), row);
                    uint64_t number = 0;
                    const auto parsed = std::from_chars(text.data(), text.data() + text.size(), number);
                    if (parsed.ec != std::errc{} || parsed.ptr != text.data() + text.size())
                        throw std::runtime_error("invalid Parquet row group metadata");
                    return number;
                };
                const auto id = value(0), rows = value(1), max_rows = value(2), bytes = value(3);
                if (id != group_count++ || rows != max_rows ||
                    rows > uint64_t(INT64_MAX) - row_start)
                    throw std::runtime_error("invalid Parquet row groups");
                if (group_count <= max_groups) groups.push_back({row_start, rows, bytes});
                row_start += rows;
            }
            return true;
        });
    if (row_start != expected_rows) throw std::runtime_error("Parquet row groups differ from fixed row count");
    // Too much split metadata falls back to a whole-file scan, rather than
    // rejecting a previously readable source or growing planning state unbound.
    if (group_count > max_groups) groups.clear();
    return groups;
}
std::vector<ParquetRowGroup> parquet_row_groups(const fs::path &file, uint64_t expected_rows, uint64_t max_groups) {
    if (max_groups > 10000) throw std::invalid_argument("row-group budget exceeds limit");
    if (!max_groups) return {};
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    return parquet_row_groups(executor, file.string(), expected_rows, max_groups);
}
void collect_local_row_groups(TableDefinition &source, uint64_t max_groups) {
    if (max_groups > 10000 || source.files.size() > 10000 || !source.object_uris.empty() || !source.file_row_groups.empty())
        throw std::invalid_argument("invalid local row-group collection");
    if (!max_groups || source.files.empty()) return;
    // Validate all fixed identities before opening a metadata session. Even
    // files after budget exhaustion retain their original statistics contract.
    for (const auto &file : source.files)
        if (file.empty() || !source.file_statistics.count(file.string()))
            throw std::invalid_argument("missing fixed local file statistics");
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    std::map<std::string, std::vector<ParquetRowGroup>> collected;
    std::set<fs::path> inspected;
    for (const auto &file : source.files) {
        if (!max_groups) break;
        if (!inspected.insert(file).second) continue;
        auto groups = parquet_row_groups(executor, file.string(), source.file_statistics.at(file.string()).rows, max_groups);
        if (groups.size() > 1) {
            max_groups -= groups.size();
            collected.emplace(file.string(), std::move(groups));
        }
    }
    source.file_row_groups = std::move(collected);
}
TableDefinition discover_parquet_table(const std::vector<fs::path> &files) {
    if (files.empty() || files.size() > 10000) throw std::invalid_argument("invalid table file count");
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    TableDefinition result;
    result.schema.clear();
    std::set<fs::path> inspected;
    std::map<fs::path, TableStatistics> statistics;
    result.statistics = TableStatistics{};
    uint64_t remaining_groups = 10000;
    for (const auto &file : files) {
        if (file.empty()) throw std::invalid_argument("empty table path");
        const auto path = fs::absolute(file).lexically_normal();
        if (!fs::is_regular_file(path)) throw std::invalid_argument("missing table file: " + path.string());
        result.files.push_back(path);
        if (!statistics.count(path)) statistics.emplace(path, parquet_statistics(executor, path.string()));
        result.file_statistics.emplace(path.string(), statistics.at(path));
        if (!inspected.count(path) && remaining_groups) {
            auto groups = parquet_row_groups(executor, path.string(), statistics.at(path).rows, remaining_groups);
            if (groups.size() > 1) {
                remaining_groups -= groups.size();
                result.file_row_groups.emplace(path.string(), std::move(groups));
            }
        }
        add_statistics(*result.statistics, statistics.at(path));
        if (!inspected.insert(path).second) continue; // Preserve bag input multiplicity, inspect once.
        Schema schema;
        executor.query("DESCRIBE SELECT * FROM read_parquet(" + sql_string(path.string()) + ")", [&](duckdb_data_chunk chunk) {
            for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
                schema.push_back({static_cast<uint32_t>(schema.size() + 1),
                    text_at(duckdb_data_chunk_get_vector(chunk, 0), row),
                    parse_type(text_at(duckdb_data_chunk_get_vector(chunk, 1), row)), true});
            }
            return true;
        });
        validate_schema(schema);
        if (result.schema.empty()) result.schema = std::move(schema);
        else if (result.schema != schema) throw std::invalid_argument("inconsistent Parquet schema: " + path.string());
    }
    return result;
}
} // namespace cspark
