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
TableDefinition discover_parquet_table(const std::vector<fs::path> &files) {
    if (files.empty() || files.size() > 10000) throw std::invalid_argument("invalid table file count");
    Temporary temporary;
    DuckDBExecutor executor((temporary.path / "spill").string());
    TableDefinition result;
    result.schema.clear();
    std::set<fs::path> inspected;
    std::map<fs::path, TableStatistics> statistics;
    result.statistics = TableStatistics{};
    for (const auto &file : files) {
        if (file.empty()) throw std::invalid_argument("empty table path");
        const auto path = fs::absolute(file).lexically_normal();
        if (!fs::is_regular_file(path)) throw std::invalid_argument("missing table file: " + path.string());
        result.files.push_back(path);
        if (!statistics.count(path)) statistics.emplace(path, parquet_statistics(executor, path.string()));
        result.file_statistics.emplace(path.string(), statistics.at(path));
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
