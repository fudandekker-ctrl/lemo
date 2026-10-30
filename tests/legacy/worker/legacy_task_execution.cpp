#include "../../../src/worker/task_computation.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/common/schema.hpp"
#include <cstdlib>
#include <stdexcept>

namespace cspark::worker_detail {
namespace fs = std::filesystem;
namespace {
std::string text_at(duckdb_vector vector, idx_t row) {
    auto validity = duckdb_vector_get_validity(vector);
    if (validity && !duckdb_validity_row_is_valid(validity, row)) throw std::runtime_error("NULL schema value");
    auto values = static_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    return {duckdb_string_t_data(&values[row]), duckdb_string_t_length(values[row])};
}

void check_schema(DuckDBExecutor &executor, const std::string &select,
                  const Schema &expected) {
    size_t columns = 0;
    executor.query("DESCRIBE " + select, [&](duckdb_data_chunk chunk) {
        for (idx_t row = 0; row < duckdb_data_chunk_get_size(chunk); ++row) {
            if (columns >= expected.size() ||
                text_at(duckdb_data_chunk_get_vector(chunk, 0), row) != expected[columns].name ||
                text_at(duckdb_data_chunk_get_vector(chunk, 1), row) != type_sql(expected[columns].type)) {
                throw std::runtime_error("task input/output schema mismatch");
            }
            ++columns;
        }
        return true;
    });
    if (columns != expected.size()) throw std::runtime_error("invalid task schema column count");
}

uint64_t row_count(DuckDBExecutor &executor, const std::string &select) {
    uint64_t rows = 0;
    executor.query("SELECT COUNT(*)::UBIGINT FROM (" + select + ") AS counted", [&](duckdb_data_chunk chunk) {
        rows = *static_cast<uint64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
        return true;
    });
    return rows;
}
void check_nullability(DuckDBExecutor &executor, const std::string &view, const Schema &schema) {
    std::string condition;
    for (const auto &field : schema) if (!field.nullable) {
        if (!condition.empty()) condition += " OR ";
        condition += sql_identifier(field.name) + " IS NULL";
    }
    if (!condition.empty() && row_count(executor, "SELECT * FROM " + view + " WHERE " + condition + " LIMIT 1"))
        throw std::runtime_error("NULL violates task schema contract");
}
} // namespace

std::vector<OutputFile> execute_legacy_task(const TaskSpec &spec, DuckDBExecutor &executor,
    const std::vector<std::string> &locations, const fs::path &temporary) {
    if (spec.operation == TaskOperation::LocalPlan)
        throw std::invalid_argument("fragment passed to SQL compatibility execution");
    if (spec.operation == TaskOperation::HashProject && DuckDBExecutor::version() != "v2.0.0")
        throw std::runtime_error("hash protocol requires DuckDB v2.0.0 on every worker");
    const auto &committed = spec.output_directory;
    std::vector<OutputFile> outputs;
    auto view = [&](const std::string &name, size_t begin, size_t end) {
        if (spec.inputs[begin].empty) {
            std::string sql = "CREATE TEMP VIEW " + name + " AS SELECT ";
            for (size_t i = 0; i < spec.legacy.input_schema.size(); ++i) {
                if (i) sql += ", ";
                const auto &column = spec.legacy.input_schema[i];
                sql += "CAST(NULL AS " + type_sql(column.type) + ") AS " + sql_identifier(column.name);
            }
            executor.query(sql + " WHERE false"); return;
        }
        std::string source = "read_parquet([";
        for (size_t i = begin; i < end; ++i) {
            if (i != begin) source += ",";
            source += sql_string(locations[i]);
        }
        executor.query("CREATE TEMP VIEW " + name + " AS SELECT * FROM " + source + "])");
    };
    const bool generic = explicit_schema(spec.operation);
    const bool join = joins_inputs(spec.operation);
    const bool rows = spec.operation == TaskOperation::PartitionRows;
    const bool partial = partitions_output(spec.operation);
    const auto raw = raw_schema();
    if (join) {
        view("left_input", 0, spec.legacy.left_input_count);
        view("right_input", spec.legacy.left_input_count, spec.inputs.size());
        check_schema(executor, "SELECT * FROM left_input", generic ? spec.legacy.input_schema : raw);
        check_schema(executor, "SELECT * FROM right_input", generic ? spec.legacy.right_input_schema : raw);
        if (generic) {
            check_nullability(executor, "left_input", spec.legacy.input_schema);
            check_nullability(executor, "right_input", spec.legacy.right_input_schema);
        }
    } else {
        view("input", 0, spec.inputs.size());
        if (generic) {
            check_schema(executor, "SELECT * FROM input", spec.legacy.input_schema);
            check_nullability(executor, "input", spec.legacy.input_schema);
        } else if (partial) check_schema(executor, "SELECT user_id, amount FROM input", raw);
        else check_schema(executor, "SELECT * FROM input", partial_sum_schema());
    }
    const auto profile_setting = std::getenv("CSPARK_PROFILE_TASKS");
    const bool profile = profile_setting && std::string(profile_setting) == "1";
    if (profile) {
        executor.query("SET legacy_metrics_format=true");
        executor.query("PRAGMA enable_profiling='json'");
        executor.query("SET profiling_output=" + sql_string((temporary / "compute-profile.json").string()));
    }
    try {
        executor.query("CREATE TEMP TABLE computed AS " + spec.legacy.local_sql);
    } catch (...) {
        if (profile) {
            try { executor.query("PRAGMA disable_profiling"); } catch (...) {}
        }
        throw;
    }
    if (profile) executor.query("PRAGMA disable_profiling");
    if (generic) {
        check_schema(executor, "SELECT * FROM computed", spec.legacy.output_schema);
        check_nullability(executor, "computed", spec.legacy.output_schema);
    } else if (join) check_schema(executor, "SELECT * FROM computed",
                          joined_schema());
    else if (rows) check_schema(executor, "SELECT * FROM computed", raw);
    else check_schema(executor, "SELECT * FROM computed",
                      partial ? partial_sum_schema() : total_schema());
    const uint32_t output_count = partial ? spec.legacy.partition_count : 1;
    for (uint32_t i = 0; i < output_count; ++i) {
        const auto partition = partial ? i : spec.legacy.output_partition;
        std::string select = "SELECT * FROM computed";
        if (spec.operation == TaskOperation::HashProject) {
            select += " WHERE hash(" + sql_identifier(spec.legacy.partition_key) + ") % " + std::to_string(spec.legacy.partition_count) +
                " = " + std::to_string(partition);
        } else if (partial) {
            const auto n = std::to_string(spec.legacy.partition_count);
            select += " WHERE (CASE WHEN user_id IS NULL THEN 0 ELSE ((user_id % " + n + ") + " + n +
                      ") % " + n + " END) = " + std::to_string(partition);
        }
        const auto name = "part-" + std::to_string(partition) + ".parquet";
        const auto file = temporary / name;
        std::string options = "FORMAT PARQUET";
        if (spec.operation == TaskOperation::WriteTable) {
            options += ", FIELD_IDS {";
            for (size_t column = 0; column < spec.legacy.output_schema.size(); ++column) {
                if (column) options += ',';
                options += sql_identifier(spec.legacy.output_schema[column].name) + ':' + std::to_string(spec.legacy.output_schema[column].id);
            }
            options += '}';
        }
        executor.query("COPY (" + select + ") TO " + sql_string(file.string()) + " (" + options + ")");
        outputs.push_back({partition, committed / name, row_count(executor, select), fs::file_size(file)});
    }
    return outputs;
}
} // namespace cspark::worker_detail
