#include "cspark/worker/task_execution.hpp"
#include "cspark/worker/local_plan.hpp"
#include <algorithm>
#include "cspark/protocol/task.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/storage/hdfs_bridge.hpp"
#include <cstdlib>
#include "cspark/executor/executor.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/common/schema.hpp"

#include <iostream>
#include <memory>
#include <stdexcept>

namespace cspark {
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

bool supports_input_pipeline(const TaskSpec &spec) {
    if (spec.operation != TaskOperation::LocalPlan || !spec.local_plan || spec.inputs.size() < 2 ||
        spec.input_ports.size() != 1 || spec.output_ports.size() != 1 || spec.local_plan->inputs.size() != 1 ||
        spec.local_plan->outputs.size() != 1) return false;
    for (const auto &input : spec.inputs)
        if (!input.uri.empty() || input.empty || input.range) return false;
    for (const auto &node : spec.local_plan->nodes)
        if (node.kind != LocalNodeKind::Input && node.kind != LocalNodeKind::Filter && node.kind != LocalNodeKind::Project)
            return false;
    return true;
}
void execute_task(const TaskSpec &spec, DuckDBExecutor *provided_executor, const TaskInputPipeline &pipeline) {
    validate_task_spec(spec);
    if (pipeline && !supports_input_pipeline(spec)) throw std::invalid_argument("task does not support input pipeline");
    if (spec.operation == TaskOperation::HashProject && DuckDBExecutor::version() != "v1.4.3")
        throw std::runtime_error("hash protocol requires DuckDB v1.4.3 on every worker");
    if (std::any_of(spec.inputs.begin(), spec.inputs.end(), [](const auto &input) { return input.range.has_value(); }) &&
        DuckDBExecutor::version() != "v1.4.3")
        throw std::runtime_error("Parquet range protocol requires DuckDB v1.4.3");
    for (const auto &input : spec.inputs) {
        if (pipeline || !input.uri.empty() || input.empty) continue;
        if (!fs::is_regular_file(input.path) || fs::file_size(input.path) != input.bytes) {
            throw std::runtime_error("task input missing or resized: " + input.path.string());
        }
    }
    const auto &committed = spec.output_directory;
    const fs::path temporary = committed.string() + ".tmp";
    if (fs::exists(committed) || !fs::create_directory(temporary)) {
        throw std::runtime_error("task output already exists: " + task_name(spec.identity));
    }
    // Only remove the directory created by this invocation, after statement/result
    // handles and any owned connection/bridge have unwound. Never remove shared spill.
    struct IncompleteOutput {
        fs::path path;
        bool published = false;
        ~IncompleteOutput() {
            if (!published) {
                std::error_code ignored;
                fs::remove_all(path, ignored);
            }
        }
    } incomplete{temporary};
    ResultManifest manifest{spec.identity, spec.operation, {}};
    {
        auto owned = provided_executor ? nullptr : std::make_unique<DuckDBExecutor>((temporary / "spill").string());
        auto &executor = provided_executor ? *provided_executor : *owned;
        executor.check_stopped();
        std::shared_ptr<HdfsRangeBridge> hdfs;
        struct StopRegistration {
            DuckDBExecutor &executor;
            ~StopRegistration() { executor.set_stop_handler({}); }
        } stop_registration{executor};
        bool s3 = false, has_hdfs = false;
        for (const auto &input : spec.inputs) {
            s3 |= input.uri.rfind("s3://", 0) == 0;
            has_hdfs |= input.uri.rfind("hdfs://", 0) == 0;
        }
        if (s3) configure_s3(executor);
        else if (has_hdfs) configure_httpfs(executor);
        if (has_hdfs) {
            // This HTTP hop is a task-local bridge. Retrying its stopped socket
            // delays cancellation; distributed retries belong to the scheduler.
            executor.query("SET http_retries=0");
            const auto env = [](const char *name) {
                const auto value = std::getenv(name); return std::string(value ? value : "");
            };
            hdfs = std::make_shared<HdfsRangeBridge>(WebHdfsReader(
                env("CSPARK_HDFS_ENDPOINT"), env("CSPARK_HDFS_AUTHORITY"), env("CSPARK_HDFS_USER")),
                temporary / "hdfs-spill");
            executor.set_stop_handler([hdfs] { hdfs->request_stop(); });
        }
        std::vector<std::string> locations;
        for (const auto &input : spec.inputs) {
            locations.push_back(input.uri.rfind("hdfs://", 0) == 0 ? hdfs->location(input.uri) :
                (input.uri.empty() ? input.path.string() : input.uri));
        }
        if (spec.operation == TaskOperation::LocalPlan) {
            std::vector<LocalInputBinding> bindings;
            for (const auto &port : spec.input_ports) {
                LocalInputBinding binding; binding.port = port.port;
                for (auto index : port.inputs) {
                    if (spec.inputs[index].empty) binding.empty = true;
                    else {
                        binding.locations.push_back(locations[index]);
                        binding.ranges.push_back(spec.inputs[index].range);
                    }
                }
                bindings.push_back(std::move(binding));
            }
            for (const auto &port : spec.output_ports) {
                executor.check_stopped();
                auto output = std::find_if(spec.local_plan->outputs.begin(), spec.local_plan->outputs.end(), [&](const auto &o) { return o.id == port.port; });
                auto node = std::find_if(spec.local_plan->nodes.begin(), spec.local_plan->nodes.end(), [&](const auto &n) { return n.id == output->node; });
                auto writer = std::make_shared<ShuffleWriter>(executor, node->schema, port, temporary, committed);
                executor.set_stop_handler([hdfs, writer] {
                    if (hdfs) hdfs->request_stop();
                    writer->request_stop();
                });
                struct WriterRegistration {
                    DuckDBExecutor &executor;
                    std::shared_ptr<HdfsRangeBridge> hdfs;
                    ~WriterRegistration() {
                        executor.set_stop_handler([bridge = hdfs] { if (bridge) bridge->request_stop(); });
                    }
                } writer_registration{executor, hdfs};
                const auto execute_bindings = [&](const std::vector<LocalInputBinding> &inputs) {
                    execute_local_output(*spec.local_plan, inputs, port.port, executor, temporary, [&](duckdb_data_chunk chunk) {
                        writer->append(chunk);
                        return true;
                    });
                };
                if (pipeline) {
                    pipeline([&](const TaskInput &input) {
                        executor.check_stopped();
                        if (!fs::is_regular_file(input.path) || fs::file_size(input.path) != input.bytes)
                            throw std::runtime_error("pipeline input missing or resized: " + input.path.string());
                        execute_bindings({{spec.input_ports.front().port, {input.path.string()}, false}});
                    });
                } else execute_bindings(bindings);
                const auto outputs = writer->finish();
                manifest.outputs.insert(manifest.outputs.end(), outputs.begin(), outputs.end());
            }
            executor.check_stopped();
        } else {
        auto view = [&](const std::string &name, size_t begin, size_t end) {
            if (spec.inputs[begin].empty) {
                std::string sql = "CREATE TEMP VIEW " + name + " AS SELECT ";
                for (size_t i = 0; i < spec.input_schema.size(); ++i) {
                    if (i) sql += ", ";
                    const auto &column = spec.input_schema[i];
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
            view("left_input", 0, spec.left_input_count);
            view("right_input", spec.left_input_count, spec.inputs.size());
            check_schema(executor, "SELECT * FROM left_input", generic ? spec.input_schema : raw);
            check_schema(executor, "SELECT * FROM right_input", generic ? spec.right_input_schema : raw);
            if (generic) {
                check_nullability(executor, "left_input", spec.input_schema);
                check_nullability(executor, "right_input", spec.right_input_schema);
            }
        } else {
            view("input", 0, spec.inputs.size());
            if (generic) {
                check_schema(executor, "SELECT * FROM input", spec.input_schema);
                check_nullability(executor, "input", spec.input_schema);
            } else if (partial) check_schema(executor, "SELECT user_id, amount FROM input", raw);
            else check_schema(executor, "SELECT * FROM input", partial_sum_schema());
        }
        const auto profile_setting = std::getenv("CSPARK_PROFILE_TASKS");
        const bool profile = profile_setting && std::string(profile_setting) == "1";
        if (profile) {
            executor.query("SET profiling_output=" + sql_string((temporary / "compute-profile.json").string()));
            executor.query("PRAGMA enable_profiling='json'");
        }
        try {
            executor.query("CREATE TEMP TABLE computed AS " + spec.local_sql);
        } catch (...) {
            if (profile) {
                try { executor.query("PRAGMA disable_profiling"); } catch (...) {}
            }
            throw;
        }
        if (profile) executor.query("PRAGMA disable_profiling");
        if (generic) {
            check_schema(executor, "SELECT * FROM computed", spec.output_schema);
            check_nullability(executor, "computed", spec.output_schema);
        } else if (join) check_schema(executor, "SELECT * FROM computed",
                              joined_schema());
        else if (rows) check_schema(executor, "SELECT * FROM computed", raw);
        else check_schema(executor, "SELECT * FROM computed",
                          partial ? partial_sum_schema() : total_schema());
        const uint32_t outputs = partial ? spec.partition_count : 1;
        for (uint32_t i = 0; i < outputs; ++i) {
            const auto partition = partial ? i : spec.output_partition;
            std::string select = "SELECT * FROM computed";
            if (spec.operation == TaskOperation::HashProject) {
                select += " WHERE hash(" + sql_identifier(spec.partition_key) + ") % " + std::to_string(spec.partition_count) +
                    " = " + std::to_string(partition);
            } else if (partial) {
                const auto n = std::to_string(spec.partition_count);
                select += " WHERE (CASE WHEN user_id IS NULL THEN 0 ELSE ((user_id % " + n + ") + " + n +
                          ") % " + n + " END) = " + std::to_string(partition);
            }
            const auto name = "part-" + std::to_string(partition) + ".parquet";
            const auto file = temporary / name;
            std::string options = "FORMAT PARQUET";
            if (spec.operation == TaskOperation::WriteTable) {
                options += ", FIELD_IDS {";
                for (size_t column = 0; column < spec.output_schema.size(); ++column) {
                    if (column) options += ',';
                    options += sql_identifier(spec.output_schema[column].name) + ':' + std::to_string(spec.output_schema[column].id);
                }
                options += '}';
            }
            executor.query("COPY (" + select + ") TO " + sql_string(file.string()) + " (" + options + ")");
            manifest.outputs.push_back({partition, committed / name, row_count(executor, select), fs::file_size(file)});
        }
        }
        if (hdfs) {
            const auto stats = hdfs->stats();
            std::cout << task_name(spec.identity) << " hdfs status_requests=" << stats.status_requests
                << " range_requests=" << stats.range_requests << " failed_requests=" << stats.failed_requests
                << " status_ns=" << stats.status_ns << " range_ns=" << stats.range_ns
                << " range_bytes=" << stats.range_bytes << '\n';
        }
        executor.check_stopped();
    }
    if (provided_executor) provided_executor->check_stopped();
    validate_result_layout(spec, manifest);
    write_result_manifest(temporary / "manifest.txt", manifest);
    if (provided_executor) provided_executor->check_stopped();
    // Statement/result handles and any owned instance are closed. A caller-owned
    // connection can still be alive; WorkerServer arbitrates success vs cancellation.
    fs::rename(temporary, committed);
    incomplete.published = true;
    std::cout << task_name(spec.identity) << " committed manifest=" << (committed / "manifest.txt") << '\n';
}
} // namespace cspark
