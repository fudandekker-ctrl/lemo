#include "task_computation.hpp"
#include "cspark/executor/native_plan.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/worker/duckdb_shuffle_writer.hpp"
#include <algorithm>
#include <memory>
#include <optional>

namespace cspark::worker_detail {
namespace fs = std::filesystem;
std::vector<OutputFile> execute_fragment(const TaskSpec &spec, const std::vector<TaskInputBinding> &bindings,
    const TaskOutputPort &port, DuckDBExecutor &executor,
    const fs::path &temporary, const fs::path &committed,
    const std::shared_ptr<HdfsRangeBridge> &hdfs, const std::optional<TableOutput> &table_output,
    PartitionWriteMode mode, std::vector<std::string> *hashes) {
    executor.check_stopped();
    auto writer = std::make_shared<DuckDBShuffleWriter>(executor, table_output ? table_output->schema : task_native_fragment(spec)->output_schema, port,
        temporary, committed, table_output.has_value(), table_output ? PartitionWriteMode::Immediate : mode);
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
    std::vector<NativeFileInput> inputs;
    for (const auto &binding : bindings) inputs.push_back({binding.port, binding.locations, binding.empty, binding.ranges});
    const auto native_schema = decode_duckdb_schema(task_native_fragment(spec)->output_schema);
    DuckDBPlan plan{[fragment = *task_native_fragment(spec), inputs = std::move(inputs)](duckdb::Connection &connection) {
        return restore_native_task(connection, fragment, inputs);
    }};
    executor.query(plan, [&](duckdb_data_chunk chunk) {
        executor.check_stopped();
        validate_chunk(chunk, native_schema);
        writer->append(chunk);
        return true;
    });
    executor.check_stopped();
    return writer->finish(hashes);
}
} // namespace cspark::worker_detail
