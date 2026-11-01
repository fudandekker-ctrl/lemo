#include "task_computation.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/worker/duckdb_shuffle_writer.hpp"
#include <algorithm>
#include <memory>
#include <optional>

namespace cspark::worker_detail {
namespace fs = std::filesystem;
std::vector<OutputFile> execute_fragment(const TaskSpec &spec, const std::vector<LocalInputBinding> &bindings,
    const TaskOutputPort &port, DuckDBExecutor &executor,
    const fs::path &temporary, const fs::path &committed,
    const std::shared_ptr<HdfsRangeBridge> &hdfs, const std::optional<TableOutput> &table_output,
    PartitionWriteMode mode, std::vector<std::string> *hashes) {
    executor.check_stopped();
    const Schema *schema;
    if (spec.native_fragment) schema = &spec.native_fragment->output_schema;
    else {
        const auto &plan = *spec.local_plan;
        const auto output = std::find_if(plan.outputs.begin(), plan.outputs.end(), [&](const auto &o) { return o.id == port.port; });
        const auto node = std::find_if(plan.nodes.begin(), plan.nodes.end(), [&](const auto &n) { return n.id == output->node; });
        schema = &node->schema;
    }
    auto writer = std::make_shared<DuckDBShuffleWriter>(executor, table_output ? table_output->schema : *schema, port,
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
    DuckDBPlan plan;
    std::optional<DuckDBSchema> native_schema;
    if (spec.native_fragment) {
        std::vector<NativeFileInput> inputs;
        for (const auto &binding : bindings) inputs.push_back({binding.port, binding.locations, binding.empty, binding.ranges});
        native_schema = decode_duckdb_schema(*schema);
        plan.bind = [fragment = *spec.native_fragment, inputs = std::move(inputs)](duckdb::Connection &connection) {
            return restore_native_task(connection, fragment, inputs);
        };
    } else plan = bind_local_output(*spec.local_plan, bindings, port.port);
    executor.query(plan, [&](duckdb_data_chunk chunk) {
        if (native_schema) {
            executor.check_stopped();
            validate_chunk(chunk, *native_schema);
        }
        writer->append(chunk);
        return true;
    });
    executor.check_stopped();
    return writer->finish(hashes);
}
} // namespace cspark::worker_detail
