#include "task_computation.hpp"
#include "cspark/worker/duckdb_shuffle_writer.hpp"
#include <algorithm>
#include <memory>
#include <stdexcept>

namespace cspark::worker_detail {
namespace fs = std::filesystem;
bool supports_input_pipeline(const LocalPlan &plan) {
    if (plan.inputs.size() != 1 || plan.outputs.size() != 1) return false;
    for (const auto &node : plan.nodes)
        if (node.kind != LocalNodeKind::Input && node.kind != LocalNodeKind::Filter && node.kind != LocalNodeKind::Project)
            return false;
    return true;
}

std::vector<OutputFile> execute_fragment(const LocalPlan &plan, const std::vector<LocalInputBinding> &bindings,
    const std::vector<TaskOutputPort> &outputs, DuckDBExecutor &executor,
    const fs::path &temporary, const fs::path &committed,
    const std::shared_ptr<HdfsRangeBridge> &hdfs, const TaskInputPipeline &pipeline,
    const std::optional<TableOutput> &table_output, PartitionWriteMode mode, std::vector<std::string> *hashes) {
    std::vector<OutputFile> result;
    for (const auto &port : outputs) {
        executor.check_stopped();
        auto output = std::find_if(plan.outputs.begin(), plan.outputs.end(), [&](const auto &o) { return o.id == port.port; });
        auto node = std::find_if(plan.nodes.begin(), plan.nodes.end(), [&](const auto &n) { return n.id == output->node; });
        auto writer = std::make_shared<DuckDBShuffleWriter>(executor, table_output ? table_output->schema : node->schema, port,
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
        const auto execute_bindings = [&](const std::vector<LocalInputBinding> &inputs) {
            execute_local_output(plan, inputs, port.port, executor, temporary, [&](duckdb_data_chunk chunk) {
                writer->append(chunk);
                return true;
            });
        };
        if (pipeline) {
            pipeline([&](const TaskInput &input) {
                executor.check_stopped();
                if (!fs::is_regular_file(input.path) || fs::file_size(input.path) != input.bytes)
                    throw std::runtime_error("pipeline input missing or resized: " + input.path.string());
                execute_bindings({{bindings.front().port, {input.path.string()}, false}});
            });
        } else execute_bindings(bindings);
        const auto files = writer->finish(hashes);
        result.insert(result.end(), files.begin(), files.end());
    }
    executor.check_stopped();
    return result;
}
} // namespace cspark::worker_detail
