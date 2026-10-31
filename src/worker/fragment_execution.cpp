#include "task_computation.hpp"
#include "cspark/worker/duckdb_shuffle_writer.hpp"
#include <algorithm>
#include <memory>
#include <stdexcept>

namespace cspark::worker_detail {
namespace fs = std::filesystem;
std::vector<OutputFile> execute_fragment(const LocalPlan &plan, const std::vector<LocalInputBinding> &bindings,
    const TaskOutputPort &port, DuckDBExecutor &executor,
    const fs::path &temporary, const fs::path &committed,
    const std::shared_ptr<HdfsRangeBridge> &hdfs, const std::optional<TableOutput> &table_output, PartitionWriteMode mode, std::vector<std::string> *hashes) {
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
    execute_local_output(plan, bindings, port.port, executor, temporary, [&](duckdb_data_chunk chunk) {
        writer->append(chunk);
        return true;
    });
    executor.check_stopped();
    return writer->finish(hashes);
}
} // namespace cspark::worker_detail
