#include "task_computation.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/worker/duckdb_shuffle_writer.hpp"

namespace cspark::worker_detail {
std::vector<OutputFile> execute_native_fragment(const NativeTaskFragment &fragment,
    const std::vector<LocalInputBinding> &inputs, const TaskOutputPort &output,
    DuckDBExecutor &executor, const std::filesystem::path &temporary, const std::filesystem::path &committed,
    const std::shared_ptr<HdfsRangeBridge> &hdfs, const std::optional<TableOutput> &table_output, PartitionWriteMode mode,
    std::vector<std::string> *hashes) {
    std::vector<NativeFileInput> bindings;
    for (const auto &input : inputs) bindings.push_back({input.port, input.locations, input.empty, input.ranges});
    auto writer = std::make_shared<DuckDBShuffleWriter>(executor, table_output ? table_output->schema : fragment.output_schema, output, temporary, committed,
        table_output.has_value(), table_output ? PartitionWriteMode::Immediate : mode);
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
    } registration{executor, hdfs};
    const auto output_schema = decode_duckdb_schema(fragment.output_schema);
    DuckDBPlan plan{[fragment, bindings](duckdb::Connection &connection) {
        return restore_native_task(connection, fragment, bindings);
    }};
    executor.query(plan, [&](duckdb_data_chunk chunk) {
        executor.check_stopped();
        validate_chunk(chunk,output_schema);
        writer->append(chunk);
        return true;
    });
    executor.check_stopped();
    return writer->finish(hashes);
}
} // namespace cspark::worker_detail
