#include "task_computation.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/worker/shuffle_io.hpp"

namespace cspark::worker_detail {
std::vector<OutputFile> execute_native_fragment(const NativeTaskFragment &fragment,
    const std::vector<LocalInputBinding> &inputs, const TaskOutputPort &output,
    DuckDBExecutor &executor, const std::filesystem::path &temporary, const std::filesystem::path &committed) {
    std::vector<NativeFileInput> bindings;
    for (const auto &input : inputs) bindings.push_back({input.port, input.locations, input.empty});
    auto writer = std::make_shared<ShuffleWriter>(executor, fragment.output_schema, output, temporary, committed);
    executor.set_stop_handler([writer] { writer->request_stop(); });
    struct WriterRegistration {
        DuckDBExecutor &executor;
        ~WriterRegistration() { executor.set_stop_handler({}); }
    } registration{executor};
    DuckDBPlan plan{[fragment, bindings](duckdb::Connection &connection) {
        return restore_native_task(connection, fragment, bindings);
    }};
    executor.query(plan, [&](duckdb_data_chunk chunk) {
        executor.check_stopped();
        writer->append(chunk);
        return true;
    });
    executor.check_stopped();
    return writer->finish();
}
} // namespace cspark::worker_detail
