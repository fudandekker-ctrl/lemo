#include "task_computation.hpp"
#include "cspark/native_planning/offset.hpp"
#include "shuffle_input_filesystem.hpp"
#include "cspark/worker/shuffle_io.hpp"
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
    PartitionWriteMode mode, std::vector<std::string> *hashes,
    std::shared_ptr<ShuffleTaskInputs> runtime_inputs) {
    executor.check_stopped();
    auto writer = std::make_shared<DuckDBShuffleWriter>(executor, table_output ? table_output->schema : task_native_fragment(spec)->output_schema, port,
        temporary, committed, table_output.has_value(), table_output ? PartitionWriteMode::Immediate : mode);
    executor.set_stop_handler([hdfs, writer, runtime_inputs] {
        if(runtime_inputs)runtime_inputs->request_stop();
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
    DuckDBPlan plan{[fragment = *task_native_fragment(spec), inputs = std::move(inputs),runtime_inputs,&executor,partition = spec.identity.task_id](duckdb::Connection &connection) {
        if(runtime_inputs)executor.initialize_shared("shuffle-input-files-v1",[&] {
            auto &fs=duckdb::FileSystem::GetFileSystem(*connection.context);
            const auto systems=fs.ListSubSystems();
            if(std::find(systems.begin(),systems.end(),"cspark_shuffle_inputs")==systems.end())
                fs.RegisterSubSystem(shuffle_input_file_system(runtime_inputs->store));
        });
        if(fragment.offset)set_native_task_partition(connection,partition);
        return restore_native_task(connection, fragment, inputs);
    }};
    try {executor.query(plan, [&](duckdb_data_chunk chunk) {
        executor.check_stopped();
        validate_chunk(chunk, native_schema);
        writer->append(chunk);
        return true;
    });} catch(...) {
        executor.check_stopped();
        if(runtime_inputs) {
            const auto failure=runtime_inputs->failure();
            if(failure)throw ShuffleFetchFailure(failure->first,failure->second);
        }
        throw;
    }
    executor.check_stopped();
    return writer->finish(hashes);
}
} // namespace cspark::worker_detail
