#pragma once
#include "cspark/worker/local_plan.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/storage/hdfs_bridge.hpp"

namespace cspark::worker_detail {
// Fragment execution cannot inspect SQL, Join sides, or legacy partition rules.
bool supports_input_pipeline(const LocalPlan &plan);
std::vector<OutputFile> execute_native_fragment(const NativeTaskFragment &fragment,
    const std::vector<LocalInputBinding> &inputs, const TaskOutputPort &output,
    DuckDBExecutor &executor, const std::filesystem::path &temporary, const std::filesystem::path &committed,
    const std::shared_ptr<HdfsRangeBridge> &hdfs, const std::optional<TableOutput> &table_output, PartitionWriteMode mode,
    std::vector<std::string> *hashes = nullptr);
std::vector<OutputFile> execute_fragment(const LocalPlan &plan, const std::vector<LocalInputBinding> &inputs,
    const std::vector<TaskOutputPort> &outputs, DuckDBExecutor &executor,
    const std::filesystem::path &temporary, const std::filesystem::path &committed,
    const std::shared_ptr<HdfsRangeBridge> &hdfs, const TaskInputPipeline &pipeline,
    const std::optional<TableOutput> &table_output, PartitionWriteMode mode,
    std::vector<std::string> *hashes = nullptr);
} // namespace cspark::worker_detail
