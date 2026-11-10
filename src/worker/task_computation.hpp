#pragma once
#include "cspark/worker/task_input.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/storage/storage.hpp"

namespace cspark::worker_detail {
// Fragment execution uses the bound inputs and output contract.
std::vector<OutputFile> execute_fragment(const TaskSpec &spec, const std::vector<TaskInputBinding> &inputs,
    const TaskOutputPort &output, DuckDBExecutor &executor,
    const std::filesystem::path &temporary, const std::filesystem::path &committed,
    const std::shared_ptr<StorageScanSession> &storage, const std::optional<TableOutput> &table_output, PartitionWriteMode mode,
    std::vector<std::string> *hashes = nullptr,
    std::shared_ptr<ShuffleTaskInputs> runtime_inputs = {}, bool consolidated = false,
    std::vector<MaterializedShuffleBlock> *blocks = nullptr, std::shared_ptr<BlockSinkFactory> output_store = {},
    std::shared_ptr<BlockSinkFactory> result_store = {});
} // namespace cspark::worker_detail
