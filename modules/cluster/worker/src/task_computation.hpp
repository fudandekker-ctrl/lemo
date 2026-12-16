#pragma once
#include "lemo/worker/task_input.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/storage/storage.hpp"

namespace lemo::worker_detail {
// Consumes task-local input descriptions; storage/runtime leases stay with their owners.
std::vector<OutputFile> execute_fragment(const TaskSpec &spec, std::vector<TaskInputBinding> inputs,
    const TaskOutputPort &output, DuckDBExecutor &executor,
    const std::filesystem::path &temporary, const std::filesystem::path &committed,
    const std::shared_ptr<StorageScanSession> &storage, const std::optional<TableOutput> &table_output, PartitionWriteMode mode,
    std::vector<std::string> *hashes = nullptr,
    std::shared_ptr<ShuffleTaskInputs> runtime_inputs = {}, bool consolidated = false,
    std::vector<MaterializedShuffleBlock> *blocks = nullptr, std::shared_ptr<BlockSinkFactory> output_store = {},
    std::shared_ptr<BlockSinkFactory> result_store = {});
} // namespace lemo::worker_detail
