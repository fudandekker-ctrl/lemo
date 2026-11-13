#pragma once
#include "cspark/common/log_context.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/common/partition_rows.hpp"
#include <functional>
#include <memory>

namespace cspark {
struct MaterializedShuffleBlock;
using UploadIntent = std::function<void(const ResultManifest &, const std::string &, uint64_t)>;
// Writes files and manifest together in a temporary directory, then publishes the directory.
class DuckDBExecutor;
class BlockSinkFactory;
namespace worker_detail {class ShuffleTaskInputs;}
void execute_task(const TaskSpec &spec, DuckDBExecutor *executor = nullptr, PartitionWriteMode mode = PartitionWriteMode::Immediate, std::vector<std::string> *hashes = nullptr,
    std::shared_ptr<worker_detail::ShuffleTaskInputs> runtime_inputs = {}, const LogContext &log_context = {},
        bool consolidated = false, std::vector<MaterializedShuffleBlock> *blocks = nullptr, std::shared_ptr<BlockSinkFactory> output_store = {},
    std::shared_ptr<BlockSinkFactory> result_store = {}, const UploadIntent &upload_intent = {});

} // namespace cspark
