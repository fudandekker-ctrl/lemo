#pragma once
#include "cspark/common/log_context.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/protocol/worker_resources.hpp"
#include <filesystem>

namespace cspark {
struct MaterializedShuffleBlock;
class ResultCursor;
class ShuffleBlockStore;
struct ResultDescriptor;
// Single-host execution node. Transport, cluster membership and admission are callers' responsibilities.
class WorkerNode {
public:
    static constexpr uint32_t execution_slots = 2;
    WorkerNode(const std::filesystem::path &root, const ExecutorResources &resources);
    WorkerNode(const std::filesystem::path &root, const WorkerResourceConfig &resources);
    std::shared_ptr<DuckDBExecutor> open_task();
    std::shared_ptr<ResultCursor> open_result(const std::string &file, const ResultDescriptor &descriptor,
        uint64_t bytes, const std::string &sha256);
    void execute(const TaskSpec &spec, DuckDBExecutor &executor, PartitionWriteMode mode = PartitionWriteMode::Immediate, std::vector<std::string> *hashes = nullptr,
        std::shared_ptr<worker_detail::ShuffleTaskInputs> runtime_inputs = {}, const LogContext &log_context = {},
        bool consolidated = false, std::vector<MaterializedShuffleBlock> *blocks = nullptr);
    WorkerResourceConfig configuration() const;
    void configure(const WorkerResourceConfig &resources);
    static WorkerResourceConfig environment_configuration();
private:
    mutable std::mutex mutex_;
    WorkerResourceConfig configuration_;
    std::filesystem::path result_directory_;
    std::shared_ptr<DuckDBInstance> instance_;
    std::shared_ptr<ShuffleBlockStore> output_store_;
};
} // namespace cspark
