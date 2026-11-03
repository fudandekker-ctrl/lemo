#pragma once
#include "cspark/executor/executor.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/protocol/worker_resources.hpp"
#include <filesystem>

namespace cspark {
// Single-host execution node. Transport, cluster membership and admission are callers' responsibilities.
class WorkerNode {
public:
    static constexpr uint32_t execution_slots = 2;
    explicit WorkerNode(const std::filesystem::path &root);
    WorkerNode(const std::filesystem::path &root, const ExecutorResources &resources);
    WorkerNode(const std::filesystem::path &root, const WorkerResourceConfig &resources);
    std::shared_ptr<DuckDBExecutor> open_task();
    void execute(const TaskSpec &spec, DuckDBExecutor &executor, PartitionWriteMode mode = PartitionWriteMode::Immediate, std::vector<std::string> *hashes = nullptr);
    ExecutorResources resources() const;
    WorkerResourceConfig configuration() const;
    void configure(const WorkerResourceConfig &resources);
    static WorkerResourceConfig environment_configuration();
private:
    mutable std::mutex mutex_;
    WorkerResourceConfig configuration_;
    std::shared_ptr<DuckDBInstance> instance_;
};
} // namespace cspark
