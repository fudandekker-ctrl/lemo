#pragma once
#include "cspark/executor/executor.hpp"
#include "cspark/protocol/task.hpp"
#include <filesystem>

namespace cspark {
// Single-host execution node. Transport, cluster membership and admission are callers' responsibilities.
class WorkerNode {
public:
    static constexpr uint32_t execution_slots = 2;
    explicit WorkerNode(const std::filesystem::path &root);
    WorkerNode(const std::filesystem::path &root, const ExecutorResources &resources);
    std::shared_ptr<DuckDBExecutor> open_task();
    void execute(const TaskSpec &spec, DuckDBExecutor &executor);
    const ExecutorResources &resources() const { return instance_->resources(); }
private:
    std::shared_ptr<DuckDBInstance> instance_;
};
} // namespace cspark
