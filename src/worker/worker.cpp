#include "cspark/worker/task_execution.hpp"
#include "cspark/worker/worker.hpp"
#include <charconv>
#include <cstdlib>

namespace cspark {
namespace {
uint64_t budget(const char *name, uint64_t fallback, uint64_t maximum, uint64_t minimum = 1) {
    const auto raw = std::getenv(name);
    if (!raw) return fallback;
    const std::string value(raw);
    uint64_t parsed = 0;
    const auto result = std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (value.empty() || result.ec != std::errc{} || result.ptr != value.data() + value.size() || parsed < minimum || parsed > maximum)
        throw std::invalid_argument(std::string(name) + " requires an unsigned decimal budget in " +
                                    std::to_string(minimum) + ".." + std::to_string(maximum));
    return parsed;
}
ExecutorResources configuration() {
    ExecutorResources resources{budget("CSPARK_WORKER_THREADS", 4, INT32_MAX),
                                budget("CSPARK_WORKER_MEMORY_BYTES", 512000000, INT64_MAX)};
    if (std::getenv("CSPARK_WORKER_MAX_TEMP_BYTES"))
        resources.max_temp_bytes = budget("CSPARK_WORKER_MAX_TEMP_BYTES", 0, INT64_MAX, 0);
    return resources;
}
}
WorkerNode::WorkerNode(const std::filesystem::path &root) : WorkerNode(root, configuration()) {}
WorkerNode::WorkerNode(const std::filesystem::path &root, const ExecutorResources &resources)
    : instance_(std::make_shared<DuckDBInstance>((root / "spill").string(), resources)) {}
std::shared_ptr<DuckDBExecutor> WorkerNode::open_task() { return std::make_shared<DuckDBExecutor>(instance_); }
void WorkerNode::execute(const TaskSpec &spec, DuckDBExecutor &executor) {
    if (executor.instance() != instance_.get()) throw std::invalid_argument("task connection belongs to another Worker");
    execute_task(spec, &executor);
}
} // namespace cspark
