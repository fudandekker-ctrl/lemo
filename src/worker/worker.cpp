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
ExecutorResources instance_resources(const WorkerResourceConfig &c) {
    auto n = c.mode == "fixed" ? c.slots : 1;
    ExecutorResources r{c.threads / n, c.memory_bytes / n};
    if (c.max_temp_bytes) r.max_temp_bytes = *c.max_temp_bytes / n;
    r.process_partial = c.process_partial;
    return r;
}
}
WorkerResourceConfig WorkerNode::environment_configuration() {
    WorkerResourceConfig c;
    if (const auto value = std::getenv("CSPARK_WORKER_RESOURCE_MODE")) c.mode = value;
    c.slots = static_cast<uint32_t>(budget("CSPARK_WORKER_SLOTS", 2, 64));
    c.threads = budget("CSPARK_WORKER_THREADS", 4, INT32_MAX);
    c.memory_bytes = budget("CSPARK_WORKER_MEMORY_BYTES", 512000000, INT64_MAX);
    if (std::getenv("CSPARK_WORKER_MAX_TEMP_BYTES")) c.max_temp_bytes = budget("CSPARK_WORKER_MAX_TEMP_BYTES", 0, INT64_MAX, 0);
    c.process_partial = budget("CSPARK_WORKER_PROCESS_PARTIAL", 0, 1, 0);
    validate_worker_resources(c); return c;
}
WorkerNode::WorkerNode(const std::filesystem::path &root) : WorkerNode(root, environment_configuration()) {}
WorkerNode::WorkerNode(const std::filesystem::path &root, const ExecutorResources &r)
    : WorkerNode(root, WorkerResourceConfig{"shared", 2, r.threads, r.memory_bytes, r.max_temp_bytes, r.process_partial}) {}
WorkerNode::WorkerNode(const std::filesystem::path &root, const WorkerResourceConfig &c) : root_(root), configuration_(c) {
    validate_worker_resources(c); create_instances();
}
void WorkerNode::create_instances() {
    auto n = configuration_.mode == "fixed" ? configuration_.slots : 1;
    for (uint32_t i = 0; i < n; ++i) {
        auto directory = generation_ == 0 && configuration_.mode == "shared" ? root_ / "spill" :
            root_ / ("resources-" + std::to_string(generation_)) / ("slot-" + std::to_string(i)) / "spill";
        instances_.push_back(std::make_shared<DuckDBInstance>(directory.string(), instance_resources(configuration_)));
    }
}
ExecutorResources WorkerNode::resources() const {
    std::lock_guard<std::mutex> lock(mutex_);
    ExecutorResources r{configuration_.threads, configuration_.memory_bytes, configuration_.max_temp_bytes};
    r.process_partial = configuration_.process_partial; return r;
}
WorkerResourceConfig WorkerNode::configuration() const { std::lock_guard<std::mutex> lock(mutex_); return configuration_; }
std::shared_ptr<DuckDBExecutor> WorkerNode::open_task() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (instances_.empty()) throw std::runtime_error("Worker resource instances unavailable");
    for (const auto &instance : instances_) {
        if (configuration_.mode == "shared" || instance.use_count() == 1) return std::make_shared<DuckDBExecutor>(instance);
    }
    throw std::runtime_error("fixed resource slots busy");
}
void WorkerNode::configure(const WorkerResourceConfig &target) {
    validate_worker_resources(target);
    std::lock_guard<std::mutex> lock(mutex_);
    // A failed rebuild leaves no instance, even though configuration_ already
    // names its target. Retrying that target must rebuild, never succeed empty.
    if (instances_.empty() || target.mode != configuration_.mode ||
        (target.mode == "fixed" && target.slots != configuration_.slots)) {
        for (const auto &instance : instances_) if (instance.use_count() != 1) throw std::runtime_error("resource rebuild requires drained connections");
        instances_.clear(); ++generation_; configuration_ = target;
        try { create_instances(); } catch (...) { instances_.clear(); throw; }
    } else {
        // Roll back every instance if any SET fails. Failure to restore is surfaced as unavailable by the caller.
        const auto previous = configuration_;
        try {
            for (const auto &instance : instances_) instance->configure(instance_resources(target));
        } catch (...) {
            auto failure = std::current_exception();
            for (const auto &instance : instances_) instance->configure(instance_resources(previous));
            std::rethrow_exception(failure);
        }
        configuration_ = target;
    }
}
void WorkerNode::execute(const TaskSpec &spec, DuckDBExecutor &executor, const TaskInputPipeline &pipeline, PartitionWriteMode mode, std::vector<std::string> *hashes) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        bool found = false;
        for (const auto &instance : instances_) found |= executor.instance() == instance.get();
        if (!found) throw std::invalid_argument("task connection belongs to another Worker");
    }
    execute_task(spec, &executor, pipeline, mode, hashes);
}
} // namespace cspark
