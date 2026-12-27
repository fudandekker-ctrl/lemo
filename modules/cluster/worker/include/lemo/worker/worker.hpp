#pragma once
#include "lemo/common/log_context.hpp"
#include "lemo/executor/resources.hpp"
#include <memory>
#include <mutex>
#include "lemo/worker/task_execution.hpp"
#include "lemo/protocol/worker_resources.hpp"
#include <filesystem>
#include <utility>

namespace lemo {
struct ResultJournal;
class DuckDBInstance;
class DuckDBExecutor;
struct MaterializedShuffleBlock;
class ResultCursor;
class ShuffleBlockStore;
class HdfsResultStore;
struct ResultDescriptor;
// Single-host execution node. Transport, cluster membership and admission are callers' responsibilities.
class WorkerNode {
public:
    WorkerNode(const std::filesystem::path &root, const ExecutorResources &resources);
    WorkerNode(const std::filesystem::path &root, const WorkerResourceConfig &resources,
               const std::filesystem::path &candidate_journal = {}, const std::string &result_root = {});
    std::shared_ptr<DuckDBExecutor> open_task();
    std::shared_ptr<ResultCursor> open_result(const std::string &file, const ResultDescriptor &descriptor,
        uint64_t bytes, const std::string &sha256);
    void execute(const TaskSpec &spec, DuckDBExecutor &executor, PartitionWriteMode mode = PartitionWriteMode::Immediate, std::vector<std::string> *hashes = nullptr,
        std::shared_ptr<worker_detail::ShuffleTaskInputs> runtime_inputs = {}, const LogContext &log_context = {},
        bool consolidated = false, std::vector<MaterializedShuffleBlock> *blocks = nullptr,const UploadIntent &upload_intent = {});
    void restore_result_journal(std::shared_ptr<ResultJournal>);
    void reap_remote_results();
    void stop_remote_results();
    bool remote_results_pending() const;
    bool remote_results_drained(const std::string &) const;
    WorkerResourceConfig configuration() const;
    void request_output_spill();
    void reclaim_output_memory();
    std::pair<uint64_t, uint64_t> memory_usage() const;
    void configure(const WorkerResourceConfig &resources);
    static WorkerResourceConfig environment_configuration();
private:
    mutable std::mutex mutex_;
    WorkerResourceConfig configuration_;
    std::shared_ptr<DuckDBInstance> instance_;
    std::shared_ptr<ShuffleBlockStore> output_store_;
    std::shared_ptr<HdfsResultStore> hdfs_results_;
};
} // namespace lemo
