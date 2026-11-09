#include "cspark/worker/task_execution.hpp"
#include "cspark/worker/worker.hpp"
#include "cspark/worker/block_store.hpp"
#include "cspark/result/cursor.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/storage/s3_write.hpp"
#include "cspark/storage/hdfs_bridge.hpp"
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
    ExecutorResources r{c.threads, c.memory_bytes, c.max_temp_bytes};
    r.process_partial = c.process_partial;
    return r;
}
}
std::shared_ptr<ResultCursor> WorkerNode::open_result(const std::string &file,const ResultDescriptor &descriptor,uint64_t bytes,const std::string &sha256) {
    std::shared_ptr<DuckDBInstance> instance;
    {std::lock_guard<std::mutex> lock(mutex_);instance=instance_;}
    if(file.rfind("s3://",0)==0 || file.rfind("hdfs://",0)==0) {
        auto stop=std::make_shared<std::atomic<bool>>(false);
        std::shared_ptr<HdfsRangeBridge> bridge;
        std::shared_ptr<WebHdfsReader> reader;
        DuckDBExecutor configuration(instance);
        if(file.rfind("s3://",0)==0)configure_s3(configuration);
        else {
            configure_httpfs(configuration);
            const auto environment=[](const char *name) {const auto value=std::getenv(name);return std::string(value?value:"");};
            reader=std::make_shared<WebHdfsReader>(environment("CSPARK_HDFS_ENDPOINT"),
                environment("CSPARK_HDFS_AUTHORITY"),environment("CSPARK_HDFS_USER"));
            bridge=std::make_shared<HdfsRangeBridge>(*reader,result_directory_/descriptor.token);
        }
        return std::make_shared<ResultCursor>(instance,std::vector<std::string>{file},descriptor,
            [file,bytes,sha256,stop,bridge,reader](size_t,const std::function<void()> &check) {
                check();
                if(!bridge) {
                    if(!verify_s3_receipt(file,{bytes,sha256},fingerprint_bytes(file).sha256,stop.get()))
                        throw ResultFetchError("08006","remote result fingerprint differs");
                    return file;
                }
                // Result paths are private and immutable. The bridge separately
                // pins FileStatus across range reads; verify the published bytes.
                const auto location=bridge->location(file,bytes);
                if(reader->fingerprint_result(file,bytes,check).sha256!=sha256)
                    throw ResultFetchError("08006","remote result fingerprint differs");
                check();return location;
            },ResultCursor::ReleaseFile{},[stop,bridge,reader] {
                stop->store(true);if(bridge)bridge->request_stop();if(reader)reader->request_stop();
            });
    }
    return std::make_shared<ResultCursor>(std::move(instance),std::vector<std::string>{file},descriptor,
        [file,bytes,sha256](size_t,const std::function<void()> &check) {
            const auto actual=fingerprint_local_file(file,check);
            if(actual.bytes!=bytes || actual.sha256!=sha256)throw ResultFetchError("08006","retained result fingerprint differs");
            return file;
        });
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
WorkerNode::WorkerNode(const std::filesystem::path &root, const ExecutorResources &r)
    : WorkerNode(root, WorkerResourceConfig{"shared", 2, r.threads, r.memory_bytes, r.max_temp_bytes, r.process_partial}) {}
WorkerNode::WorkerNode(const std::filesystem::path &root, const WorkerResourceConfig &c)
    : configuration_(c),result_directory_(root/"result-read") {
    validate_worker_resources(c);
    instance_ = std::make_shared<DuckDBInstance>((root / "spill").string(), instance_resources(c));
    const auto output_memory=budget("CSPARK_SHUFFLE_OUTPUT_MEMORY_BYTES",512ULL*1024*1024,INT64_MAX,0);
    if(output_memory)output_store_=std::make_shared<ShuffleBlockStore>(root/"shuffle-blocks",output_memory,
        budget("CSPARK_SHUFFLE_OUTPUT_DISK_BYTES",8ULL*1024*1024*1024,INT64_MAX,0));
}
WorkerResourceConfig WorkerNode::configuration() const { std::lock_guard<std::mutex> lock(mutex_); return configuration_; }
std::shared_ptr<DuckDBExecutor> WorkerNode::open_task() {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::make_shared<DuckDBExecutor>(instance_);
}
void WorkerNode::configure(const WorkerResourceConfig &target) {
    validate_worker_resources(target);
    std::lock_guard<std::mutex> lock(mutex_);
    const auto previous = configuration_;
    try {
        instance_->configure(instance_resources(target));
    } catch (...) {
        auto failure = std::current_exception();
        instance_->configure(instance_resources(previous));
        std::rethrow_exception(failure);
    }
    configuration_ = target;
}
void WorkerNode::execute(const TaskSpec &spec, DuckDBExecutor &executor, PartitionWriteMode mode, std::vector<std::string> *hashes,
    std::shared_ptr<worker_detail::ShuffleTaskInputs> runtime_inputs, const LogContext &log_context,bool consolidated,std::vector<MaterializedShuffleBlock> *blocks) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (executor.instance() != instance_.get()) throw std::invalid_argument("task connection belongs to another Worker");
    }
    const auto output_store=blocks && output_store_ && !spec.table_output ?
        output_store_->scoped(spec.output_directory.parent_path()/"shuffle-blocks"):nullptr;
    execute_task(spec, &executor, mode, hashes, std::move(runtime_inputs),log_context,consolidated,blocks,output_store);
}
} // namespace cspark
