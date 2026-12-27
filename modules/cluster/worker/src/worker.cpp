#include "lemo/common/environment.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/query_trace.h"
#include "result_fingerprint.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/protocol/remote_task.hpp"
#include "lemo/worker/worker.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/worker/block_store.hpp"
#include "lemo/result/cursor.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/storage/s3_write.hpp"
#include "lemo/storage/hdfs_files.hpp"
#include "lemo/worker/hdfs_results.hpp"
#include "lemo/storage/hdfs_writer.hpp"
#include <charconv>
#include <cstdlib>

namespace lemo {
namespace {
uint64_t budget(const char *name, uint64_t fallback, uint64_t maximum, uint64_t minimum = 1) {
    const auto raw = lemo::get_environment(name);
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
        std::shared_ptr<HdfsReadSession> hdfs;
        DuckDBExecutor configuration(instance);
        if(file.rfind("s3://",0)==0)configure_s3(configuration);
        else {
            hdfs=std::make_shared<HdfsReadSession>();
            hdfs->configure(configuration);
        }
        const bool direct = hdfs && hdfs_results_ && hdfs_results_->is_live_result(file, bytes);
        return std::make_shared<ResultCursor>(instance,std::vector<std::string>{file},descriptor,
            [file,bytes,sha256,stop,hdfs,direct](size_t,const std::function<void()> &check) {
                check();
                if(!hdfs) {
                    if(!verify_s3_receipt(file,{bytes,sha256},fingerprint_bytes(file).sha256,stop.get()))
                        throw ResultFetchError("08006","remote result fingerprint differs");
                    return file;
                }
                if (direct) return hdfs->direct_result_location(file, bytes);
                // Legacy uploads and restored results still require a full digest.
                const auto location=hdfs->location(file,bytes);
                if(hdfs->fingerprint(file,bytes,check,sha256).sha256!=sha256)
                    throw ResultFetchError("08006","remote result fingerprint differs");
                check();return location;
            },[hdfs, file, bytes, direct](size_t) {
                // Release the result tail even when the last batch remains replayable.
                if (!hdfs) return;
                hdfs->request_stop();
                if (lemo_query_trace_enabled()) capture_log([&] {
                    const auto stats = hdfs->stats();
                    LogRecord record("worker", "result_store", "DEBUG", "hdfs_result_read");
                    record.field("candidate_id", fingerprint_bytes(file).sha256)
                        .field("direct_read", direct).field("bytes", bytes)
                        .field("range_bytes", stats.range_bytes).field("range_requests", stats.range_requests);
                    emit_log(std::clog, std::move(record));
                });
            },[stop,hdfs] {
                stop->store(true);if(hdfs)hdfs->request_stop();
            });
    }
    return std::make_shared<ResultCursor>(std::move(instance),std::vector<std::string>{file},descriptor,
        [file,bytes,sha256](size_t,const std::function<void()> &check) {
            worker_detail::verify_retained_result(file,bytes,sha256,check);
            return file;
        });
}
WorkerResourceConfig WorkerNode::environment_configuration() {
    WorkerResourceConfig c;
    if (const auto value = lemo::get_environment("LEMO_WORKER_RESOURCE_MODE")) c.mode = value;
    c.slots = static_cast<uint32_t>(budget("LEMO_WORKER_SLOTS", 2, 64));
    c.threads = budget("LEMO_WORKER_ENGINE_THREADS", 4, INT32_MAX);
    c.memory_bytes = budget("LEMO_WORKER_ENGINE_MEMORY_BYTES", 512000000, INT64_MAX);
    if (lemo::get_environment("LEMO_WORKER_ENGINE_MAX_TEMP_BYTES")) c.max_temp_bytes = budget("LEMO_WORKER_ENGINE_MAX_TEMP_BYTES", 0, INT64_MAX, 0);
    c.process_partial = budget("LEMO_WORKER_ENGINE_PROCESS_PARTIAL_ENABLED", 0, 1, 0);
    validate_worker_resources(c); return c;
}
WorkerNode::WorkerNode(const std::filesystem::path &root, const ExecutorResources &r)
    : WorkerNode(root, WorkerResourceConfig{"shared", 2, r.threads, r.memory_bytes, r.max_temp_bytes, r.process_partial}) {}
WorkerNode::WorkerNode(const std::filesystem::path &root, const WorkerResourceConfig &c,
                       const std::filesystem::path &candidate_journal, const std::string &result_root)
    : configuration_(c) {
    validate_worker_resources(c);
    instance_ = std::make_shared<DuckDBInstance>((root / "spill").string(), instance_resources(c));
    const auto write_mode=lemo::get_environment("LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND");
    if(write_mode && std::string(write_mode)!="native" && std::string(write_mode)!="webhdfs")
        throw std::invalid_argument("LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND requires native or webhdfs");
    if(result_root.rfind("hdfs://",0)==0 && (!write_mode || std::string(write_mode)=="native") &&
        (native_hdfs_writer_available() || write_mode))
        hdfs_results_=std::make_shared<HdfsResultStore>(result_root,root.filename().string(),8ULL*1024*1024*1024,
            candidate_journal.empty() ? root / "hdfs-candidates" : candidate_journal);
    const auto output_memory=budget("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES",512ULL*1024*1024,INT64_MAX,0);
    const auto output_disk = output_memory ?
        budget("LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES",8ULL*1024*1024*1024,INT64_MAX,0) : 0;
    if (output_memory) output_store_ = std::make_shared<ShuffleBlockStore>(root/"shuffle-blocks", output_memory, output_disk);
    if (lemo_query_trace_enabled()) capture_log([&] {
        LogRecord record("worker", "shuffle_io", "DEBUG", "shuffle_output_policy");
        record.field("worker_shuffle_output_memory_bytes", output_memory)
            .field("worker_shuffle_output_disk_bytes", output_disk)
            .field("managed_output", bool(output_store_));
        emit_log(std::clog, std::move(record));
    });
}
WorkerResourceConfig WorkerNode::configuration() const { std::lock_guard<std::mutex> lock(mutex_); return configuration_; }
void WorkerNode::request_output_spill() { if(output_store_)output_store_->request_spill(); }
std::pair<uint64_t, uint64_t> WorkerNode::memory_usage() const {
    return {instance_->memory_used(), output_store_ ? output_store_->memory_used() : 0};
}
void WorkerNode::reclaim_output_memory() {
    if(!output_store_ || !output_store_->memory_used())return;
    const auto limit=instance_->resources().memory_bytes;
    if(instance_->memory_used()>=limit-limit/5)output_store_->request_spill();
}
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
    std::shared_ptr<worker_detail::ShuffleTaskInputs> runtime_inputs, const LogContext &log_context,bool consolidated,std::vector<MaterializedShuffleBlock> *blocks,const UploadIntent &upload_intent) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (executor.instance() != instance_.get()) throw std::invalid_argument("task connection belongs to another Worker");
    }
    auto output_store=blocks && output_store_ && !spec.table_output ?
        output_store_->scoped(spec.output_directory.parent_path()/"shuffle-blocks"):nullptr;
    auto result_store=blocks && spec.result_port && hdfs_results_?
        hdfs_results_->scoped(spec.identity.query_id,remote_task_key(spec.identity),*spec.result_port,[&executor]{executor.check_stopped();}):nullptr;
    execute_task(spec, &executor, mode, hashes, std::move(runtime_inputs),log_context,consolidated,blocks,output_store,result_store,upload_intent);
}
void WorkerNode::restore_result_journal(std::shared_ptr<ResultJournal> journal) {
    if (hdfs_results_) hdfs_results_->restore_result_journal(std::move(journal));
}
void WorkerNode::reap_remote_results() {if(hdfs_results_)hdfs_results_->reap();}
bool WorkerNode::remote_results_drained(const std::string &query) const {return !hdfs_results_ || hdfs_results_->query_drained(query);}
bool WorkerNode::remote_results_pending() const {return hdfs_results_ && hdfs_results_->pending_candidates(false)!=0;}
void WorkerNode::stop_remote_results() {if(hdfs_results_)hdfs_results_->request_stop();}
} // namespace lemo
