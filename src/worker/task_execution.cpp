#include "cspark/common/async_log.hpp"
#include "cspark/common/query_trace.h"
#include <chrono>
#include "cspark/common/log_record.hpp"
#include "cspark/protocol/log_context.hpp"
#include "cspark/worker/task_execution.hpp"
#include "task_computation.hpp"
#include "shuffle_inputs.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "staging_cleanup.hpp"
#include <algorithm>
#include "cspark/protocol/task.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/storage/hdfs_bridge.hpp"
#include <cstdlib>
#include "cspark/executor/executor.hpp"
#include "cspark/common/schema.hpp"

#include <iostream>
#include <memory>
#include <stdexcept>

namespace cspark {
namespace fs = std::filesystem;
void execute_task(const TaskSpec &spec, DuckDBExecutor *provided_executor, PartitionWriteMode mode, std::vector<std::string> *hashes,
    std::shared_ptr<worker_detail::ShuffleTaskInputs> runtime_inputs, const LogContext &provided_context,bool consolidated,std::vector<MaterializedShuffleBlock> *blocks,std::shared_ptr<BlockSinkFactory> output_store) {
    if(output_store && !blocks)throw std::invalid_argument("managed output requires a receipt consumer");
    const bool trace = cspark_query_trace_enabled();
    using Clock = std::chrono::steady_clock;
    const auto task_begin = trace ? Clock::now() : Clock::time_point{};
    auto log_context=provided_context;
    const auto identity=task_log_context(spec.identity);
    log_context.query_id=identity.query_id;log_context.stage_id=identity.stage_id;
    log_context.task_id=identity.task_id;log_context.attempt_id=identity.attempt_id;
    if (hashes) hashes->clear();
    if (blocks) blocks->clear();
    std::vector<std::string> written_hashes;
    std::vector<MaterializedShuffleBlock> written_blocks;
    validate_task_spec(spec);
    if (std::any_of(spec.inputs.begin(), spec.inputs.end(), [](const auto &input) { return input.range.has_value(); }) &&
        DuckDBExecutor::version() != "v2.0.0")
        throw std::runtime_error("Parquet range protocol requires DuckDB v2.0.0");
    for (size_t index=0;index<spec.inputs.size();++index) {
        const auto &input=spec.inputs[index];
        if(runtime_inputs && runtime_inputs->contains(static_cast<uint32_t>(index)))continue;
        if (input.uri.rfind("file://", 0) == 0 && !fs::is_regular_file(input.uri.substr(7)))
            throw std::runtime_error("shared local input missing: " + input.uri.substr(7));
        if (!input.uri.empty() || input.empty) continue;
        if (!fs::is_regular_file(input.path) || fs::file_size(input.path) != input.bytes) {
            throw std::runtime_error("task input missing or resized: " + input.path.string());
        }
    }
    const auto &committed = spec.output_directory;
    const fs::path temporary = committed.string() + ".tmp";
    if (fs::exists(committed) || !fs::create_directory(temporary)) {
        throw std::runtime_error("task output already exists: " + task_name(spec.identity));
    }
    // Only remove the directory created by this invocation, after statement/result
    // handles and any owned connection/bridge have unwound. Never remove shared spill.
    struct IncompleteOutput {
        fs::path path;
        bool published = false;
        LogContext context;
        ~IncompleteOutput() {
            if (!published) {
                const auto error=worker_detail::remove_private_files(path);
                if (error) worker_detail::log_cleanup_error(path,error,context);
            }
        }
    } incomplete{temporary,false,log_context};
    ResultManifest manifest{spec.identity, {}, spec.table_output.has_value()};
    {
        auto owned = provided_executor ? nullptr : std::make_unique<DuckDBExecutor>((temporary / "spill").string());
        auto &executor = provided_executor ? *provided_executor : *owned;
        executor.check_stopped();
        std::shared_ptr<HdfsRangeBridge> hdfs;
        struct StopRegistration {
            DuckDBExecutor &executor;
            ~StopRegistration() { executor.set_stop_handler({}); }
        } stop_registration{executor};
        bool s3 = false, has_hdfs = false;
        for (const auto &input : spec.inputs) {
            s3 |= input.uri.rfind("s3://", 0) == 0;
            has_hdfs |= input.uri.rfind("hdfs://", 0) == 0;
        }
        if (s3) configure_s3(executor);
        else if (has_hdfs) configure_httpfs(executor);
        if (has_hdfs) {
            // This HTTP hop is a task-local bridge. Retrying its stopped socket
            // delays cancellation; distributed retries belong to the scheduler.
            executor.query("SET http_retries=0");
            const auto env = [](const char *name) {
                const auto value = std::getenv(name); return std::string(value ? value : "");
            };
            hdfs = std::make_shared<HdfsRangeBridge>(WebHdfsReader(
                env("CSPARK_HDFS_ENDPOINT"), env("CSPARK_HDFS_AUTHORITY"), env("CSPARK_HDFS_USER")),
                temporary / "hdfs-spill");
            executor.set_stop_handler([hdfs] { hdfs->request_stop(); });
        }
        if(runtime_inputs)executor.set_stop_handler([hdfs,runtime_inputs] {
            runtime_inputs->request_stop();if(hdfs)hdfs->request_stop();
        });
        std::vector<std::string> locations;
        for (size_t index=0;index<spec.inputs.size();++index) {
            const auto &input=spec.inputs[index];
            if(runtime_inputs && runtime_inputs->contains(static_cast<uint32_t>(index))) {
                locations.push_back(runtime_inputs->location(static_cast<uint32_t>(index)));continue;
            }
            locations.push_back(input.uri.rfind("hdfs://", 0) == 0 ? hdfs->location(input.uri) :
                (input.uri.rfind("file://", 0) == 0 ? input.uri.substr(7) :
                (input.uri.empty() ? input.path.string() : input.uri)));
        }
        std::vector<TaskInputBinding> bindings;
        for (const auto &port : spec.input_ports) {
            TaskInputBinding binding; binding.port = port.port;
            for (auto index : port.inputs) {
                if (!spec.inputs[index].empty) {
                    binding.locations.push_back(locations[index]);
                    binding.ranges.push_back(spec.inputs[index].range);
                }
            }
            binding.empty=binding.locations.empty();
            bindings.push_back(std::move(binding));
        }
        manifest.outputs = worker_detail::execute_fragment(spec, bindings, spec.output_ports.front(),
            executor, temporary, committed, hdfs, spec.table_output, mode, &written_hashes, runtime_inputs,consolidated,blocks ? &written_blocks : nullptr,std::move(output_store));
        if (hdfs) {
            const auto stats = hdfs->stats();
            capture_log([&] {
                LogRecord record("worker", "task_execution", "INFO", "hdfs_request_summary");
                record.field("message", "").context(log_context)
                    .field("status_requests", stats.status_requests).field("range_requests", stats.range_requests)
                    .field("failed_requests", stats.failed_requests).field("status_ns", stats.status_ns)
                    .field("range_ns", stats.range_ns).field("range_bytes", stats.range_bytes);
                log_task_field(record,spec.identity);emit_log(std::cout,std::move(record));
            });
        }
        executor.check_stopped();
    }
    if (provided_executor) provided_executor->check_stopped();
    const auto publication_begin = trace ? Clock::now() : Clock::time_point{};
    validate_result_layout(spec, manifest);
    write_result_manifest(temporary / "manifest.txt", manifest);
    if (provided_executor) provided_executor->check_stopped();
    // Statement/result handles and any owned instance are closed. A caller-owned
    // connection can still be alive; WorkerServer arbitrates success vs cancellation.
    fs::rename(temporary, committed);
    incomplete.published = true;
    if(trace)capture_log([&] {
        const auto end = Clock::now();
        const auto ns=[](auto finish,auto start){return static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(finish-start).count());};
        LogRecord record("worker", "task_execution", "DEBUG", "task_execution_timing");
        record.context(log_context).field("message", "").field("task_ns", ns(end,task_begin))
            .field("publication_ns", ns(end,publication_begin));
        emit_log(std::cout,std::move(record));
    });
    if (hashes) *hashes = std::move(written_hashes);
    if (blocks) *blocks = std::move(written_blocks);
    capture_log([&] {
        LogRecord record("worker", "task_execution", "INFO", "candidate_output_published");
        record.field("message", "").context(log_context).field("manifest", (committed / "manifest.txt").string());
        log_task_field(record,spec.identity);emit_log(std::cout,std::move(record));
    });
}
} // namespace cspark
