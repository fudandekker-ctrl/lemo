#include "lemo/rdd/task_context.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/executor/output_writer.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/storage/s3_result.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/query_trace.h"
#include <chrono>
#include "lemo/common/log_record.hpp"
#include "lemo/protocol/log_context.hpp"
#include "lemo/worker/task_execution.hpp"
#include "task_computation.hpp"
#include "table_write.hpp"
#include "shuffle_inputs.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "staging_cleanup.hpp"
#include <algorithm>
#include "lemo/protocol/task.hpp"
#include "lemo/storage/storage.hpp"
#include <cstdlib>
#include "lemo/storage/hdfs.hpp"
#include "lemo/storage/hdfs_writer.hpp"
#include <array>
#include <fstream>
#include "lemo/transport/client.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/common/schema.hpp"

#include <iostream>
#include <memory>
#include <stdexcept>

namespace lemo {
namespace fs = std::filesystem;
void execute_task(const TaskSpec &spec, DuckDBExecutor *provided_executor, PartitionWriteMode mode, std::vector<std::string> *hashes,
    std::shared_ptr<worker_detail::ShuffleTaskInputs> runtime_inputs, const LogContext &provided_context,bool consolidated,std::vector<MaterializedShuffleBlock> *blocks,std::shared_ptr<BlockSinkFactory> output_store,std::shared_ptr<BlockSinkFactory> result_store,const UploadIntent &upload_intent) {
    if (!TaskContext::get()) {
        auto context = std::make_shared<TaskContextImpl>(NativeExecutionIdentity{spec.identity.query_id,
            spec.identity.stage_id, spec.identity.task_id, spec.identity.attempt_id}, NativeCancellationView{
                [] { return false; }, [provided_executor] { if (provided_executor) provided_executor->check_stopped(); }});
        TaskContextScope scope(context); TaskExecutionErrors errors;
        context->run_task_with_listeners([&] { execute_task(spec, provided_executor, mode, hashes, runtime_inputs,
            provided_context, consolidated, blocks, output_store, result_store, upload_intent); }, errors);
        return;
    }
    if((output_store || result_store) && !blocks)throw std::invalid_argument("managed output requires a receipt consumer");
    const bool trace = lemo_query_trace_enabled();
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
    const bool native_table_write = worker_detail::use_native_table_writer(spec);
    if (std::any_of(spec.inputs.begin(), spec.inputs.end(), [](const auto &input) { return input.range.has_value(); }) &&
        DuckDBExecutor::version() != "v2.0.0")
        throw std::runtime_error("Parquet range protocol requires DuckDB v2.0.0");
    for (size_t index=0;index<spec.inputs.size();++index) {
        const auto &input=spec.inputs[index];
        if(runtime_inputs && runtime_inputs->contains(static_cast<uint32_t>(index)))continue;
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
        struct StopRegistration {
            DuckDBExecutor &executor;
            ~StopRegistration() { executor.set_stop_handler({}); }
        } stop_registration{executor};
        std::vector<std::string> uris;
        for (size_t index = 0; index < spec.inputs.size(); ++index) {
            if (runtime_inputs && (runtime_inputs->contains(static_cast<uint32_t>(index)) || runtime_inputs->collection(static_cast<uint32_t>(index)))) continue;
            const auto &input = spec.inputs[index];
            uris.push_back(input.uri.empty() ? input.path.string() : input.uri);
        }
        auto storage = std::make_shared<StorageScanSession>(executor, uris);
        executor.set_stop_handler([storage, runtime_inputs] {
            storage->request_stop();
            if (runtime_inputs) runtime_inputs->request_stop();
        });
        std::vector<std::string> locations;
        for (size_t index = 0; index < spec.inputs.size(); ++index) {
            const auto &input = spec.inputs[index];
            if (runtime_inputs && runtime_inputs->collection(static_cast<uint32_t>(index))) { locations.emplace_back(); continue; }
            if (runtime_inputs && runtime_inputs->contains(static_cast<uint32_t>(index))) {
                locations.push_back(runtime_inputs->location(static_cast<uint32_t>(index))); continue;
            }
            locations.push_back(storage->location(input.uri.empty() ? input.path.string() : input.uri));
            if (trace && !input.parquet_read_schema.empty() && input.uri.rfind("hdfs://", 0) == 0) {
                capture_log([&] {
                    LogRecord record("worker", "task_execution", "DEBUG", "managed_hdfs_scan_location");
                    record.context(log_context).field("path", locations.back()).field("uri", input.uri);
                    emit_log(std::clog, std::move(record));
                });
            }
        }
        std::vector<TaskInputBinding> bindings;
        const auto append_input = [&](TaskInputBinding &binding, uint32_t index) {
            if (runtime_inputs && runtime_inputs->native_files.count(index))
                binding.native_files.insert(runtime_inputs->location(index));
            const auto parts=runtime_inputs?runtime_inputs->parquet_parts(index):nullptr;
            if (parts) {
                for (const auto &part : *parts) {
                    binding.locations.push_back(part.first);
                    binding.ranges.push_back({});
                }
                return;
            }
            if (index >= spec.inputs.size()) {
                binding.locations.push_back(runtime_inputs->location(index));
                binding.ranges.push_back({});
            } else if (!spec.inputs[index].empty) {
                binding.locations.push_back(locations[index]);
                binding.ranges.push_back(spec.inputs[index].range);
            }
        };
        for (const auto &port : spec.input_ports) {
            TaskInputBinding binding; binding.port = port.port; bool first_mapping=true;
            for (auto index : port.inputs) {
                const auto &mapping=spec.inputs[index].parquet_read_schema;
                if(!first_mapping && binding.parquet_read_schema!=mapping)throw std::invalid_argument("mixed file read contracts");
                if(first_mapping) { binding.parquet_read_schema=mapping;first_mapping=false; }
                const auto *collection = runtime_inputs ? runtime_inputs->collection(index) : nullptr;
                if (collection) {
                    for (const auto block : *collection) append_input(binding,block);
                } else append_input(binding,index);
            }
            binding.empty=binding.locations.empty();
            bindings.push_back(std::move(binding));
        }
        manifest.outputs = worker_detail::execute_fragment(spec, std::move(bindings), spec.output_ports.front(),
            executor, temporary, committed, storage, spec.table_output, mode, &written_hashes, runtime_inputs,consolidated,blocks ? &written_blocks : nullptr,std::move(output_store),std::move(result_store));
        if (const auto measured = storage->read_stats()) {
            const auto stats = *measured;
            capture_log([&] {
                LogRecord record("worker", "task_execution", "INFO", "hdfs_request_summary");
                record.field("message", "").context(log_context)
                    .field("status_requests", stats.status_requests).field("range_requests", stats.range_requests)
                    .field("failed_requests", stats.failed_requests).field("status_ns", stats.status_ns)
                    .field("range_ns", stats.range_ns).field("range_bytes", stats.range_bytes)
                    .field("range_connect_ns", stats.range_connect_ns).field("range_open_ns", stats.range_open_ns)
                    .field("range_lock_ns", stats.range_lock_ns).field("range_read_ns", stats.range_read_ns)
                    .field("range_wait_ns", stats.range_wait_ns).field("range_waits", stats.range_waits)
                    .field("range_limit", stats.range_limit).field("range_peak", stats.range_peak);
                log_task_field(record,spec.identity);emit_log(std::cout,std::move(record));
            });
        }
        if (const auto task = TaskContext::get()) {
            auto candidates = task->seal_native_metric_candidates();
            struct ExpectedMetric {
                size_t remaining = 0;
                const MetricsAggregationDefinition *definition = nullptr;
            };
            std::vector<TaskMetricsBinding> owned_bindings;
            if (!spec.computation_base) owned_bindings = task_metrics_bindings(*task_native_fragment(spec));
            const auto &bindings = spec.computation_base ? spec.computation_base->metrics() : owned_bindings;
            std::map<std::pair<int64_t, std::string>, ExpectedMetric> expected;
            for (const auto &binding : bindings) {
                auto &entry = expected[{binding.accumulator, binding.definition.identity}];
                ++entry.remaining;
                entry.definition = &binding.definition;
            }
            for (const auto &value : candidates) {
                auto found = expected.find({value.accumulator, value.definition});
                if (found == expected.end() || !found->second.remaining)
                    throw std::logic_error("unexpected native metrics candidate");
                --found->second.remaining;
            }
            for (auto &value : expected) while (value.second.remaining > 0) {
                candidates.push_back({value.first.first, value.first.second, {}});
                --value.second.remaining;
            }
            size_t ordinal = 0;
            for (const auto &value : candidates) {
                TaskMetricStateFile receipt; receipt.accumulator = value.accumulator; receipt.definition = value.definition;
                receipt.zero = !value.state;
                if (value.state && value.state->batch().ColumnCount()) {
                    const auto &native = value.state->batch();
                    const auto name = "metric_" + std::to_string(ordinal) + ".parquet";
                    const auto types = native.GetTypes();
                    NativeBoundaryEncoder encoder;
                    auto &storage = encoder.encode(const_cast<duckdb::DataChunk &>(native));
                    const auto &binding = *expected.at({value.accumulator, value.definition}).definition;
                    const auto schema = decode_native_task_fragment(binding.update).output_schema;
                    if (schema.size() != storage.ColumnCount())
                        throw std::logic_error("metric state storage width differs from its frozen output");
                    const auto storage_types = storage.GetTypes();
                    for (size_t column = 0; column < schema.size(); ++column) {
                        if (schema[column].type != encode_duckdb_storage_type(storage_types[column]))
                            throw std::logic_error("metric state storage type differs from its frozen output");
                    }
                    ParquetOutputWriter writer(executor, schema, {temporary / name});
                    writer.set_file_metadata({{native_boundary_metadata_key, native_boundary_metadata(
                        std::vector<duckdb::LogicalType>(types.begin(), types.end()))}});
                    writer.append(reinterpret_cast<duckdb_data_chunk>(&storage));
                    const auto written = writer.finish();
                    if (written.size() != 1 || written[0].rows != 1) throw std::logic_error("metric state writer must produce one native row");
                    const auto digest = fingerprint_local_file(temporary / name);
                    receipt.path = committed / name; receipt.bytes = digest.bytes; receipt.sha256 = digest.sha256;
                }
                manifest.metrics.push_back(std::move(receipt)); ++ordinal;
            }
        }
        executor.check_stopped();
    }
    if (provided_executor) provided_executor->check_stopped();
    const auto publication_begin = trace ? Clock::now() : Clock::time_point{};
    if(spec.table_output && !spec.table_output->destination.empty()) for(auto &file:manifest.outputs) {
        const auto source=temporary/file.path.filename();
        const auto check=[&]{if(provided_executor)provided_executor->check_stopped();};
        const auto actual=fingerprint_local_file(source,check);
        if(actual.bytes!=file.bytes)throw std::runtime_error("table output changed before publication");
        file.uri=table_candidate_uri(*spec.table_output,spec.identity,file.partition);file.sha256=actual.sha256;
    }
    if(spec.table_output && !spec.table_output->upload_registry.empty()) {
        if(!upload_intent)throw std::invalid_argument("managed upload registration unavailable");
        upload_intent(manifest,{},0);
        if(provided_executor)provided_executor->check_stopped();
    }
    if(spec.table_output && !spec.table_output->destination.empty()) for(const auto &file:manifest.outputs) {
        const auto source=temporary/file.path.filename();
        const auto check=[&]{if(provided_executor)provided_executor->check_stopped();};
        if(file.uri.rfind("s3://",0)==0) {
            auto owned=provided_executor?nullptr:std::make_unique<DuckDBExecutor>((temporary/"upload-spill").string());
            auto &executor=provided_executor?*provided_executor:*owned;
            auto stopped=std::make_shared<std::atomic<bool>>(false);
            struct UploadStop {
                DuckDBExecutor &executor;
                ~UploadStop(){executor.set_stop_handler({});}
            } upload_stop{executor};
            executor.set_stop_handler([stopped]{stopped->store(true);});
            bool dispatched=false;
            try {
                (void)publish_s3_result(executor,source,file.uri,{file.bytes,file.sha256},*stopped,dispatched);
            } catch(const std::exception &error) {
                check();
                // A fresh Attempt receives another URI; an unknown PUT is
                // fenced and reclaimed by the registered metastore inventory.
                throw NetworkError(std::string("table candidate S3 publication unconfirmed: ")+error.what());
            }
        } else if(file.uri.rfind("hdfs://",0)==0) {
            const auto env=[](const char *key){const auto v=lemo::get_environment(key);return v?std::string(v):std::string();};
            struct UploadStop {
                DuckDBExecutor *executor;
                ~UploadStop(){if(executor)executor->set_stop_handler({});}
            } upload_stop{provided_executor};
            try {
                if (native_table_write) {
                    validate_hdfs_uri(file.uri);
                    const auto slash=file.uri.find('/',7);
                    const auto rpc=env("LEMO_STORAGE_HDFS_RPC_ENDPOINT");
                    const auto url=rpc.empty()?file.uri.substr(0,slash):"hdfs://"+rpc;
                    std::ifstream input(source,std::ios::binary);
                    if(!input)throw std::runtime_error("cannot open table upload source");
                    auto writer=std::make_shared<NativeHdfsWriter>(url,env("HADOOP_CONF_DIR"),
                                                                  env("LEMO_STORAGE_HDFS_USER"),file.uri.substr(slash));
                    if(provided_executor)provided_executor->set_stop_handler([writer]{writer->request_stop();});
                    writer->ready();
                    const auto file_id=writer->file_id();
                    if(!file_id)throw std::runtime_error("missing HDFS CREATE inode");
                    upload_intent(manifest,file.uri,file_id);
                    std::array<char,65536> buffer;
                    while(input.read(buffer.data(),buffer.size()) || input.gcount()>0) {
                        check();
                        writer->append(buffer.data(),static_cast<uint64_t>(input.gcount()));
                    }
                    if(input.bad() || !input.eof())throw std::runtime_error("cannot read table upload source");
                    writer->close();
                } else {
                    auto writer=std::make_shared<WebHdfsReader>(env("LEMO_STORAGE_HDFS_WEB_ENDPOINT"),
                                                               env("LEMO_STORAGE_HDFS_AUTHORITY"),env("LEMO_STORAGE_HDFS_USER"));
                    if(provided_executor)provided_executor->set_stop_handler([writer]{writer->request_stop();});
                    writer->create_result(file.uri,source);
                }
            }
            catch(const std::exception &e) {
                check();
                // Storage publication failure is retryable infrastructure, not a SQL error.
                // Scheduler allocates a fresh Attempt; it never replays this CREATE.
                throw NetworkError(std::string("table candidate CREATE unconfirmed: ")+e.what());
            }
        } else {
            fs::create_directories(fs::path(file.uri).parent_path());
            publish_local_file(source,file.uri);
        }
        check();
    }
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
} // namespace lemo
