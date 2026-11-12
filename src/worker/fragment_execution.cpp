#include "task_computation.hpp"
#include "cspark/common/query_trace.h"
#include "cspark/common/async_log.hpp"
#include "cspark/common/log_record.hpp"
#include "cspark/protocol/log_context.hpp"
#include <atomic>
#include <chrono>
#include <iostream>
#include "cspark/native_planning/offset.hpp"
#include "shuffle_input_filesystem.hpp"
#include "cspark/worker/shuffle_io.hpp"
#include "cspark/executor/native_plan.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/native_planning/scan_preparation.hpp"
#include "cspark/native_planning/state.hpp"
#include "cspark/worker/duckdb_shuffle_writer.hpp"
#include <algorithm>
#include <memory>
#include <optional>
#include <mutex>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/planner/logical_operator.hpp>

namespace cspark::worker_detail {
namespace fs = std::filesystem;
namespace {
// The terminal output port has a variable file set. Its file ordinal is not an
// Iceberg partition value. Partition values come from the validated Parquet.
class IdentityTableWriter {
    using Key = std::optional<int64_t>;
    struct Active {
        uint32_t index;
        std::unique_ptr<ParquetOutputWriter> writer;
    };
public:
    IdentityTableWriter(DuckDBExecutor &executor, const TableOutput &table,
                        fs::path temporary, fs::path committed)
        : executor_(executor),table_(table),temporary_(std::move(temporary)),committed_(std::move(committed)) {
        const auto field=std::find_if(table_.schema.begin(),table_.schema.end(),[&](const auto &column) {
            return column.id==table_.identity_partition_source;
        });
        if(field==table_.schema.end())throw std::invalid_argument("identity partition source missing");
        column_=static_cast<size_t>(field-table_.schema.begin());
    }
    void set_metadata(std::map<std::string,std::string> metadata) {
        std::lock_guard guard(mutex_);
        metadata_=std::move(metadata);
    }
    void append(duckdb::DataChunk &chunk) {
        std::lock_guard guard(mutex_);
        duckdb::UnifiedVectorFormat vector;
        chunk.data[column_].ToUnifiedFormat(chunk.size(),vector);
        const auto *values=duckdb::UnifiedVectorFormat::GetData<int64_t>(vector);
        std::map<Key,std::vector<duckdb::sel_t>> groups;
        for(duckdb::idx_t row=0;row<chunk.size();++row) {
            const auto index=vector.sel->get_index(row);
            const Key key=vector.validity.RowIsValid(index)?Key(values[index]):std::nullopt;
            groups[key].push_back(static_cast<duckdb::sel_t>(row));
        }
        for(auto &[key,rows]:groups) {
            executor_.check_stopped();
            auto &writer=for_key(key);
            duckdb::SelectionVector selection(rows.data(),rows.size());
            duckdb::DataChunk selected;
            selected.InitializeEmpty(chunk.GetTypes());
            selected.Slice(chunk,selection,rows.size());
            writer.append(reinterpret_cast<duckdb_data_chunk>(&selected));
        }
    }
    std::vector<OutputFile> finish(std::vector<std::string> *hashes) {
        if(!next_) (void)for_key(std::nullopt);
        while(!active_.empty()) close(active_.begin());
        std::sort(outputs_.begin(),outputs_.end(),[](const auto &left,const auto &right) {
            return left.partition<right.partition;
        });
        if(hashes)for(const auto &file:outputs_)hashes->push_back(file.sha256);
        return std::move(outputs_);
    }
private:
    ParquetOutputWriter &for_key(const Key &key) {
        const auto found=active_.find(key);
        if(found!=active_.end())return *found->second.writer;
        if(next_==10000)throw std::invalid_argument("partitioned table Task exceeds its file limit");
        if(active_.size()==16)close(active_.begin());
        const auto index=next_++;
        auto writer=std::make_unique<ParquetOutputWriter>(executor_,table_.schema,
            std::vector<fs::path>{temporary_/output_file_name(table_.port,index)},std::nullopt,true);
        if(!metadata_.empty())writer->set_file_metadata(metadata_);
        return *active_.emplace(key,Active{index,std::move(writer)}).first->second.writer;
    }
    void close(std::map<Key,Active>::iterator entry) {
        const auto index=entry->second.index;
        auto files=entry->second.writer->finish();
        const auto &file=files.at(0);
        outputs_.push_back({index,committed_/file.file.filename(),file.rows,file.bytes,table_.port,{},file.sha256});
        active_.erase(entry);
    }
    DuckDBExecutor &executor_;
    const TableOutput &table_;
    fs::path temporary_,committed_;
    size_t column_=0;
    uint32_t next_=0;
    std::mutex mutex_;
    std::map<Key,Active> active_;
    std::map<std::string,std::string> metadata_;
    std::vector<OutputFile> outputs_;
};
}
std::vector<OutputFile> execute_fragment(const TaskSpec &spec, const std::vector<TaskInputBinding> &bindings,
    const TaskOutputPort &port, DuckDBExecutor &executor,
    const fs::path &temporary, const fs::path &committed,
    const std::shared_ptr<StorageScanSession> &storage, const std::optional<TableOutput> &table_output,
    PartitionWriteMode mode, std::vector<std::string> *hashes,
    std::shared_ptr<ShuffleTaskInputs> runtime_inputs,bool consolidated,std::vector<MaterializedShuffleBlock> *blocks,std::shared_ptr<BlockSinkFactory> output_store,std::shared_ptr<BlockSinkFactory> result_store) {
    const bool trace = cspark_query_trace_enabled();
    using Clock = std::chrono::steady_clock;
    const auto now = [&] { return trace ? Clock::now() : Clock::time_point{}; };
    const auto ns = [](auto end, auto begin) { return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(end-begin).count()); };
    const auto fragment_begin = now();
    std::atomic<uint64_t> append_ns{0}, append_calls{0}, bind_ns{0};
    executor.check_stopped();
    const auto &fragment=*task_native_fragment(spec);
    const auto computation=spec.computation_base?spec.computation_base:(is_native_region(fragment)?make_task_computation_base(fragment):nullptr);
    const auto region=computation?computation->region():nullptr;
    const bool sinks=bool(region);
    std::unique_ptr<IdentityTableWriter> partition_writer;
    if(table_output && table_output->identity_partition_source)
        partition_writer=std::make_unique<IdentityTableWriter>(executor,*table_output,temporary,committed);
    std::map<uint32_t,std::shared_ptr<DuckDBShuffleWriter>> writers;
    std::map<uint32_t,NativeTaskFragment> leaves;
    std::map<uint32_t,NativeBoundaryEncoder> encoders;
    for (const auto &output : spec.output_ports) {
        const NativeTaskFragment *leaf_ptr=&fragment;
        if(region) {
            const auto found=std::find_if(region->outputs.begin(),region->outputs.end(),[&](const auto &value){return value.port==output.port;});
            if(found==region->outputs.end())throw std::invalid_argument("unknown native region output port");
            leaf_ptr=&region->nodes.at(found->node-1).fragment;
        }
        const auto &leaf=*leaf_ptr;
        encoders.try_emplace(output.port);
        if(!partition_writer)writers.emplace(output.port,std::make_shared<DuckDBShuffleWriter>(executor,
            table_output?table_output->schema:leaf.output_schema,output,temporary,committed,
            table_output.has_value(),table_output?PartitionWriteMode::Immediate:mode,consolidated && !table_output,spec.sparse_shuffle && !table_output,table_output?nullptr:(result_store && spec.result_port && output.port==*spec.result_port?result_store:output_store)));
        leaves.emplace(output.port,leaf);
    }
    executor.set_stop_handler([storage,writers,runtime_inputs,output_store,result_store] {
        if(result_store)result_store->request_stop();
        if(output_store)output_store->request_stop();
        if(runtime_inputs)runtime_inputs->request_stop();
        if(storage)storage->request_stop();
        for (const auto &entry : writers) entry.second->request_stop();
    });
    const auto set_native_metadata = [&](uint32_t output, const duckdb::vector<duckdb::LogicalType> &types) {
        auto stored_types = types;
        const auto &leaf = leaves.at(output);
        if (leaf.range && leaf.range->role == NativeRangeRole::Route) {
            const auto width = leaf.range->bucket_column;
            if (types.size() != width+2) throw std::invalid_argument("Range writer native metadata width differs");
            stored_types.resize(width);
            stored_types.push_back(duckdb::LogicalType::BIGINT);
        }
        if (std::any_of(stored_types.begin(),stored_types.end(),native_value_codec_type)) {
            std::map<std::string,std::string> metadata{{native_boundary_metadata_key,native_boundary_metadata(
                std::vector<duckdb::LogicalType>(stored_types.begin(),stored_types.end()))}};
            if(partition_writer)partition_writer->set_metadata(std::move(metadata));
            else writers.at(output)->set_file_metadata(metadata);
        }
    };
    const auto append_impl = [&](uint32_t output, duckdb::DataChunk &native) {
        executor.check_stopped();
        if(partition_writer) {
            if(std::any_of(native.data.begin(),native.data.end(),[](const auto &value) {return native_value_codec_type(value.GetType());}))
                partition_writer->append(encoders.at(output).encode(native));
            else partition_writer->append(native);
            return;
        }
        const auto &leaf=leaves.at(output); auto &writer=*writers.at(output);
        const auto chunk=reinterpret_cast<duckdb_data_chunk>(&native);
        if(leaf.range && leaf.range->role==NativeRangeRole::Route) { writer.append_range(chunk,*leaf.range); return; }
        if(std::none_of(native.data.begin(),native.data.end(),[](const auto &v){return native_value_codec_type(v.GetType());}))
            writer.append(chunk);
        else {
            auto &wire=encoders.at(output).encode(native);
            writer.append(reinterpret_cast<duckdb_data_chunk>(&wire));
        }
    };
    const auto append = [&](uint32_t output, duckdb::DataChunk &native) {
        const auto begin = now();
        append_impl(output, native);
        if(trace) {
            append_ns.fetch_add(ns(now(), begin), std::memory_order_relaxed);
            append_calls.fetch_add(1, std::memory_order_relaxed);
        }
    };
    struct WriterRegistration {
        DuckDBExecutor &executor;
        std::shared_ptr<StorageScanSession> storage;
        ~WriterRegistration() {
            executor.set_stop_handler([session = storage] { if (session) session->request_stop(); });
        }
    } writer_registration{executor, storage};
    std::vector<NativeFileInput> inputs;
    const auto preparation=std::make_shared<NativeFilePreparation>();
    for (const auto &binding : bindings) {
        NativeFileInput input{binding.port,binding.locations,binding.empty,binding.ranges};
        input.preparation=preparation;input.parquet_read_schema=binding.parquet_read_schema;
        if(runtime_inputs)for(const auto &domain:runtime_inputs->scan_keys)if(domain.target_port==binding.port)
            input.key_domains.push_back({domain.target_column,domain.key_column,domain.schema,domain.locations,domain.empty});
        for(const auto &path:binding.locations) {
            const auto block=runtime_inputs?runtime_inputs->store->find(path):nullptr;
            input.physical_files.push_back(block?block->physical_identity:nullptr);
            if(trace && block)capture_log([&] {
                LogRecord record("worker","task_execution","DEBUG","shuffle_input_link");
                record.context(task_log_context(spec.identity)).field("message","")
                    .field("input_path",path).field("input_port",uint64_t(binding.port));
                emit_log(std::cout,std::move(record));
            });
        }
        inputs.push_back(std::move(input));
    }
    DuckDBPlan plan{[fragment = *task_native_fragment(spec), inputs = std::move(inputs),writers,runtime_inputs,&executor,&append,&set_native_metadata,&spec,sinks,computation,&now,&ns,&bind_ns,trace](duckdb::Connection &connection) {
        const auto bind_begin = now();
        if(runtime_inputs)executor.initialize_shared("shuffle-input-files-v1",[&] {
            auto &fs=duckdb::FileSystem::GetFileSystem(*connection.context);
            const auto systems=fs.ListSubSystems();
            if(std::find(systems.begin(),systems.end(),"cspark_shuffle_inputs")==systems.end())
                fs.RegisterSubSystem(shuffle_input_file_system(runtime_inputs->store));
        });
        NativeTaskOutputFactory outputs;
        if(sinks) outputs=[&](uint32_t output,const auto &types) {
            set_native_metadata(output,types);
            return NativeTaskOutputSink{[&,output](duckdb::DataChunk &batch){append(output,batch);}};
        };
        auto root = restore_native_task(connection,computation?computation->fragment():fragment,inputs,outputs,computation);
        if(runtime_inputs && !runtime_inputs->scan_keys.empty())prepare_native_scan_filters(connection,*root);
        if(fragment.offset || fragment.rank)bind_native_task_partition(*root,spec.identity.task_id);
        root->ResolveOperatorTypes();
        if (!sinks) set_native_metadata(spec.output_ports.front().port,root->types);
        if(trace)bind_ns.fetch_add(ns(now(), bind_begin), std::memory_order_relaxed);
        return root;

    }};
    const auto query_begin = now();
    try {executor.query(plan, [&](duckdb_data_chunk chunk) {
        executor.check_stopped();
        if(!sinks)append(port.port,*reinterpret_cast<duckdb::DataChunk *>(chunk));
        return true;
    });} catch(...) {
        executor.check_stopped();
        if(runtime_inputs) {
            const auto failure=runtime_inputs->failure();
            if(failure)throw ShuffleFetchFailure(failure->first,failure->second);
        }
        throw;
    }
    const auto query_end = now();
    executor.check_stopped();
    std::vector<OutputFile> result;
    if(partition_writer)result=partition_writer->finish(hashes);
    else for(const auto &output : spec.output_ports) {
        executor.check_stopped();
        auto files=writers.at(output.port)->finish(hashes,blocks);
        result.insert(result.end(),std::make_move_iterator(files.begin()),std::make_move_iterator(files.end()));
    }
    const auto finish_end = now();
    if(trace)capture_log([&] {
        uint64_t rows=0, bytes=0;
        for(const auto &file:result){rows+=file.rows;bytes+=file.bytes;}
        LogRecord record("worker", "task_execution", "DEBUG", "fragment_execution_timing");
        record.context(task_log_context(spec.identity)).field("message", "")
            .field("setup_ns", ns(query_begin, fragment_begin))
            .field("bind_ns", bind_ns.load()).field("query_ns", ns(query_end, query_begin))
            .field("append_ns", append_ns.load()).field("append_calls", append_calls.load())
            .field("finish_ns", ns(finish_end, query_end)).field("fragment_ns", ns(finish_end, fragment_begin))
            .field("native_sinks", uint64_t(sinks)).field("output_rows", rows).field("output_bytes", bytes);
        emit_log(std::cout, std::move(record));
    });
    return result;
}
} // namespace cspark::worker_detail
