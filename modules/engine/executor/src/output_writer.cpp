#include "lemo/common/environment.hpp"
#include "lemo/executor/output_writer.hpp"
#include "lemo/executor/detail/shuffle_experiment.hpp"
#include "lemo/common/partition_rows.hpp"
#include "output_fingerprint.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/log_record.hpp"
#include <iostream>
#include <type_traits>
#include <deque>
#include <cstdlib>
#include <duckdb.hpp>
#include <duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/execution/operator/persistent/copy_batch_slicer.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/extension/extension_loader.hpp>
#include <duckdb/parallel/thread_context.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>

namespace lemo {
namespace d = duckdb;
struct ParquetOutputWriter::Impl {
    DuckDBExecutor &owner;
    DuckDBSchema schema;
    std::vector<std::filesystem::path> files;
    std::vector<size_t> hash_columns;
    DuckDBExecutor sink;
    d::Connection &connection;
    d::ThreadContext thread;
    d::ExecutionContext context;
    std::unique_ptr<executor_detail::OutputFingerprintRegistration> fingerprints;
    d::CopyFunction function;
    d::unique_ptr<d::FunctionData> bind;
    d::CopyInfo copy_info;
    bool metadata_set = false;
    bool required_fields = false;
    std::string experiment = "baseline";
    executor_detail::OutputWriteTrace clock;
    uint64_t validation_ns=0, hash_ns=0, partition_ns=0, slice_ns=0, open_ns=0,
        sink_ns=0, combine_ns=0, finalize_ns=0, prepare_batch_ns=0, flush_batch_ns=0;
    uint64_t stamp() const { return clock.now(); }
    void add(uint64_t &counter,uint64_t begin) const { if(clock.enabled)counter+=clock.now()-begin; }
    struct Bucket {
        d::unique_ptr<d::GlobalFunctionData> global;
        d::unique_ptr<d::LocalFunctionData> local;
        std::deque<d::unique_ptr<d::ColumnDataCollection>> pending;
        uint64_t rows = 0;
    };
    std::vector<Bucket> buckets;
    bool finished = false;
    bool direct_buckets = false;
    bool buffered = false;
    bool omit_empty = false;
    d::optional_idx batch_rows, batch_bytes;
    d::unique_ptr<d::CopyBatchSlicer> batch_slicer;
    std::optional<std::filesystem::path> container;
    uint32_t split_capacity = STANDARD_VECTOR_SIZE;
    std::unique_ptr<PartitionRowSplitter> splitter;

    Impl(DuckDBExecutor &executor, StorageSchema fields, std::vector<std::filesystem::path> paths,
         std::optional<size_t> key, std::shared_ptr<DuckDBInstance> instance, bool field_ids, bool direct, PartitionWriteMode mode, std::vector<size_t> keys, std::optional<std::filesystem::path> backing, bool sparse,std::shared_ptr<BlockSinkFactory> output_store,bool shuffle_output,
         std::vector<size_t> exact_partition_statistics_columns)
        : owner(executor), schema(decode_duckdb_schema(fields)), files(std::move(paths)), hash_columns(std::move(keys)),
          sink(std::move(instance)), connection(*reinterpret_cast<d::Connection *>(sink.connection_)),
          thread(*connection.context), context(*connection.context, thread, nullptr), function("parquet"), direct_buckets(direct),omit_empty(sparse) {
        if (mode != PartitionWriteMode::Immediate && mode != PartitionWriteMode::Buffered)
            throw std::invalid_argument("invalid partition write mode");
        if (key) {
            if (!hash_columns.empty()) throw std::invalid_argument("ambiguous hash columns");
            hash_columns.push_back(*key);
        }
        const bool keyed = direct_buckets || !hash_columns.empty();
        container=std::move(backing);
        // Partitioned Shuffle must not retain one pinned Parquet append state
        // per bucket. Native collections release append pins between chunks,
        // so the shared DuckDB buffer manager can spill across all buckets.
        buffered = keyed && files.size() > 1 &&
            (shuffle_output || mode == PartitionWriteMode::Buffered);
        if(container && (!keyed || files.size()<=1 || container->parent_path()!=files.front().parent_path()))
            throw std::invalid_argument("Shuffle container requires partitioned output in one private directory");
        if (DuckDBExecutor::version() != "v2.0.0") throw std::runtime_error("output writer requires DuckDB v2.0.0");
        if (files.empty() || files.size() > UINT32_MAX || (direct && hash_columns.size() > 1) || (!keyed && files.size() != 1) ||
            std::any_of(hash_columns.begin(), hash_columns.end(), [&](size_t column) { return column >= schema.size(); }))
            throw std::invalid_argument("invalid output writer layout");
        check_stopped();
        ensure_parquet_loaded();
        connection.BeginTransaction();
        auto &entry = d::Catalog::GetEntry<d::CopyFunctionCatalogEntry>(*connection.context, "system", "main", "parquet");
        function = entry.function;
        if (!function.copy_to_bind || !function.copy_to_initialize_global || !function.copy_to_initialize_local ||
            !function.copy_to_sink || !function.copy_to_combine || !function.copy_to_finalize)
            throw std::runtime_error("incomplete Parquet copy callbacks");
        d::vector<d::Identifier> names;
        d::vector<d::LogicalType> types;
        for (const auto &field : schema) {
            names.push_back(d::Identifier(field.name));
            types.push_back(field.type);
        }
        auto &info = copy_info;
        info.is_from = false;
        info.format = "parquet";
        for (const auto column : exact_partition_statistics_columns) {
            if (!field_ids || keyed || shuffle_output || column >= schema.size())
                throw std::invalid_argument("exact partition statistics require a managed table column");
            const auto type = schema[column].type.id();
            if (type != d::LogicalTypeId::VARCHAR && type != d::LogicalTypeId::BLOB &&
                type != d::LogicalTypeId::FLOAT && type != d::LogicalTypeId::DOUBLE)
                throw std::invalid_argument("exact partition statistics require a byte or floating-point column");
            info.options["lemo_exact_string_statistics_column"].push_back(d::Value::UBIGINT(column));
        }
        if(shuffle_output) {
            const auto value=lemo::get_environment("LEMO_WORKER_SHUFFLE_PARQUET_EXPERIMENT");
            if(value)experiment=value;
            executor_detail::validate_shuffle_experiment_trace(experiment,clock.enabled);
            if(experiment=="no-bloom")info.options["write_bloom_filter"]={d::Value::BOOLEAN(false)};
            else if(experiment=="no-dictionary")info.options["dictionary_size_limit"]={d::Value::INTEGER(0)};
            else if(experiment=="no-statistics")info.options["lemo_write_statistics"]={d::Value::BOOLEAN(false)};
            else if(experiment!="baseline")throw std::invalid_argument("unknown Shuffle Parquet experiment");
        }
        if (field_ids) {
            d::child_list_t<d::Value> ids;
            for (const auto &field : schema) {
                if (field.id > INT32_MAX) throw std::invalid_argument("Parquet field ID exceeds signed int");
                ids.emplace_back(field.name,d::Value::INTEGER(static_cast<int32_t>(field.id)));
            }
            info.options["field_ids"] = {d::Value::STRUCT(std::move(ids))};
        }
        d::CopyFunctionBindInput input(info);
        bind = function.copy_to_bind(*connection.context, input, names, types);
        if (buffered && (!function.prepare_batch || !function.flush_batch || !function.desired_batch_size))
            throw std::runtime_error("incomplete Parquet batch callbacks");
        if(buffered) {
            batch_rows=function.desired_batch_size(*connection.context,*bind);
            if(!batch_rows.IsValid() || !batch_rows.GetIndex())throw std::runtime_error("invalid native Parquet batch size");
            // Bound preparation of one Shuffle row group, not engine memory.
            // The native byte slicer handles variable payloads and wide rows.
            batch_bytes=std::max<uint64_t>(1,owner.resources().memory_bytes/8);
            batch_slicer=d::make_uniq<d::CopyBatchSlicer>(types,batch_bytes);
        }
        owner.initialize_shared("output-fingerprint-v1",[&] {
            if (owner.instance_->output_fingerprints_) return;
            auto registry = std::make_shared<executor_detail::OutputFingerprintRegistry>();
            d::FileSystem::GetFileSystem(*connection.context).RegisterSubSystem(
                d::make_uniq<executor_detail::OutputFingerprintFileSystem>(registry));
            owner.instance_->output_fingerprints_ = std::move(registry);
        });
        fingerprints = std::make_unique<executor_detail::OutputFingerprintRegistration>(
            owner.instance_->output_fingerprints_,files,[this]{check_stopped();},container,std::move(output_store));
        buckets.resize(files.size());
        if (keyed) splitter = std::make_unique<PartitionRowSplitter>(static_cast<uint32_t>(files.size()), split_capacity);
    }
    void ensure_parquet_loaded() {
        if (!connection.context->db->ExtensionIsLoaded("parquet")) {
            sink.query("LOAD parquet");
            return;
        }
        // PhysicalLoad also refreshes the calling connection's search path.
        d::ExtensionLoader::RefreshSearchPath(*connection.context);
    }
    ~Impl() {
        // Wake out-of-order admissions before DuckDB drains/aborts async IO
        // during member destruction, including non-cancellation failures.
        if (fingerprints) fingerprints->abort();
    }
    void check_stopped() const {
        owner.check_stopped();
        sink.check_stopped();
    }
    bool output_started() const {
        return finished || std::any_of(buckets.begin(), buckets.end(), [](const auto &bucket) {
            return bucket.global || !bucket.pending.empty() || bucket.rows;
        });
    }
    void apply_required_fields() {
        if (!function.copy_to_propagate_statistics)
            throw std::runtime_error("Parquet copy lacks nullability propagation");
        d::vector<d::optional_ptr<d::BaseStatistics>> columns(schema.size());
        d::vector<d::unique_ptr<d::BaseStatistics>> owned;
        for (size_t index = 0; index < schema.size(); ++index) {
            const auto &field = schema[index];
            if (field.nullable) continue;
            auto statistics = d::BaseStatistics::CreateUnknown(field.type);
            statistics.Set(d::StatsInfo::CANNOT_HAVE_NULL_VALUES);
            owned.push_back(d::make_uniq<d::BaseStatistics>(std::move(statistics)));
            columns[index] = owned.back().get();
        }
        d::CopyToPropagateStatsInput input{*connection.context, *bind, columns};
        function.copy_to_propagate_statistics(input);
    }
    void encode_required_fields() {
        check_stopped();
        if (output_started()) throw std::logic_error("Parquet field repetition must be set before writing");
        apply_required_fields();
        required_fields = true;
    }
    void set_file_metadata(const std::map<std::string, std::string> &metadata) {
        check_stopped();
        if (metadata_set || output_started()) throw std::logic_error("file metadata must be set once before writing");
        if (metadata.empty()) throw std::invalid_argument("empty file metadata");
        d::child_list_t<d::Value> values;
        for (const auto &entry : metadata) {
            if (entry.first.empty()) throw std::invalid_argument("empty file metadata key");
            values.emplace_back(entry.first, d::Value::BLOB_RAW(entry.second));
        }
        copy_info.options["kv_metadata"] = {d::Value::STRUCT(std::move(values))};
        d::vector<d::Identifier> names;
        d::vector<d::LogicalType> types;
        for (const auto &field : schema) {
            names.emplace_back(field.name);
            types.push_back(field.type);
        }
        d::CopyFunctionBindInput input(copy_info);
        bind = function.copy_to_bind(*connection.context, input, names, types);
        if (required_fields) apply_required_fields();
        metadata_set = true;
    }
    void open(size_t index) {
        auto &bucket = buckets[index];
        if (bucket.global) return;
        check_stopped();
        const auto open_begin=stamp();
        bucket.global = function.copy_to_initialize_global(*connection.context, *bind, files[index].string());
        if (!buffered) bucket.local = function.copy_to_initialize_local(context, *bind);
        add(open_ns,open_begin);
    }
    void write_parquet(size_t index, d::DataChunk &chunk) {
        check_stopped();
        open(index);
        auto &bucket = buckets[index];
        const auto sink_begin=stamp();
        function.copy_to_sink(context, *bind, *bucket.global, *bucket.local, chunk);
        add(sink_ns,sink_begin);
        bucket.rows += chunk.size();
    }
    void flush_batch(size_t index) {
        auto &bucket=buckets[index];
        check_stopped();open(index);
        const auto rows=bucket.pending.front()->Count();
        const auto prepare_begin=stamp();
        auto prepared=function.prepare_batch(*connection.context,*bind,*bucket.global,std::move(bucket.pending.front()));
        add(prepare_batch_ns,prepare_begin);
        bucket.pending.pop_front();check_stopped();
        const auto flush_begin=stamp();
        function.flush_batch(*connection.context,*bind,*bucket.global,*prepared);
        add(flush_batch_ns,flush_begin);
        bucket.rows+=rows;check_stopped();
    }
    void write(size_t index, d::DataChunk &chunk) {
        if (!buffered) { write_parquet(index, chunk); return; }
        check_stopped();
        auto &pending = buckets[index].pending;
        for(d::idx_t offset=0;offset<chunk.size();) {
            if(pending.empty() || d::CopyFunctionBatchAnalyzer(*pending.back(),batch_rows,batch_bytes).MeetsFlushCriteria())
                pending.push_back(d::make_uniq<d::ColumnDataCollection>(*connection.context,chunk.GetTypes(),
                    d::ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR));
            auto &slice=batch_slicer->Slice(chunk,offset,*pending.back());
            // Native managed collections retain the only buffered copy. Append
            // releases pins, and finish transfers each native-sized row group.
            pending.back()->Append(slice);
            // Both layouts flush native-sized row groups during append.
            if(d::CopyFunctionBatchAnalyzer(*pending.back(),batch_rows,batch_bytes).MeetsFlushCriteria())
                flush_batch(index);
        }
        check_stopped();
    }
    void append(duckdb_data_chunk handle) {
        check_stopped();
        if (finished) throw std::logic_error("output writer already finished");
        const auto validation_begin=stamp();
        validate_chunk(handle, schema);
        add(validation_ns,validation_begin);
        auto &chunk = *reinterpret_cast<d::DataChunk *>(handle);
        if (!chunk.size()) return;
        if (hash_columns.empty()) {
            if (direct_buckets) throw std::logic_error("direct output requires an explicit partition sidecar");
            write(0, chunk);
            return;
        }
        static_assert(std::is_same<d::sel_t, uint32_t>::value, "partition row index representation changed");
        if (chunk.size() > UINT32_MAX) throw std::invalid_argument("partition batch exceeds row index capacity");
        const auto count = static_cast<uint32_t>(chunk.size());
        if (count > split_capacity) {
            split_capacity = count;
            splitter = std::make_unique<PartitionRowSplitter>(static_cast<uint32_t>(buckets.size()), split_capacity);
        }
        if(direct_buckets){
            const auto partition_begin=stamp();
            auto &vector=chunk.data[hash_columns.front()];
            if(vector.GetType()!=d::LogicalType::BIGINT)throw std::invalid_argument("range bucket must be non-NULL BIGINT");
            d::UnifiedVectorFormat format;vector.ToUnifiedFormat(chunk.size(),format);
            const auto values=d::UnifiedVectorFormat::GetData<int64_t>(format);
            if(schema[hash_columns.front()].nullable && format.validity.CanHaveNull())for(d::idx_t row=0;row<chunk.size();++row)
                if(!format.validity.RowIsValid(format.sel->get_index(row)))
                    throw std::invalid_argument("range bucket must be non-NULL BIGINT");
            splitter->split_partitions(values,count,format.sel->data());
            add(partition_ns,partition_begin);
        }else{
            const auto hash_begin=stamp();
            d::Vector hashes(d::LogicalType::HASH);
            d::VectorOperations::Hash(chunk.data[hash_columns.front()], hashes, chunk.size());
            for (size_t i = 1; i < hash_columns.size(); ++i)
                d::VectorOperations::CombineHash(hashes, chunk.data[hash_columns[i]], chunk.size());
            hashes.Flatten(chunk.size());
            const auto values = d::FlatVector::GetData<d::hash_t>(hashes);
            add(hash_ns,hash_begin);
            const auto partition_begin=stamp();
            splitter->split_hashes(values, count);
            add(partition_ns,partition_begin);
        }
        // Slice rebinds each column from the original batch. Both native sinks
        // consume/copy it during write, so only the empty wrapper is reused.
        d::DataChunk selected;
        selected.InitializeEmpty(chunk.GetTypes());
        for (auto index : splitter->active_partitions()) {
            check_stopped();
            const auto rows = splitter->selection(index);
            if (!rows.count) continue;
            const auto slice_begin=stamp();
            d::SelectionVector selection(rows.rows, rows.count);
            selected.Slice(chunk, selection, rows.count);
            add(slice_ns,slice_begin);
            write(index, selected);
        }
    }
    void append_partitioned(duckdb_data_chunk handle,d::Vector &partitions) {
        check_stopped();
        if(finished || !direct_buckets)throw std::logic_error("partition sidecar requires an open direct-bucket writer");
        const auto validation_begin=stamp();validate_chunk(handle,schema);add(validation_ns,validation_begin);
        auto &chunk=*reinterpret_cast<d::DataChunk *>(handle);
        if(partitions.GetType()!=d::LogicalType::BIGINT || chunk.size()>UINT32_MAX)
            throw std::invalid_argument("invalid partition sidecar type/batch size");
        if(!chunk.size())return;
        const auto count=uint32_t(chunk.size());
        if(count>split_capacity) {split_capacity=count;splitter=std::make_unique<PartitionRowSplitter>(uint32_t(buckets.size()),count);}
        const auto partition_begin=stamp();d::UnifiedVectorFormat format;partitions.ToUnifiedFormat(chunk.size(),format);
        for(d::idx_t row=0;row<chunk.size();++row)if(!format.validity.RowIsValid(format.sel->get_index(row)))
            throw std::invalid_argument("NULL partition sidecar");
        splitter->split_partitions(d::UnifiedVectorFormat::GetData<int64_t>(format),count,format.sel->data());
        add(partition_ns,partition_begin);
        d::DataChunk selected;selected.InitializeEmpty(chunk.GetTypes());
        for(auto index:splitter->active_partitions()) {
            check_stopped();const auto rows=splitter->selection(index);if(!rows.count)continue;
            const auto slice_begin=stamp();d::SelectionVector selection(rows.rows,rows.count);
            selected.Slice(chunk,selection,rows.count);add(slice_ns,slice_begin);write(index,selected);
        }
    }
    std::vector<WrittenPartition> finish() {
        if (finished) throw std::logic_error("output writer already finished");
        std::vector<WrittenPartition> result;
        for (size_t index = 0; index < buckets.size(); ++index) {
            check_stopped();
            auto &bucket = buckets[index];
            while (!bucket.pending.empty()) flush_batch(index);
            if(omit_empty && !bucket.global) {
                result.push_back({0,0,empty_sha256(),{}});continue;
            }
            open(index); // Legacy/final outputs retain schema-bearing empty files.
            if (!buffered) {
                const auto combine_begin=stamp();
                function.copy_to_combine(context, *bind, *bucket.global, *bucket.local);
                add(combine_ns,combine_begin);
            }
            check_stopped();
            const auto finalize_begin=stamp();
            function.copy_to_finalize(*connection.context, *bind, *bucket.global);
            add(finalize_ns,finalize_begin);
            check_stopped();
            const auto receipt = fingerprints->receipt(files[index]);
            const auto location=fingerprints->location(files[index]);
            auto segments=fingerprints->segments(files[index]);
            const auto buffer=fingerprints->buffer(files[index]);
            if(buffer ? buffer->size()!=receipt.bytes :
               (segments ? validate_file_segments(*segments,std::filesystem::file_size(location.first))!=receipt.bytes :
                receipt.bytes+location.second!=std::filesystem::file_size(location.first)))
                throw std::runtime_error("output changed after fingerprint close");
            result.push_back({bucket.rows,receipt.bytes,receipt.sha256,buffer?std::filesystem::path{}:location.first,location.second,bool(container),std::move(segments),buffer});
            bucket.local.reset(); bucket.global.reset();
        }
        connection.Commit();
        // Finalized files are ordinary readable local files, including while
        // this writer object is still alive. No write handle remains here.
        if(clock.enabled)capture_log([&] {
            const auto &io=*fingerprints->trace;
            LogRecord record("worker","shuffle_writer","DEBUG","shuffle_writer_timing");
            record.field("message","").field("output_path",files.front().string())
                .field("experiment",experiment).field("buffered",uint64_t(buffered)).field("buckets",uint64_t(buckets.size()))
                .field("validation_ns",validation_ns).field("hash_ns",hash_ns).field("partition_ns",partition_ns)
                .field("slice_ns",slice_ns).field("open_ns",open_ns).field("sink_ns",sink_ns)
                .field("combine_ns",combine_ns).field("finalize_ns",finalize_ns)
                .field("prepare_batch_ns",prepare_batch_ns).field("flush_batch_ns",flush_batch_ns)
                .field("write_ns",io.write_ns.load()).field("write_calls",io.write_calls.load())
                .field("write_bytes",io.write_bytes.load()).field("ordered_wait_ns",io.ordered_wait_ns.load())
                .field("fingerprint_ns",io.fingerprint_ns.load()).field("close_ns",io.close_ns.load())
                .field("store_append_ns",io.store_append_ns.load()).field("store_seal_ns",io.store_seal_ns.load())
                .field("sync_ns",io.sync_ns.load()).field("sync_calls",io.sync_calls.load());
            emit_log(std::cout,std::move(record));
        });
        fingerprints.reset();
        finished = true;
        return result;
    }
};
ParquetOutputWriter::ParquetOutputWriter(DuckDBExecutor &executor, StorageSchema schema,
    std::vector<std::filesystem::path> files, std::optional<size_t> hash_column, bool field_ids, bool direct_buckets, PartitionWriteMode mode, std::vector<size_t> hash_columns, std::optional<std::filesystem::path> container, bool omit_empty,std::shared_ptr<BlockSinkFactory> output_store,bool shuffle_output,
    std::vector<size_t> exact_partition_statistics_columns)
    : impl_(std::make_unique<Impl>(executor, std::move(schema), std::move(files), hash_column, executor.instance_, field_ids, direct_buckets, mode, std::move(hash_columns),std::move(container),omit_empty,std::move(output_store),shuffle_output,std::move(exact_partition_statistics_columns))) {}
ParquetOutputWriter::~ParquetOutputWriter() = default;
void ParquetOutputWriter::set_file_metadata(const std::map<std::string, std::string> &metadata) { impl_->set_file_metadata(metadata); }
void ParquetOutputWriter::encode_required_fields() { impl_->encode_required_fields(); }
void ParquetOutputWriter::append(duckdb_data_chunk chunk) { impl_->append(chunk); }
namespace {
d::Value export_value(const ResultCell &cell, const d::LogicalType &type) {
    if (!cell) return d::Value(type);
    if (type.id() == d::LogicalTypeId::BLOB) {
        const auto digit = [](char ch) -> unsigned {
            if (ch >= '0' && ch <= '9') return ch - '0';
            if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
            throw std::invalid_argument("invalid result BLOB digit");
        };
        if (cell->compare(0, 2, "\\x") || cell->size() % 2)
            throw std::invalid_argument("invalid result BLOB");
        std::string bytes;
        bytes.reserve((cell->size() - 2) / 2);
        for (size_t i = 2; i < cell->size(); i += 2)
            bytes.push_back(static_cast<char>(digit((*cell)[i]) * 16 + digit((*cell)[i+1])));
        return d::Value::BLOB_RAW(bytes);
    }
    // The public result stream moves DuckDB's date suffix to the end for PG.
    if ((type.id() == d::LogicalTypeId::TIMESTAMP || type.id() == d::LogicalTypeId::TIMESTAMP_TZ) &&
        cell->size() > 3 && cell->compare(cell->size()-3, 3, " BC") == 0) {
        auto text = cell->substr(0, cell->size()-3);
        text.insert(text.find(' '), " (BC)");
        return d::Value(text).DefaultCastAs(type);
    }
    return d::Value(*cell).DefaultCastAs(type);
}
}
void ParquetOutputWriter::append_result(const ResultBatch &batch) {
    if (batch.columns != impl_->schema.size() || batch.rows.size() > STANDARD_VECTOR_SIZE)
        throw std::invalid_argument("invalid result export dimensions");
    if (batch.rows.empty()) return;
    d::vector<d::LogicalType> types;
    for (const auto &field : impl_->schema) types.push_back(field.type);
    d::DataChunk chunk;
    chunk.Initialize(*impl_->connection.context, types, batch.rows.size());
    for (size_t row = 0; row < batch.rows.size(); ++row) {
        if (batch.rows[row].size() != types.size()) throw std::invalid_argument("result row width changed");
        for (size_t col = 0; col < types.size(); ++col)
            chunk.SetValue(col, row, export_value(batch.rows[row][col], types[col]));
    }
    chunk.SetCardinalityUnsafe(batch.rows.size());
    append(reinterpret_cast<duckdb_data_chunk>(&chunk));
}
void ParquetOutputWriter::append_partitioned(duckdb_data_chunk chunk,duckdb::Vector &partitions) { impl_->append_partitioned(chunk,partitions); }
std::vector<WrittenPartition> ParquetOutputWriter::finish() { return impl_->finish(); }
void ParquetOutputWriter::request_stop() { impl_->sink.request_stop(); }
} // namespace lemo
