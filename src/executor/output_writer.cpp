#include "cspark/executor/output_writer.hpp"
#include "cspark/common/partition_rows.hpp"
#include "output_fingerprint.hpp"
#include <type_traits>
#include <deque>
#include <duckdb.hpp>
#include <duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/execution/operator/persistent/copy_batch_slicer.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parallel/thread_context.hpp>

namespace cspark {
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

    Impl(DuckDBExecutor &executor, Schema fields, std::vector<std::filesystem::path> paths,
         std::optional<size_t> key, std::shared_ptr<DuckDBInstance> instance, bool field_ids, bool direct, PartitionWriteMode mode, std::vector<size_t> keys, std::optional<std::filesystem::path> backing, bool sparse)
        : owner(executor), schema(decode_duckdb_schema(fields)), files(std::move(paths)), hash_columns(std::move(keys)),
          sink(std::move(instance)), connection(*reinterpret_cast<d::Connection *>(sink.connection_)),
          thread(*connection.context), context(*connection.context, thread, nullptr), function("parquet"), direct_buckets(direct),omit_empty(sparse) {
        if (mode != PartitionWriteMode::Immediate && mode != PartitionWriteMode::Buffered)
            throw std::invalid_argument("invalid partition write mode");
        if (key) {
            if (!hash_columns.empty()) throw std::invalid_argument("ambiguous hash columns");
            hash_columns.push_back(*key);
        }
        const bool keyed = !hash_columns.empty();
        container=std::move(backing);
        buffered = mode == PartitionWriteMode::Buffered && keyed && files.size() > 1;
        if(container && (!keyed || files.size()<=1 || container->parent_path()!=files.front().parent_path()))
            throw std::invalid_argument("Shuffle container requires partitioned output in one private directory");
        if (DuckDBExecutor::version() != "v2.0.0") throw std::runtime_error("output writer requires DuckDB v2.0.0");
        if (files.empty() || files.size() > UINT32_MAX || (direct && hash_columns.size() != 1) || (!keyed && files.size() != 1) ||
            std::any_of(hash_columns.begin(), hash_columns.end(), [&](size_t column) { return column >= schema.size(); }))
            throw std::invalid_argument("invalid output writer layout");
        check_stopped();
        sink.query("LOAD parquet");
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
            owner.instance_->output_fingerprints_,files,[this]{check_stopped();},container);
        buckets.resize(files.size());
        if (keyed) splitter = std::make_unique<PartitionRowSplitter>(static_cast<uint32_t>(files.size()), split_capacity);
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
    void set_file_metadata(const std::map<std::string, std::string> &metadata) {
        check_stopped();
        if (metadata_set || finished || std::any_of(buckets.begin(), buckets.end(), [](const auto &bucket) {
            return bucket.global || !bucket.pending.empty() || bucket.rows;
        })) throw std::logic_error("file metadata must be set once before writing");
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
        metadata_set = true;
    }
    void open(size_t index) {
        auto &bucket = buckets[index];
        if (bucket.global) return;
        check_stopped();
        bucket.global = function.copy_to_initialize_global(*connection.context, *bind, files[index].string());
        if (!buffered) bucket.local = function.copy_to_initialize_local(context, *bind);
    }
    void write_parquet(size_t index, d::DataChunk &chunk) {
        check_stopped();
        open(index);
        auto &bucket = buckets[index];
        function.copy_to_sink(context, *bind, *bucket.global, *bucket.local, chunk);
        bucket.rows += chunk.size();
    }
    void flush_batch(size_t index) {
        auto &bucket=buckets[index];
        check_stopped();open(index);
        const auto rows=bucket.pending.front()->Count();
        auto prepared=function.prepare_batch(*connection.context,*bind,*bucket.global,std::move(bucket.pending.front()));
        bucket.pending.pop_front();check_stopped();
        function.flush_batch(*connection.context,*bind,*bucket.global,*prepared);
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
        validate_chunk(handle, schema);
        auto &chunk = *reinterpret_cast<d::DataChunk *>(handle);
        if (!chunk.size()) return;
        if (hash_columns.empty()) { write(0, chunk); return; }
        static_assert(std::is_same<d::sel_t, uint32_t>::value, "partition row index representation changed");
        if (chunk.size() > UINT32_MAX) throw std::invalid_argument("partition batch exceeds row index capacity");
        const auto count = static_cast<uint32_t>(chunk.size());
        if (count > split_capacity) {
            split_capacity = count;
            splitter = std::make_unique<PartitionRowSplitter>(static_cast<uint32_t>(buckets.size()), split_capacity);
        }
        if(direct_buckets){
            auto &vector=chunk.data[hash_columns.front()];
            if(vector.GetType()!=d::LogicalType::BIGINT)throw std::invalid_argument("range bucket must be non-NULL BIGINT");
            d::UnifiedVectorFormat format;vector.ToUnifiedFormat(chunk.size(),format);
            const auto values=d::UnifiedVectorFormat::GetData<int64_t>(format);
            if(schema[hash_columns.front()].nullable && format.validity.CanHaveNull())for(d::idx_t row=0;row<chunk.size();++row)
                if(!format.validity.RowIsValid(format.sel->get_index(row)))
                    throw std::invalid_argument("range bucket must be non-NULL BIGINT");
            splitter->split_partitions(values,count,format.sel->data());
        }else{
            d::Vector hashes(d::LogicalType::HASH);
            d::VectorOperations::Hash(chunk.data[hash_columns.front()], hashes, chunk.size());
            for (size_t i = 1; i < hash_columns.size(); ++i)
                d::VectorOperations::CombineHash(hashes, chunk.data[hash_columns[i]], chunk.size());
            hashes.Flatten(chunk.size());
            const auto values = d::FlatVector::GetData<d::hash_t>(hashes);
            splitter->split_hashes(values, count);
        }
        // Slice rebinds each column from the original batch. Both native sinks
        // consume/copy it during write, so only the empty wrapper is reused.
        d::DataChunk selected;
        selected.InitializeEmpty(chunk.GetTypes());
        for (auto index : splitter->active_partitions()) {
            check_stopped();
            const auto rows = splitter->selection(index);
            if (!rows.count) continue;
            d::SelectionVector selection(rows.rows, rows.count);
            selected.Slice(chunk, selection, rows.count);
            write(index, selected);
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
                result.push_back({0,0,fingerprint_bytes("").sha256,{}});continue;
            }
            open(index); // Legacy/final outputs retain schema-bearing empty files.
            if (!buffered) function.copy_to_combine(context, *bind, *bucket.global, *bucket.local);
            check_stopped();
            function.copy_to_finalize(*connection.context, *bind, *bucket.global);
            check_stopped();
            const auto receipt = fingerprints->receipt(files[index]);
            const auto location=fingerprints->location(files[index]);
            auto segments=fingerprints->segments(files[index]);
            if(segments ? validate_file_segments(*segments,std::filesystem::file_size(location.first))!=receipt.bytes :
                receipt.bytes+location.second!=std::filesystem::file_size(location.first))
                throw std::runtime_error("output changed after fingerprint close");
            result.push_back({bucket.rows,receipt.bytes,receipt.sha256,location.first,location.second,bool(container),std::move(segments)});
            bucket.local.reset(); bucket.global.reset();
        }
        connection.Commit();
        // Finalized files are ordinary readable local files, including while
        // this writer object is still alive. No write handle remains here.
        fingerprints.reset();
        finished = true;
        return result;
    }
};
ParquetOutputWriter::ParquetOutputWriter(DuckDBExecutor &executor, Schema schema,
    std::vector<std::filesystem::path> files, std::optional<size_t> hash_column, bool field_ids, bool direct_buckets, PartitionWriteMode mode, std::vector<size_t> hash_columns, std::optional<std::filesystem::path> container, bool omit_empty)
    : impl_(std::make_unique<Impl>(executor, std::move(schema), std::move(files), hash_column, executor.instance_, field_ids, direct_buckets, mode, std::move(hash_columns),std::move(container),omit_empty)) {}
ParquetOutputWriter::~ParquetOutputWriter() = default;
void ParquetOutputWriter::set_file_metadata(const std::map<std::string, std::string> &metadata) { impl_->set_file_metadata(metadata); }
void ParquetOutputWriter::append(duckdb_data_chunk chunk) { impl_->append(chunk); }
std::vector<WrittenPartition> ParquetOutputWriter::finish() { return impl_->finish(); }
void ParquetOutputWriter::request_stop() { impl_->sink.request_stop(); }
} // namespace cspark
