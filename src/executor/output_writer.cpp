#include "cspark/executor/output_writer.hpp"
#include "cspark/common/partition_rows.hpp"
#include <type_traits>
#include <duckdb.hpp>
#include <duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/execution/execution_context.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parallel/thread_context.hpp>

namespace cspark {
namespace d = duckdb;
struct ParquetOutputWriter::Impl {
    DuckDBExecutor &owner;
    Schema schema;
    std::vector<std::filesystem::path> files;
    std::optional<size_t> hash_column;
    DuckDBExecutor sink;
    d::Connection &connection;
    d::ThreadContext thread;
    d::ExecutionContext context;
    d::CopyFunction function;
    d::unique_ptr<d::FunctionData> bind;
    struct Bucket {
        d::unique_ptr<d::GlobalFunctionData> global;
        d::unique_ptr<d::LocalFunctionData> local;
        uint64_t rows = 0;
    };
    std::vector<Bucket> buckets;
    bool finished = false;
    bool direct_buckets = false;
    uint32_t split_capacity = STANDARD_VECTOR_SIZE;
    std::unique_ptr<PartitionRowSplitter> splitter;
    std::vector<int64_t> range_partitions;

    Impl(DuckDBExecutor &executor, Schema fields, std::vector<std::filesystem::path> paths,
         std::optional<size_t> key, std::shared_ptr<DuckDBInstance> instance, bool field_ids, bool direct)
        : owner(executor), schema(std::move(fields)), files(std::move(paths)), hash_column(key),
          sink(std::move(instance)), connection(*reinterpret_cast<d::Connection *>(sink.connection_)),
          thread(*connection.context), context(*connection.context, thread, nullptr), function("parquet"), direct_buckets(direct) {
        validate_schema(schema);
        if (DuckDBExecutor::version() != "v2.0.0") throw std::runtime_error("output writer requires DuckDB v2.0.0");
        if (files.empty() || files.size() > UINT32_MAX || (direct && !key) || (!key && files.size() != 1) || (key && *key >= schema.size()))
            throw std::invalid_argument("invalid output writer layout");
        owner.check_stopped();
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
            switch (field.type.kind) {
            case TypeKind::BigInt: types.push_back(d::LogicalType::BIGINT); break;
            case TypeKind::Float: types.push_back(d::LogicalType::FLOAT); break;
            case TypeKind::Double: types.push_back(d::LogicalType::DOUBLE); break;
            case TypeKind::SmallInt: types.push_back(d::LogicalType::SMALLINT); break;
            case TypeKind::Integer: types.push_back(d::LogicalType::INTEGER); break;
            case TypeKind::Boolean: types.push_back(d::LogicalType::BOOLEAN); break;
            case TypeKind::Varchar: types.push_back(d::LogicalType::VARCHAR); break;
            case TypeKind::Date: types.push_back(d::LogicalType::DATE); break;
            case TypeKind::Uuid: types.push_back(d::LogicalType::UUID); break;
            case TypeKind::Blob: types.push_back(d::LogicalType::BLOB); break;
            case TypeKind::Timestamp: types.push_back(d::LogicalType::TIMESTAMP); break;
            case TypeKind::Time: types.push_back(d::LogicalType::TIME); break;
            case TypeKind::TinyInt: types.push_back(d::LogicalType::TINYINT); break;
            case TypeKind::UTinyInt: types.push_back(d::LogicalType::UTINYINT); break;
            case TypeKind::USmallInt: types.push_back(d::LogicalType::USMALLINT); break;
            case TypeKind::UInteger: types.push_back(d::LogicalType::UINTEGER); break;
            case TypeKind::UBigInt: types.push_back(d::LogicalType::UBIGINT); break;
            case TypeKind::TimestampTz: types.push_back(d::LogicalType::TIMESTAMP_TZ); break;
            case TypeKind::Decimal: types.push_back(d::LogicalType::DECIMAL(field.type.precision, field.type.scale)); break;
            }
        }
        d::CopyInfo info;
        info.is_from = false;
        info.format = "parquet";
        // Flush at 2048 rows per bucket; this is not a hard byte/RSS limit.
        // DuckDB's buffer manager owns row-group storage and spill.
        info.options["row_group_size"] = {d::Value::UBIGINT(2048)};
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
        buckets.resize(files.size());
        if (key) splitter = std::make_unique<PartitionRowSplitter>(static_cast<uint32_t>(files.size()), split_capacity);
    }
    void open(size_t index) {
        auto &bucket = buckets[index];
        if (bucket.global) return;
        owner.check_stopped();
        bucket.global = function.copy_to_initialize_global(*connection.context, *bind, files[index].string());
        bucket.local = function.copy_to_initialize_local(context, *bind);
    }
    void write(size_t index, d::DataChunk &chunk) {
        open(index);
        auto &bucket = buckets[index];
        function.copy_to_sink(context, *bind, *bucket.global, *bucket.local, chunk);
        bucket.rows += chunk.size();
    }
    void append(duckdb_data_chunk handle) {
        owner.check_stopped();
        if (finished) throw std::logic_error("output writer already finished");
        validate_chunk(handle, schema);
        auto &chunk = *reinterpret_cast<d::DataChunk *>(handle);
        if (!chunk.size()) return;
        if (!hash_column) { write(0, chunk); return; }
        static_assert(std::is_same<d::sel_t, uint32_t>::value, "partition row index representation changed");
        if (chunk.size() > UINT32_MAX) throw std::invalid_argument("partition batch exceeds row index capacity");
        const auto count = static_cast<uint32_t>(chunk.size());
        if (count > split_capacity) {
            split_capacity = count;
            splitter = std::make_unique<PartitionRowSplitter>(static_cast<uint32_t>(buckets.size()), split_capacity);
        }
        if(direct_buckets){
            range_partitions.resize(count);
            for(d::idx_t row=0;row<chunk.size();++row){
                const auto value=chunk.GetValue(*hash_column,row);
                if(value.IsNull() || value.type()!=d::LogicalType::BIGINT)throw std::invalid_argument("range bucket must be non-NULL BIGINT");
                const auto bucket=value.GetValue<int64_t>();
                if(bucket<0 || uint64_t(bucket)>=buckets.size())throw std::invalid_argument("range bucket outside layout");
                range_partitions[row] = bucket;
            }
            splitter->split_partitions(range_partitions.data(), count);
        }else{
            d::Vector hashes(d::LogicalType::HASH);
            d::VectorOperations::Hash(chunk.data[*hash_column], hashes, chunk.size());
            hashes.Flatten(chunk.size());
            const auto values = d::FlatVector::GetData<d::hash_t>(hashes);
            splitter->split_hashes(values, count);
        }
        for (uint32_t index = 0; index < buckets.size(); ++index) {
            owner.check_stopped();
            const auto rows = splitter->selection(index);
            if (!rows.count) continue;
            d::SelectionVector selection(rows.rows, rows.count);
            d::DataChunk selected;
            selected.InitializeEmpty(chunk.GetTypes());
            selected.Slice(chunk, selection, rows.count);
            write(index, selected);
        }
    }
    std::vector<WrittenPartition> finish() {
        if (finished) throw std::logic_error("output writer already finished");
        std::vector<WrittenPartition> result;
        for (size_t index = 0; index < buckets.size(); ++index) {
            open(index); // Empty partitions still produce valid schema-bearing files.
            auto &bucket = buckets[index];
            function.copy_to_combine(context, *bind, *bucket.global, *bucket.local);
            owner.check_stopped();
            function.copy_to_finalize(*connection.context, *bind, *bucket.global);
            owner.check_stopped();
            result.push_back({bucket.rows, std::filesystem::file_size(files[index])});
            bucket.local.reset(); bucket.global.reset();
        }
        connection.Commit();
        finished = true;
        return result;
    }
};
ParquetOutputWriter::ParquetOutputWriter(DuckDBExecutor &executor, Schema schema,
    std::vector<std::filesystem::path> files, std::optional<size_t> hash_column, bool field_ids, bool direct_buckets)
    : impl_(std::make_unique<Impl>(executor, std::move(schema), std::move(files), hash_column, executor.instance_, field_ids, direct_buckets)) {}
ParquetOutputWriter::~ParquetOutputWriter() = default;
void ParquetOutputWriter::append(duckdb_data_chunk chunk) { impl_->append(chunk); }
std::vector<WrittenPartition> ParquetOutputWriter::finish() { return impl_->finish(); }
void ParquetOutputWriter::request_stop() { impl_->sink.request_stop(); }
} // namespace cspark
