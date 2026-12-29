#include "lemo/protocol/task_analysis.hpp"
#include "preserved_table_input.hpp"
#include "lemo/catalog/managed_types.hpp"
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include "lemo/common/iceberg_day.hpp"
#include "lemo/native_planning/metrics.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/floating_point.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/duckdb/types.hpp"
#include <duckdb/common/types/timestamp.hpp>
#include "task_computation.hpp"
#include "task_activity.hpp"
#include <duckdb/main/client_context_state.hpp>
#include "lemo/common/query_trace.h"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/protocol/log_context.hpp"
#include <atomic>
#include <chrono>
#include <iostream>
#include "lemo/native_planning/offset.hpp"
#include "lemo/native_planning/range.hpp"
#include "shuffle_input_filesystem.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/worker/duckdb_shuffle_writer.hpp"
#include "lemo/storage/storage.hpp"
#include <algorithm>
#include <memory>
#include <optional>
#include <mutex>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/types/date.hpp>
#include "lemo/storage/immutable_file.hpp"
#include <duckdb/planner/logical_operator.hpp>
#include <duckdb/planner/operator/logical_extension_operator.hpp>
#include <duckdb/planner/operator/logical_copy_to_file.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp>
#include <duckdb/parser/parsed_data/copy_info.hpp>
#include <array>
#include <cstdlib>
#include <fstream>
#include <string_view>
#include <type_traits>
#include <variant>

namespace lemo::worker_detail {
namespace fs = std::filesystem;
namespace {
// The terminal output port has a variable file set. Its file ordinal is not an
// Iceberg partition value. Partition values come from the validated Parquet.
class PartitionedTableWriter {
    using BatchValue = std::variant<std::monostate, int64_t, uint64_t, duckdb::hugeint_t, std::string_view>;
    using KeyValue = std::variant<std::monostate, int64_t, uint64_t, duckdb::hugeint_t, std::string>;
    using BatchKey = std::vector<BatchValue>;
    using Key = std::vector<KeyValue>;
    using Id = duckdb::LogicalTypeId;
    struct Field {
        size_t column;
        duckdb::LogicalType type;
        bool day;
    };
    struct Active {
        uint32_t index;
        std::unique_ptr<ParquetOutputWriter> writer;
    };
public:
    PartitionedTableWriter(DuckDBExecutor &executor, const TableOutput &table,
                        fs::path temporary, fs::path committed)
        : executor_(executor),table_(table),temporary_(std::move(temporary)),committed_(std::move(committed)) {
        const auto add = [&](uint32_t source, bool day) {
            const auto field = std::find_if(table_.schema.begin(), table_.schema.end(),
                [source](const auto &column) { return column.id == source; });
            if (field == table_.schema.end()) throw std::invalid_argument("partition source missing");
            const auto column = static_cast<size_t>(field - table_.schema.begin());
            fields_.push_back({column, decode_duckdb_type(field->type), day});
            const auto id = fields_.back().type.id();
            if (id == Id::VARCHAR || id == Id::BLOB ||
                id == Id::FLOAT || id == Id::DOUBLE)
                exact_columns_.push_back(column);
        };
        add(table_.partition_source(), table_.partition_spec && table_.partition_spec->transform == "day");
        if (table_.partition_spec)
            for (const auto &field : table_.partition_spec->additional_fields)
                add(field.source_id, field.transform == "day");
    }
    void set_metadata(std::map<std::string,std::string> metadata) {
        std::lock_guard guard(mutex_);
        metadata_=std::move(metadata);
    }
    void order_input(duckdb::Connection &connection, duckdb::unique_ptr<duckdb::LogicalOperator> &root) const {
        namespace d = duckdb;
        const auto columns = root->GetColumnBindings();
        if (columns.size() != table_.schema.size() || root->types.size() != columns.size())
            throw std::invalid_argument("partition writer input width mismatch");
        const auto unary = [&](const char *name, d::unique_ptr<d::Expression> input) {
            d::vector<d::unique_ptr<d::Expression>> arguments;
            arguments.push_back(std::move(input));
            return bind_native_scalar(connection, "main", name, std::move(arguments), false);
        };
        d::vector<d::BoundOrderByNode> orders;
        for (const auto &field : fields_) {
            if (!root->types[field.column].EqualsIncludingCollation(field.type))
                throw std::invalid_argument("partition writer input type mismatch");
            const auto column = [&] {
                return d::make_uniq<d::BoundColumnRefExpression>(root->types[field.column], columns[field.column]);
            };
            d::unique_ptr<d::Expression> key = column();
            if (field.day && fields_.size() > 1) {
                // Integer floor division preserves UTC microseconds on both sides of the epoch.
                const auto constant = [](int64_t value) {
                    return d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(value));
                };
                const auto binary = [&](const char *name, d::unique_ptr<d::Expression> left, int64_t right) {
                    d::vector<d::unique_ptr<d::Expression>> arguments;
                    arguments.push_back(std::move(left));
                    arguments.push_back(constant(right));
                    return bind_native_scalar(connection, "main", name, std::move(arguments), false);
                };
                constexpr int64_t micros_per_day = 86400000000LL;
                auto micros = unary("epoch_us", std::move(key));
                auto negative = bind_native_comparison(connection, micros->Copy(), constant(0),
                    d::ExpressionType::COMPARE_LESSTHAN);
                auto nonnegative_day = binary("//", micros->Copy(), micros_per_day);
                auto negative_day = binary("-", binary("//", binary("+", std::move(micros), 1), micros_per_day), 1);
                key = d::make_uniq<d::BoundCaseExpression>(std::move(negative), std::move(negative_day),
                    std::move(nonnegative_day));
            } else if (field.type.id() == Id::VARCHAR) {
                key = unary("encode", std::move(key));
            }
            orders.emplace_back(d::OrderType::ASCENDING, d::OrderByNullType::NULLS_FIRST, std::move(key));
            // Iceberg distinguishes signed zeros and uses one canonical NaN key.
            if (field.type.id() == Id::FLOAT || field.type.id() == Id::DOUBLE) {
                auto zero = d::make_uniq<d::BoundConstantExpression>(
                    field.type.id() == Id::FLOAT ? d::Value::FLOAT(0) : d::Value::DOUBLE(0));
                auto is_zero = bind_native_comparison(connection, column(), std::move(zero),
                    d::ExpressionType::COMPARE_EQUAL);
                auto ordinary = d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false));
                auto sign = d::make_uniq<d::BoundCaseExpression>(std::move(is_zero),
                    unary("signbit", column()), std::move(ordinary));
                orders.emplace_back(d::OrderType::ASCENDING, d::OrderByNullType::NULLS_FIRST, std::move(sign));
            }
        }
        auto sorted = d::make_uniq<d::LogicalOrder>(std::move(orders));
        sorted->children.push_back(std::move(root));
        sorted->ResolveOperatorTypes();
        root = std::move(sorted);
    }
    void append(duckdb::DataChunk &chunk) {
        std::lock_guard guard(mutex_);
        std::vector<duckdb::UnifiedVectorFormat> vectors(fields_.size());
        for (size_t i = 0; i < fields_.size(); ++i)
            chunk.data[fields_[i].column].ToUnifiedFormat(chunk.size(), vectors[i]);
        BatchKey previous(fields_.size()), key(fields_.size());
        std::vector<duckdb::sel_t> rows;
        rows.reserve(chunk.size());
        const auto flush = [&] {
            executor_.check_stopped();
            Key owned(fields_.size());
            for (size_t i = 0; i < fields_.size(); ++i)
                owned[i] = std::visit([](const auto &value) -> KeyValue {
                    if constexpr (std::is_same_v<std::decay_t<decltype(value)>, std::string_view>)
                        return std::string(value);
                    else
                        return value;
                }, previous[i]);
            auto &writer = for_key(owned);
            duckdb::SelectionVector selection(rows.data(), rows.size());
            duckdb::DataChunk selected;
            selected.InitializeEmpty(chunk.GetTypes());
            selected.Slice(chunk, selection, rows.size());
            writer.append(reinterpret_cast<duckdb_data_chunk>(&selected));
            rows.clear();
        };
        for (duckdb::idx_t row = 0; row < chunk.size(); ++row) {
            for (size_t i = 0; i < fields_.size(); ++i)
                key[i] = partition_value(chunk, fields_[i], vectors[i], row);
            if (!rows.empty() && key != previous) flush();
            previous.swap(key);
            rows.push_back(static_cast<duckdb::sel_t>(row));
        }
        if (!rows.empty()) flush();
    }
    std::vector<OutputFile> finish(std::vector<std::string> *hashes,
                                   std::vector<MaterializedShuffleBlock> *blocks) {
        if(!next_) (void)for_key(Key(fields_.size()));
        if (active_) close();
        for (const auto &file : outputs_) {
            if (hashes) hashes->push_back(file.sha256);
            if (blocks) blocks->push_back({file.path, 0, file.bytes, false, file.sha256});
        }
        return std::move(outputs_);
    }
private:
    static BatchValue partition_value(duckdb::DataChunk &chunk, const Field &field,
                                      const duckdb::UnifiedVectorFormat &vector, duckdb::idx_t row) {
        const auto index = vector.sel->get_index(row);
        BatchValue key;
        if (vector.validity.RowIsValid(index)) {
            if (field.type.id() == Id::DATE) {
                const auto date = duckdb::UnifiedVectorFormat::GetData<duckdb::date_t>(vector)[index];
                if (!date.IsFinite()) throw std::invalid_argument("DATE partition requires a finite date");
                key = int64_t(date.days);
            } else if (field.type.id() == Id::INTEGER) {
                key = int64_t(duckdb::UnifiedVectorFormat::GetData<int32_t>(vector)[index]);
            } else if (field.type.id() == Id::BOOLEAN) {
                key = int64_t(duckdb::UnifiedVectorFormat::GetData<bool>(vector)[index]);
            } else if (field.type.id() == Id::DECIMAL) {
                switch (chunk.data[field.column].GetType().InternalType()) {
                case duckdb::PhysicalType::INT16:
                    key = int64_t(duckdb::UnifiedVectorFormat::GetData<int16_t>(vector)[index]); break;
                case duckdb::PhysicalType::INT32:
                    key = int64_t(duckdb::UnifiedVectorFormat::GetData<int32_t>(vector)[index]); break;
                case duckdb::PhysicalType::INT64:
                    key = duckdb::UnifiedVectorFormat::GetData<int64_t>(vector)[index]; break;
                case duckdb::PhysicalType::INT128:
                    key = duckdb::UnifiedVectorFormat::GetData<duckdb::hugeint_t>(vector)[index]; break;
                default:
                    throw std::invalid_argument("invalid DECIMAL partition vector");
                }
            } else if (field.type.id() == Id::TIME) {
                const auto time = duckdb::UnifiedVectorFormat::GetData<duckdb::dtime_t>(vector)[index].value;
                if (time < 0 || time >= 86400000000LL)
                    throw std::invalid_argument("Iceberg TIME requires a value within [00:00,24:00)");
                key = time;
            } else if (field.type.id() == Id::UUID) {
                key = duckdb::UnifiedVectorFormat::GetData<duckdb::hugeint_t>(vector)[index];
            } else if (field.type.id() == Id::FLOAT) {
                key = uint64_t(iceberg_float_bits(duckdb::UnifiedVectorFormat::GetData<float>(vector)[index]));
            } else if (field.type.id() == Id::DOUBLE) {
                key = iceberg_float_bits(duckdb::UnifiedVectorFormat::GetData<double>(vector)[index]);
            } else if (field.type.id() == Id::TIMESTAMP || field.type.id() == Id::TIMESTAMP_TZ) {
                const auto micros = field.type.id() == Id::TIMESTAMP
                    ? duckdb::UnifiedVectorFormat::GetData<duckdb::timestamp_t>(vector)[index].value
                    : duckdb::UnifiedVectorFormat::GetData<duckdb::timestamp_tz_t>(vector)[index].value;
                if (!duckdb::timestamp_t(micros).IsFinite())
                    throw std::invalid_argument("Iceberg timestamp partition requires a finite timestamp");
                key = field.day
                    ? int64_t(iceberg_day(micros)) : micros;
            } else if (field.type.id() == Id::VARCHAR || field.type.id() == Id::BLOB) {
                const auto &text = duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(vector)[index];
                key = std::string_view(text.GetData(), text.GetSize());
            } else {
                key = duckdb::UnifiedVectorFormat::GetData<int64_t>(vector)[index];
            }
        }
        return key;
    }

    ParquetOutputWriter &for_key(const Key &key) {
        if (active_ && key == active_key_) return *active_->writer;
        if (next_ == 10000) throw std::invalid_argument("partitioned table Task exceeds its file limit");
        if (active_) close();
        const auto index=next_++;
        auto writer=std::make_unique<ParquetOutputWriter>(executor_,table_.destination.empty()?scalar_storage_schema(table_.schema):(table_.storage_schema.empty()?managed_storage_schema(table_.schema):table_.storage_schema),
            std::vector<fs::path>{temporary_/output_file_name(table_.port,index)},std::nullopt,true,false,
            PartitionWriteMode::Immediate,std::vector<size_t>{},std::nullopt,false,nullptr,false,exact_columns_);
        if(!metadata_.empty())writer->set_file_metadata(metadata_);
        active_key_ = key;
        active_.emplace(Active{index, std::move(writer)});
        return *active_->writer;
    }
    void close() {
        const auto index = active_->index;
        auto files = active_->writer->finish();
        const auto &file=files.at(0);
        outputs_.push_back({index,committed_/file.file.filename(),file.rows,file.bytes,table_.port,{},file.sha256});
        active_.reset();
    }
    DuckDBExecutor &executor_;
    const TableOutput &table_;
    fs::path temporary_,committed_;
    std::vector<Field> fields_;
    std::vector<size_t> exact_columns_;
    uint32_t next_=0;
    std::mutex mutex_;
    Key active_key_;
    std::optional<Active> active_;
    std::map<std::string,std::string> metadata_;
    std::vector<OutputFile> outputs_;
};
namespace d = duckdb;

// DuckDB 2.0.0 TaskNotifier brackets executor steps on any participating
// thread. Never keep a Worker or a connection in the registered callback.
class ActivityObserver final : public d::ClientContextState {
public:
    void watch(const std::shared_ptr<StorageScanSession> &storage) {
        std::lock_guard<std::mutex> lock(mutex_);
        scan_ = storage;
    }
    void OnTaskStart(d::ClientContext &) noexcept override { observe(TaskActivity::Event::Start); }
    void OnTaskStop(d::ClientContext &) noexcept override { observe(TaskActivity::Event::Stop); }
    void observe(TaskActivity::Event event) noexcept {
        try {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto now = std::chrono::steady_clock::now().time_since_epoch();
            const auto edge = activity_.observe(std::this_thread::get_id(), event,
                std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
            if (edge != TaskActivity::GapEdge::None) {
                if (const auto scan = scan_.lock()) {
                    if (edge == TaskActivity::GapEdge::Begin) gap_start_ = scan->read_stats();
                    else {
                        longest_start_ = gap_start_;
                        longest_end_ = scan->read_stats();
                    }
                }
            }
        } catch (...) {
            failed_ = true;
        }
    }
    struct Observation {
        TaskActivity::Summary tasks;
        std::optional<ScanReadStats> before, after;
    };
    std::optional<Observation> summary() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (failed_) return {};
        auto tasks = activity_.summary();
        if (!tasks) return {};
        return Observation{*tasks, longest_start_, longest_end_};
    }

private:
    std::atomic<bool> failed_{false};
    std::mutex mutex_;
    TaskActivity activity_;
    std::weak_ptr<StorageScanSession> scan_;
    std::optional<ScanReadStats> gap_start_, longest_start_, longest_end_;
};

struct ActivityRegistration {
    const std::string key = "lemo.worker.fragment_activity";
    d::shared_ptr<d::ClientContext> context;
    d::shared_ptr<ActivityObserver> observer;

    void attach(d::Connection &connection) {
        observer = connection.context->registered_state->GetOrCreate<ActivityObserver>(key);
        context = connection.context;
    }
    ~ActivityRegistration() {
        if (context) capture_log([&] { context->registered_state->Remove(key); });
    }
};

class ShuffleRouteState final : public d::OperatorState {
public:
    NativeBoundaryEncoder encoder;
};

class PhysicalShuffleRoute final : public d::PhysicalOperator {
public:
    PhysicalShuffleRoute(d::PhysicalPlan &plan, d::vector<d::LogicalType> types,
                         std::vector<size_t> keys, uint32_t buckets, bool encode)
        : PhysicalOperator(plan,d::PhysicalOperatorType::EXTENSION,std::move(types),0),
          keys_(std::move(keys)), buckets_(buckets), encode_(encode) {}
    bool ParallelOperator() const override { return true; }
    d::unique_ptr<d::OperatorState> GetOperatorState(d::ExecutionContext &) const override {
        return d::make_uniq<ShuffleRouteState>();
    }
    d::OperatorResultType Execute(d::ExecutionContext &, d::DataChunk &input, d::DataChunk &output,
                                  d::GlobalOperatorState &, d::OperatorState &state) const override {
        const bool encode_keys = std::any_of(keys_.begin(), keys_.end(), [&](size_t key) {
            return native_value_codec_type(input.data[key].GetType());
        });
        auto &hashed = (encode_ || encode_keys) ? state.Cast<ShuffleRouteState>().encoder.encode(input) : input;
        auto &stored = encode_ ? hashed : input;
        d::Vector hashes(d::LogicalType::HASH);
        d::VectorOperations::Hash(hashed.data[keys_.front()], hashes, input.size());
        for (size_t i = 1; i < keys_.size(); ++i)
            d::VectorOperations::CombineHash(hashes, hashed.data[keys_[i]], input.size());
        hashes.Flatten(stored.size());
        const auto values=d::FlatVector::GetData<d::hash_t>(hashes);
        for (size_t i=0;i<stored.ColumnCount();++i) output.data[i].Reference(stored.data[i]);
        d::Vector route(d::LogicalType::BIGINT,stored.size());
        d::FlatVector::SetSize(route,stored.size());
        auto bucket=d::FlatVector::GetDataMutable<int64_t>(route);
        for (d::idx_t i=0;i<stored.size();++i) bucket[i]=values[i]%buckets_;
        output.data.back().Reference(route);
        output.SetCardinalityUnsafe(stored.size());
        return d::OperatorResultType::NEED_MORE_INPUT;
    }
private:
    std::vector<size_t> keys_;
    uint32_t buckets_;
    bool encode_;
};

class LogicalShuffleRoute final : public d::LogicalExtensionOperator {
public:
    LogicalShuffleRoute(d::TableIndex index, d::unique_ptr<d::LogicalOperator> child,
                        std::vector<size_t> keys, uint32_t buckets, bool encode = true)
        : index_(index), keys_(std::move(keys)), buckets_(buckets), encode_(encode) {
        const auto bindings=child->GetColumnBindings();
        for (size_t i=0;i<bindings.size();++i) {
            expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(child->types[i],bindings[i]));
            types_.push_back(encode_ ? native_boundary_vector_type(child->types[i]) : child->types[i]);
        }
        types_.push_back(d::LogicalType::BIGINT);
        children.push_back(std::move(child));
        ResolveOperatorTypes();
    }
    d::string GetExtensionName() const override { return "lemo_shuffle_route"; }
    bool SupportSerialization() const override { return false; }
    d::vector<d::ColumnBinding> GetColumnBindings() override { return GenerateColumnBindings(index_,types_.size()); }
    d::vector<d::TableIndex> GetTableIndex() const override { return {index_}; }
    d::PhysicalOperator &CreatePlan(d::ClientContext &,d::PhysicalPlanGenerator &planner) override {
        auto &route=planner.Make<PhysicalShuffleRoute>(types_,keys_,buckets_,encode_);
        route.children.push_back(planner.CreatePlan(*children.front()));
        return route;
    }
protected:
    void ResolveTypes() override { types=types_; }
private:
    d::TableIndex index_;
    std::vector<size_t> keys_;
    uint32_t buckets_;
    bool encode_;
    d::vector<d::LogicalType> types_;
};

d::idx_t highest_table_index(d::LogicalOperator &op) {
    d::idx_t highest=0;
    for (const auto index : op.GetTableIndex()) if (index.IsValid()) highest=std::max(highest,index.index);
    for (auto &child : op.children) highest=std::max(highest,highest_table_index(*child));
    return highest;
}

bool native_storage_enabled() {
    const auto *value = lemo::get_environment("LEMO_WORKER_SHUFFLE_NATIVE_STORAGE_ENABLED");
    return value && std::string_view(value) == "1";
}

class ShuffleDatabase {
public:
    ShuffleDatabase(DuckDBExecutor &executor, const fs::path &path, std::string alias, bool read_only = false)
        : executor_(executor), alias_(std::move(alias)) {
        executor_.query("ATTACH " + sql_string(path.string()) + " AS " + alias_ + (read_only ? " (READ_ONLY)" : ""));
    }
    ~ShuffleDatabase() {
        if (!attached_) return;
        try { executor_.detach_task_database(alias_); } catch (...) {}
    }
    void seal() {
        executor_.query("CHECKPOINT " + alias_);
        executor_.query("DETACH " + alias_);
        attached_ = false;
    }
private:
    DuckDBExecutor &executor_;
    std::string alias_;
    bool attached_ = true;
};

std::vector<OutputFile> finish_native_storage(DuckDBExecutor &executor, const TaskOutputPort &port,
    const fs::path &temporary, const fs::path &committed, const std::string &staging,
    const fs::path &staging_path, ShuffleDatabase &database, const StorageSchema &schema,
    std::vector<std::string> *hashes, std::vector<MaterializedShuffleBlock> *blocks) {
    std::vector<uint64_t> counts(port.buckets);
    executor.query("SELECT __lemo_bucket, count(*) FROM " + staging + ".payload GROUP BY 1",
        [&](duckdb_data_chunk raw) {
            auto &chunk = *reinterpret_cast<d::DataChunk *>(raw);
            for (d::idx_t row = 0; row < chunk.size(); ++row)
                counts.at(chunk.GetValue(0, row).GetValue<uint64_t>()) = chunk.GetValue(1, row).GetValue<uint64_t>();
            return true;
        });
    std::string columns;
    for (const auto &field : schema) {
        if (!columns.empty()) columns += ", ";
        columns += sql_identifier(field.name);
    }
    std::vector<OutputFile> result;
    for (uint32_t bucket = 0; bucket < port.buckets; ++bucket) {
        executor.check_stopped();
        const auto name = output_suffix(port.port, bucket).substr(1) + ".duckdb";
        OutputFile output{bucket, committed / name, counts[bucket], 0, port.port};
        std::string digest;
        if (output.rows) {
            const auto local = temporary / name;
            ShuffleDatabase file(executor, local, staging + "_out");
            executor.query("CREATE TABLE " + staging + "_out.payload AS SELECT " + columns +
                " FROM " + staging + ".payload WHERE __lemo_bucket = " + std::to_string(bucket));
            file.seal();
            if (fs::exists(local.string() + ".wal")) throw std::runtime_error("native Shuffle output has an open WAL");
            auto receipt = fingerprint_local_file(local, [&] { executor.check_stopped(); });
            output.bytes = receipt.bytes;
            output.format = ShuffleFormat::DuckDB;
            digest = std::move(receipt.sha256);
        } else digest = empty_sha256();
        if (hashes) hashes->push_back(digest);
        if (blocks) blocks->push_back({output.bytes ? output.path : fs::path{}, 0, output.bytes, false, digest});
        result.push_back(std::move(output));
    }
    database.seal();
    fs::remove(staging_path);
    return result;
}

d::unique_ptr<d::LogicalOperator> native_shuffle_copy(d::Connection &connection,
    d::unique_ptr<d::LogicalOperator> root, const StorageSchema &schema,
    const TaskOutputPort &port, const fs::path &directory) {
    std::vector<size_t> keys;
    for (const auto id : port.hash_fields()) {
        const auto key=std::find_if(schema.begin(),schema.end(),[&](const auto &field) { return field.id==id; });
        if (key==schema.end()) throw std::invalid_argument("unknown native COPY hash key");
        keys.push_back(static_cast<size_t>(key-schema.begin()));
    }
    if (keys.empty() || root->types.size()!=schema.size()) throw std::invalid_argument("invalid native COPY output schema");
    const auto last=highest_table_index(*root);
    if (last>UINT64_MAX-2) throw std::invalid_argument("native COPY table index exhausted");
    const auto native_types=root->types;
    auto route=d::make_uniq<LogicalShuffleRoute>(d::TableIndex(last+1),std::move(root),std::move(keys),port.buckets);
    auto info=d::make_uniq<d::CopyInfo>();
    info->is_from=false;
    info->format="parquet";
    info->file_path=directory.string();
    if (std::any_of(native_types.begin(),native_types.end(),native_value_codec_type)) {
        d::child_list_t<d::Value> values;
        values.emplace_back(native_boundary_metadata_key,d::Value::BLOB_RAW(native_boundary_metadata(
            std::vector<d::LogicalType>(native_types.begin(),native_types.end()))));
        info->options["kv_metadata"]={d::Value::STRUCT(std::move(values))};
    }
    d::vector<d::Identifier> names;
    for (const auto &field : schema) names.emplace_back(field.name);
    auto file_types=route->types;
    file_types.pop_back();
    auto &entry=d::Catalog::GetEntry<d::CopyFunctionCatalogEntry>(*connection.context,"system","main","parquet");
    d::CopyFunctionBindInput bind_input(*info);
    bind_input.file_extension=entry.function.extension;
    auto bind=entry.function.copy_to_bind(*connection.context,bind_input,names,file_types);
    auto copy=d::make_uniq<d::LogicalCopyToFile>(entry.function,std::move(bind),std::move(info),d::TableIndex(last+2));
    copy->file_path=directory.string();
    copy->file_extension=bind_input.file_extension;
    copy->use_tmp_file=false;
    copy->overwrite_mode=d::CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
    copy->per_thread_output=false;
    copy->rotate=false;
    copy->partition_output=true;
    copy->write_partition_columns=false;
    copy->partition_columns={schema.size()};
    copy->write_empty_file=true;
    copy->return_type=d::CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
    names.emplace_back("__lemo_shuffle_bucket");
    copy->names=std::move(names);
    copy->expected_types=route->types;
    copy->AddChild(std::move(route));
    copy->ResolveOperatorTypes();
    return copy;
}
} // namespace

std::vector<OutputFile> finish_native_shuffle_copy(DuckDBExecutor &executor, const TaskOutputPort &port,
    const fs::path &directory, const fs::path &temporary, const fs::path &committed,
    const std::map<fs::path,std::pair<uint64_t,uint64_t>> &receipts,
    std::vector<std::string> *hashes, std::vector<MaterializedShuffleBlock> *blocks) {
    std::vector<std::vector<fs::path>> by_bucket(port.buckets);
    constexpr std::string_view prefix="__lemo_shuffle_bucket=";
    if (fs::exists(directory)) for (const auto &entry : fs::directory_iterator(directory)) {
        if (!fs::is_directory(entry.symlink_status())) throw std::runtime_error("invalid native COPY bucket directory");
        const auto name=entry.path().filename().string();
        if (name.compare(0,prefix.size(),prefix)!=0) throw std::runtime_error("invalid native COPY bucket name");
        const auto id=name.substr(prefix.size());
        if (id.empty() || id.size()>5 || id.find_first_not_of("0123456789")!=std::string::npos)
            throw std::runtime_error("invalid native COPY bucket index");
        const auto bucket=std::stoul(id);
        if (bucket>=port.buckets) throw std::runtime_error("native COPY bucket outside declared layout");
        for (const auto &file : fs::directory_iterator(entry.path())) {
            if (!fs::is_regular_file(file.symlink_status()) || file.path().extension()!=".parquet")
                throw std::runtime_error("invalid native COPY Parquet output");
            by_bucket[bucket].push_back(file.path());
        }
    }
    std::array<char,65536> buffer;
    std::vector<OutputFile> results;
    size_t files_seen=0;
    for (uint32_t bucket=0;bucket<port.buckets;++bucket) {
        executor.check_stopped();
        auto &parts=by_bucket[bucket];
        std::sort(parts.begin(),parts.end());
        const auto name=output_file_name(port.port,bucket);
        const auto local=temporary/name;
        OutputFile output{bucket,committed/name,0,0,port.port};
        for (const auto &part : parts) {
            const auto found=receipts.find(fs::canonical(part));
            if (found==receipts.end()) throw std::runtime_error("native COPY file lacks a matching engine receipt");
            const auto [rows,bytes]=found->second;
            if (!rows || bytes!=fs::file_size(part) || bytes>uint64_t(INT64_MAX)-output.bytes ||
                rows>UINT64_MAX-output.rows)
                throw std::runtime_error("invalid native COPY output accounting");
            ++files_seen;
            output.rows+=rows;
            output.bytes+=bytes;
            if (parts.size()>1) output.parquet_parts.push_back(bytes);
        }
        validate_parquet_parts(output.parquet_parts,output.bytes);
        if (parts.size()==1) fs::rename(parts.front(),local);
        if (parts.size()>1) {
            std::ofstream packed(local,std::ios::binary);
            for (const auto &part : parts) {
                std::ifstream input(part,std::ios::binary);
                if (!input) throw std::runtime_error("cannot open native COPY Parquet part");
                while (input.read(buffer.data(),buffer.size()) || input.gcount()) {
                    executor.check_stopped();
                    if (!packed.write(buffer.data(),input.gcount())) throw std::runtime_error("cannot pack Shuffle part");
                }
                if (!input.eof()) throw std::runtime_error("cannot read native COPY Parquet part");
                fs::remove(part);
            }
            packed.close();
            if (!packed) throw std::runtime_error("cannot close packed Shuffle output");
        }
        std::string digest;
        if (!parts.empty()) {
            auto receipt=fingerprint_local_file(local,[&] { executor.check_stopped(); });
            if (receipt.bytes!=output.bytes) throw std::runtime_error("native COPY file size changed");
            digest = std::move(receipt.sha256);
        } else digest = empty_sha256();
        if (hashes) hashes->push_back(digest);
        if (blocks) blocks->push_back({parts.empty()?fs::path{}:output.path,0,output.bytes,false,digest});
        results.push_back(std::move(output));
    }
    if (files_seen!=receipts.size()) throw std::runtime_error("native COPY receipts do not match output files");
    fs::remove_all(directory);
    return results;
}

std::vector<OutputFile> execute_fragment(const TaskSpec &spec, std::vector<TaskInputBinding> bindings,
    const TaskOutputPort &port, DuckDBExecutor &executor,
    const fs::path &temporary, const fs::path &committed,
    const std::shared_ptr<StorageScanSession> &storage, const std::optional<TableOutput> &table_output,
    PartitionWriteMode mode, std::vector<std::string> *hashes,
    std::shared_ptr<ShuffleTaskInputs> runtime_inputs,bool consolidated,std::vector<MaterializedShuffleBlock> *blocks,std::shared_ptr<BlockSinkFactory> output_store,std::shared_ptr<BlockSinkFactory> result_store) {
    const bool trace = lemo_query_trace_enabled();
    // Process diagnostic. A session with full tracing already records this
    // observer. Neither mode changes the incoming RPC trace context.
    static const bool activity_enabled = [] {
        const auto setting = lemo_environment_lookup("LEMO_WORKER_TASK_ACTIVITY_ENABLED");
        return !setting.error && setting.value && std::string_view(setting.value) == "1";
    }();
    const bool measure_activity = trace || activity_enabled;
    using Clock = std::chrono::steady_clock;
    const auto now = [&] { return measure_activity ? Clock::now() : Clock::time_point{}; };
    const auto ns = [](auto end, auto begin) { return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(end-begin).count()); };
    const auto fragment_begin = now();
    std::atomic<uint64_t> append_ns{0}, append_calls{0}, bind_ns{0};
    executor.check_stopped();
    if (table_output && table_output->preserve_input_file)
        return preserve_table_input(spec,bindings,executor,temporary,committed,hashes,blocks);
    const auto &fragment=*task_native_fragment(spec);
    const auto computation=spec.computation_base?spec.computation_base:
        ((is_native_region(fragment) || is_native_range_sample(fragment) || is_native_range_map(fragment))?make_task_computation_base(fragment):nullptr);
    const auto *range_map=computation && computation->range_map()?&*computation->range_map():nullptr;
    const auto region=computation?computation->region():nullptr;
    const bool single_result = !region || region->outputs.size() == 1;
    std::unique_ptr<PartitionedTableWriter> partition_writer;
    if(table_output && table_output->partition_source())
        partition_writer=std::make_unique<PartitionedTableWriter>(executor,*table_output,temporary,committed);
    const auto native_setting=lemo::get_environment("LEMO_WORKER_SHUFFLE_NATIVE_COPY_ENABLED");
    const bool native_storage = native_storage_enabled() && single_result && spec.output_ports.size() == 1 &&
        !table_output && spec.sparse_shuffle && !consolidated && port.layout == OutputLayout::Hash && port.buckets > 1;
    const auto staging = "lemo_staging_" + fingerprint_bytes(temporary.string()).sha256.substr(0, 24);
    const auto staging_path = temporary / "staging.duckdb";
    std::optional<ShuffleDatabase> database;
    if (native_storage) {
        const auto *disk_setting = lemo::get_environment("LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES");
        if (!disk_setting || std::string_view(disk_setting) != "9223372036854775807")
            throw std::invalid_argument("native Shuffle staging requires the explicitly uncapped disk configuration");
        database.emplace(executor, staging_path, staging);
    }
    const bool native_copy=!native_storage && native_setting && std::string_view(native_setting)=="1" &&
        single_result && spec.output_ports.size()==1 && !table_output && spec.sparse_shuffle &&
        !consolidated && port.layout==OutputLayout::Hash && port.buckets>1;
    const bool round_robin = port.layout == OutputLayout::RoundRobin;
    if (round_robin && (!single_result || spec.output_ports.size() != 1 || table_output || port.buckets < 2))
        throw std::invalid_argument("RoundRobin requires one ordinary Shuffle output");
    if (partition_writer && (!single_result || spec.output_ports.size() != 1))
        throw std::invalid_argument("partition writer requires one terminal output");
    // Ordered output is consumed from the result stream, including across chunks.
    const bool sinks = region && !native_copy && !native_storage && !round_robin && !partition_writer;
    const uint64_t mapper = spec.identity.task_id;
    uint32_t next_bucket = round_robin ? uint32_t(((mapper * 2654435761ULL) ^ (mapper >> 16)) % port.buckets) : 0;
    const auto copy_directory=temporary/"native-copy";
    if (native_copy) {
        const auto disk_setting=lemo::get_environment("LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES");
        if (!disk_setting || std::string_view(disk_setting)!="9223372036854775807")
            throw std::invalid_argument("native Shuffle COPY staging requires the explicitly uncapped disk configuration");
        executor.query("LOAD parquet");
        if (trace) capture_log([&] {
            LogRecord record("worker","task_execution","DEBUG","native_shuffle_copy_started");
            record.context(task_log_context(spec.identity)).field("message","")
                .field("buckets",uint64_t(port.buckets));
            emit_log(std::cout,std::move(record));
        });
    }
    const auto table_storage = table_output && !table_output->destination.empty()
        ? (table_output->storage_schema.empty()?managed_storage_schema(table_output->schema):table_output->storage_schema) : (table_output ? scalar_storage_schema(table_output->schema) : StorageSchema{});
    const bool adapt_storage = table_output && table_storage != scalar_storage_schema(table_output->schema);
    duckdb::vector<duckdb::LogicalType> logical_types, storage_types;
    if (adapt_storage) {
        for (const auto &field : table_output->schema) logical_types.push_back(decode_duckdb_type(field.type));
        for (const auto &field : table_storage) storage_types.push_back(decode_duckdb_type(field.type));
        if (logical_types.size() != storage_types.size()) throw std::invalid_argument("managed storage width mismatch");
    }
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
        if (!partition_writer && !native_copy && !native_storage) writers.emplace(output.port,std::make_shared<DuckDBShuffleWriter>(executor,
            table_output?table_storage:leaf.output_schema,output,temporary,committed,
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
            if (types.size() != width+(is_native_range_map(leaf)?1:2)) throw std::invalid_argument("Range writer native metadata width differs");
            stored_types.resize(width);
            if(!is_native_range_map(leaf))stored_types.push_back(duckdb::LogicalType::BIGINT);
        }
        if (table_output && table_output->count_matched_rows) stored_types.pop_back();
        if (std::any_of(stored_types.begin(),stored_types.end(),native_value_codec_type)) {
            std::map<std::string,std::string> metadata{{native_boundary_metadata_key,native_boundary_metadata(
                std::vector<duckdb::LogicalType>(stored_types.begin(),stored_types.end()))}};
            if(partition_writer)partition_writer->set_metadata(std::move(metadata));
            else writers.at(output)->set_file_metadata(metadata);
        }
    };
    std::atomic<uint64_t> matched_rows{0};
    const auto append_impl = [&](uint32_t output, duckdb::DataChunk &input) {
        executor.check_stopped();
        duckdb::DataChunk projected;
        if (table_output && table_output->count_matched_rows) {
            if (input.ColumnCount() != table_output->schema.size()+1 ||
                input.data.back().GetType() != duckdb::LogicalType::BOOLEAN)
                throw std::invalid_argument("invalid UPDATE output batch");
            auto &marker = input.data.back();
            duckdb::UnifiedVectorFormat values;
            marker.ToUnifiedFormat(input.size(), values);
            const auto matches = duckdb::UnifiedVectorFormat::GetData<bool>(values);
            uint64_t count = 0;
            for (duckdb::idx_t i = 0; i < input.size(); ++i) {
                const auto index = values.sel->get_index(i);
                count += values.validity.RowIsValid(index) && matches[index];
            }
            matched_rows.fetch_add(count,std::memory_order_relaxed);
            auto types = input.GetTypes();
            types.pop_back();
            projected.InitializeEmpty(types);
            for (size_t i = 0; i < table_output->schema.size(); ++i)
                projected.data[i].Reference(input.data[i]);
            projected.SetCardinalityUnsafe(input.size());
        }
        auto &logical = table_output && table_output->count_matched_rows ? projected : input;
        duckdb::DataChunk physical;
        auto *selected = &logical;
        if (adapt_storage) {
            const auto &types = storage_types;
            physical.Initialize(duckdb::Allocator::DefaultAllocator(), types);
            if (logical.ColumnCount() != types.size()) throw std::invalid_argument("managed output width mismatch");
            for (size_t i = 0; i < types.size(); ++i) {
                if (!logical.data[i].GetType().EqualsIncludingCollation(logical_types[i]))
                    throw std::invalid_argument("managed output logical type mismatch");
                if (logical.data[i].GetType() == types[i]) physical.data[i].Reference(logical.data[i]);
                else if (logical.data[i].GetType().id() == duckdb::LogicalTypeId::TIME &&
                         types[i].id() == duckdb::LogicalTypeId::BIGINT)
                    physical.data[i].Reinterpret(logical.data[i]);
                else duckdb::VectorOperations::DefaultCast(logical.data[i], physical.data[i], logical.size());
            }
            physical.SetCardinalityUnsafe(logical.size());
            selected = &physical;
        }
        auto &native = *selected;
        if(partition_writer) {
            if(std::any_of(native.data.begin(),native.data.end(),[](const auto &value) {return native_value_codec_type(value.GetType());}))
                partition_writer->append(encoders.at(output).encode(native));
            else partition_writer->append(native);
            return;
        }
        const auto &leaf=leaves.at(output); auto &writer=*writers.at(output);
        const auto chunk=reinterpret_cast<duckdb_data_chunk>(&native);
        if (round_robin) { writer.append_round_robin(chunk, next_bucket); return; }
        if(is_native_range_map(leaf)) {writer.append_range_map(chunk,*range_map);return;}
        if(leaf.range && leaf.range->role==NativeRangeRole::Route) { writer.append_range(chunk,*leaf.range); return; }
        if(std::none_of(native.data.begin(),native.data.end(),[](const auto &v){return native_value_codec_type(v.GetType());}))
            writer.append(chunk);
        else {
            auto &wire=encoders.at(output).encode(native);
            writer.append(reinterpret_cast<duckdb_data_chunk>(&wire));
        }
    };
    std::optional<ActivityRegistration> activity;
    const auto append = [&](uint32_t output, duckdb::DataChunk &native) {
        const auto begin = now();
        if (activity) activity->observer->observe(TaskActivity::Event::EnterWriter);
        append_impl(output, native);
        if (activity) activity->observer->observe(TaskActivity::Event::LeaveWriter);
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
    std::vector<std::unique_ptr<ShuffleDatabase>> read_databases;
    const auto preparation=std::make_shared<NativeFilePreparation>();
    for (auto &binding : bindings) {
        NativeFileInput input{binding.port,std::move(binding.locations),binding.empty,std::move(binding.ranges)};
        input.preparation=preparation;input.parquet_read_schema=std::move(binding.parquet_read_schema);
        for (const auto &path : binding.native_files)
            input.native_catalogs.emplace(path, "lemo_read_" + fingerprint_bytes(path).sha256.substr(0, 24));
        if(runtime_inputs)for(const auto &domain:runtime_inputs->scan_keys)if(domain.target_port==binding.port)
            input.key_domains.push_back({domain.target_column,domain.key_column,domain.schema,domain.locations,domain.empty});
        for(const auto &path:input.locations) {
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
    if (runtime_inputs && std::any_of(inputs.begin(), inputs.end(), [](const auto &input) { return !input.native_catalogs.empty(); })) {
        executor.query(DuckDBPlan{[&](d::Connection &connection) {
            executor.initialize_shared("shuffle-input-files-v1", [&] {
                d::FileSystem::GetFileSystem(*connection.context).RegisterSubSystem(shuffle_input_file_system(runtime_inputs->store));
            });
            return connection.ExtractPlan("SELECT 1");
        }});
        std::set<std::string> attached;
        for (const auto &input : inputs) for (const auto &[path, alias] : input.native_catalogs)
            if (attached.insert(alias).second)
                read_databases.push_back(std::make_unique<ShuffleDatabase>(executor, path, alias, true));
    }
    std::optional<NativeRangeSampleSpec> sample_spec;
    if(is_native_range_sample(*task_native_fragment(spec)))sample_spec=computation && computation->range_sample() ?
        *computation->range_sample():decode_native_range_sample(*task_native_fragment(spec)).sample;
    std::unique_ptr<NativeRangeSampleState> range_sample;
    DuckDBPlan plan{[fallback_fragment = computation ? std::optional<NativeTaskFragment>{} : std::optional<NativeTaskFragment>{fragment}, inputs = std::move(inputs),writers,runtime_inputs,&executor,&append,&set_native_metadata,&spec,sinks,computation,&now,&ns,&bind_ns,&activity,measure_activity,trace,&storage,native_copy,native_storage,&copy_directory,&port,&leaves,&range_sample,&sample_spec,round_robin,&partition_writer](duckdb::Connection &connection) {
        const auto bind_begin = now();
        const auto &fragment = computation ? computation->fragment() : *fallback_fragment;
        if(runtime_inputs)executor.initialize_shared("shuffle-input-files-v1",[&] {
            auto &fs=duckdb::FileSystem::GetFileSystem(*connection.context);
            const auto systems=fs.ListSubSystems();
            if(std::find(systems.begin(),systems.end(),"lemo_shuffle_inputs")==systems.end())
                fs.RegisterSubSystem(shuffle_input_file_system(runtime_inputs->store));
        });
        NativeTaskOutputFactory outputs;
        if(sinks) outputs=[&](uint32_t output,const auto &types) {
            set_native_metadata(output,types);
            return NativeTaskOutputSink{[&,output](duckdb::DataChunk &batch){append(output,batch);}};
        };
        auto root = restore_native_task(connection,fragment,inputs,outputs,computation,spec.collection_partition,spec.range_partition,spec.input_partition);
        if (computation) install_native_metrics(connection, root, computation->metrics());
        else install_native_metrics(connection, root, task_metrics_bindings(fragment));
        if(sample_spec)range_sample=std::make_unique<NativeRangeSampleState>(*connection.context,*sample_spec,*spec.input_partition);
        if(fragment.offset || fragment.rank)bind_native_task_partition(*root,spec.identity.task_id);
        root->ResolveOperatorTypes();
        if (partition_writer) partition_writer->order_input(connection, root);
        if (round_robin) {
            const auto &schema = leaves.at(port.port).output_schema;
            const auto columns = root->GetColumnBindings();
            if (schema.empty() || columns.size() != schema.size() || root->types.size() != schema.size())
                throw std::invalid_argument("RoundRobin output width mismatch");
            d::vector<d::BoundOrderByNode> orders;
            for (size_t i = 0; i < columns.size(); ++i) {
                const auto &type = root->types[i];
                if (!round_robin_field(schema[i]) ||
                    (type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty()))
                    throw std::invalid_argument("RoundRobin output has no deterministic scalar ordering");
                orders.emplace_back(d::OrderType::ASCENDING, d::OrderByNullType::NULLS_FIRST,
                    d::make_uniq<d::BoundColumnRefExpression>(type, columns[i]));
            }
            auto sorted = d::make_uniq<d::LogicalOrder>(std::move(orders));
            sorted->children.push_back(std::move(root));
            sorted->ResolveOperatorTypes();
            root = std::move(sorted);
        }
        if (native_copy) {
            connection.context->RunFunctionInTransaction([&] {
                root=native_shuffle_copy(connection,std::move(root),leaves.at(port.port).output_schema,port,copy_directory);
            });
        } else if (!sinks && !native_storage && !sample_spec) set_native_metadata(spec.output_ports.front().port,root->types);
        if (measure_activity) {
            bind_ns.fetch_add(ns(now(), bind_begin), std::memory_order_relaxed);
            capture_log([&] { activity.emplace().attach(connection); });
            if (activity && !activity->observer) activity.reset();
            if (trace && activity && storage) capture_log([&] { activity->observer->watch(storage); });
        }
        return root;

    }};
    plan.preserve_input_order = bool(partition_writer) || round_robin ||
        (computation ? native_fragment_requires_input_order(*computation) : native_fragment_requires_input_order(fragment));
    if (native_storage) plan.statement = [&](d::Connection &connection, d::unique_ptr<d::LogicalOperator> root) {
        const auto &schema = leaves.at(port.port).output_schema;
        const auto expected = decode_duckdb_schema(schema);
        if (root->types.size() != expected.size()) throw std::invalid_argument("native Shuffle output width mismatch");
        d::vector<d::Identifier> names;
        for (size_t i = 0; i < expected.size(); ++i) {
            if (!native_boundary_vector_type(root->types[i]).EqualsIncludingCollation(expected[i].type))
                throw std::invalid_argument("native Shuffle storage schema mismatch");
            names.emplace_back(schema[i].name);
        }
        std::vector<size_t> keys;
        for (const auto field : port.hash_fields()) {
            const auto key = std::find_if(schema.begin(), schema.end(), [&](const auto &column) { return column.id == field; });
            if (key == schema.end()) throw std::invalid_argument("unknown native Shuffle key");
            keys.push_back(static_cast<size_t>(key - schema.begin()));
        }
        if (keys.empty()) throw std::invalid_argument("missing native Shuffle keys");
        const auto index = d::TableIndex(highest_table_index(*root) + 1);
        auto route = d::make_uniq<LogicalShuffleRoute>(index, std::move(root), std::move(keys), port.buckets, false);
        names.emplace_back("__lemo_bucket");
        return native_create_table_statement(connection,
            "CREATE TABLE " + staging + ".payload AS SELECT * FROM lemo_native_write_source() ORDER BY __lemo_bucket",
            std::move(route), std::move(names));
    };
    std::map<fs::path,std::pair<uint64_t,uint64_t>> copy_receipts;
    const auto query_begin = now();
    try {executor.query(plan, [&](duckdb_data_chunk chunk) {
        executor.check_stopped();
        if(sample_spec) {
            auto &keys=*reinterpret_cast<duckdb::DataChunk *>(chunk);
            if(sample_spec->resample) {auto metadata=range_sample->decorate(keys);append(port.port,*metadata);}
            else range_sample->append(keys);
            return true;
        }
        if (native_copy) {
            auto &batch=*reinterpret_cast<duckdb::DataChunk *>(chunk);
            for (duckdb::idx_t i=0;i<batch.size();++i) {
                const auto path=fs::canonical(batch.GetValue(0,i).GetValue<std::string>());
                const auto rows=batch.GetValue(1,i).GetValue<uint64_t>();
                const auto bytes=batch.GetValue(2,i).GetValue<uint64_t>();
                if (!copy_receipts.emplace(path,std::make_pair(rows,bytes)).second)
                    throw std::runtime_error("duplicate native COPY file receipt");
            }
        } else if (!sinks && !native_storage) append(port.port,*reinterpret_cast<duckdb::DataChunk *>(chunk));
        return true;
    });} catch(...) {
        executor.check_stopped();
        if(runtime_inputs) {
            const auto failure=runtime_inputs->failure();
            if(failure)throw ShuffleFetchFailure(failure->first,failure->second);
        }
        throw;
    }
    if(sample_spec && !sample_spec->resample)while(auto metadata=range_sample->next()) {
        executor.check_stopped();append(port.port,*metadata);
    }
    const auto query_end = now();
    std::optional<ActivityObserver::Observation> measured;
    if (activity) {
        capture_log([&] { measured = activity->observer->summary(); });
        activity.reset();
    }
    executor.check_stopped();
    std::vector<OutputFile> result;
    if(partition_writer)result=partition_writer->finish(hashes, blocks);
    else if (native_storage) result = finish_native_storage(executor, port, temporary, committed, staging, staging_path,
        *database, leaves.at(port.port).output_schema, hashes, blocks);
    else if (native_copy) result=finish_native_shuffle_copy(executor,port,copy_directory,temporary,committed,copy_receipts,hashes,blocks);
    else for(const auto &output : spec.output_ports) {
        executor.check_stopped();
        auto files=writers.at(output.port)->finish(hashes,blocks);
        result.insert(result.end(),std::make_move_iterator(files.begin()),std::make_move_iterator(files.end()));
    }
    if (table_output && table_output->count_matched_rows) {
        if (result.size() != 1 || matched_rows.load() > result.front().rows)
            throw std::invalid_argument("invalid UPDATE output count");
        result.front().matched_rows = matched_rows.load();
    }
    const auto finish_end = now();
    if (measure_activity) capture_log([&] {
        LogRecord record("worker", "task_execution", "DEBUG", trace ? "fragment_execution_timing" : "worker_task_activity");
        if (measured) {
            const auto &tasks = measured->tasks;
            record.field("duckdb_task_first_ns", tasks.first_ns).field("duckdb_task_last_ns", tasks.last_ns)
                .field("duckdb_task_active_ns", tasks.active_ns).field("duckdb_task_starts", tasks.starts);
            if (trace) {
                record.field("duckdb_between_tasks_ns", tasks.between_tasks_ns)
                    .field("duckdb_longest_gap_begin_ns", tasks.longest_gap_begin_ns)
                    .field("duckdb_longest_gap_ns", tasks.longest_gap_ns);
                if (measured->before && measured->after) {
                    const auto &a = *measured->before, &b = *measured->after;
                    record.field("gap_range_requests", b.range_requests - a.range_requests)
                        .field("gap_range_bytes", b.range_bytes - a.range_bytes)
                        .field("gap_range_read_counter_ns", b.range_read_ns - a.range_read_ns)
                        .field("gap_status_requests", b.status_requests - a.status_requests);
                }
            }
        }
        record.context(task_log_context(spec.identity)).field("message", "")
            .field("query_begin_steady_ns", ns(query_begin, Clock::time_point{}))
            .field("query_end_steady_ns", ns(query_end, Clock::time_point{}))
            .field("query_ns", ns(query_end, query_begin));
        if (!trace) {
            emit_log(std::cout, std::move(record));
            return;
        }
        uint64_t rows=0, bytes=0, parts=0;
        for(const auto &file:result) {
            rows+=file.rows;bytes+=file.bytes;
            if (file.bytes) parts+=std::max<size_t>(1,file.parquet_parts.size());
        }
        record.field("trace_parent", current_rpc_trace_parent())
            .field("setup_ns", ns(query_begin, fragment_begin))
            .field("bind_ns", bind_ns.load())
            .field("append_ns", append_ns.load()).field("append_calls", append_calls.load())
            .field("finish_ns", ns(finish_end, query_end)).field("fragment_ns", ns(finish_end, fragment_begin))
            .field("native_sinks", uint64_t(sinks)).field("native_shuffle_copy",uint64_t(native_copy))
            .field("output_parquet_parts",parts).field("output_rows", rows).field("output_bytes", bytes);
        emit_log(std::cout, std::move(record));
    });
    return result;
}
} // namespace lemo::worker_detail
