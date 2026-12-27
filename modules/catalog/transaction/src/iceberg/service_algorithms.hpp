#pragma once
#include "lemo/catalog/managed_types.hpp"
#include "lemo/common/iceberg_day.hpp"
#include "lemo/common/statistics.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/floating_point.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/transport/grpc.hpp"
#include "../../../metastore/src/metadata_wire.hpp"
#include <transport.grpc.pb.h>
#include "service.hpp"
#include "warehouse.hpp"
#include "view_publication.hpp"
#include <iceberg/util/uuid.h>
#include <iceberg/json_serde_internal.h>
#include "validated_files.hpp"
#include "lemo/common/log_record.hpp"
#include "../../../metastore/src/iceberg/sqlite_store.hpp"
#include "../../../metastore/src/catalog_manager.hpp"
#include "../../../metastore/src/iceberg/provider.hpp"
#include "../../../metastore/src/external_catalog.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/storage/immutable_file.hpp"
#include <iceberg/arrow/arrow_io_internal.h>
#include <iceberg/avro/avro_register.h>
#include <iceberg/catalog/sql/sql_catalog.h>
#include <iceberg/data_table_scan.h>
#include <iceberg/expression/expressions.h>
#include <iceberg/manifest/manifest_entry.h>
#include <iceberg/partition_spec.h>
#include <iceberg/partition_field.h>
#include <iceberg/schema.h>
#include <iceberg/sort_order.h>
#include <iceberg/table.h>
#include <iceberg/table_identifier.h>
#include <iceberg/table_metadata.h>
#include <iceberg/transaction.h>
#include <iceberg/transform.h>
#include <iceberg/type.h>
#include <iceberg/update/expire_snapshots.h>
#include <iceberg/update/rewrite_files.h>
#include <iceberg/update/row_delta.h>
#include <iceberg/update/update_properties.h>
#include <iceberg/update/update_schema.h>
#include <iceberg/snapshot.h>
#include <iceberg/statistics_file.h>
#include <iceberg/manifest/manifest_reader.h>
#include <iceberg/manifest/rolling_manifest_writer.h>
#include <iceberg/update/snapshot_update.h>
#include <iceberg/table_properties.h>
#include <iceberg/update/fast_append.h>
#include <iceberg/update/merge_append.h>
#include <iceberg/update/overwrite_files.h>
#include <iceberg/util/macros.h>
#include <iceberg/util/partition_value_util.h>
#include <iceberg/util/task_group.h>
#include <arrow/util/key_value_metadata.h>
#include <arrow/util/thread_pool.h>
#include <map>
#include <parquet/column_reader.h>
#include <parquet/file_reader.h>
#include <parquet/arrow/reader.h>
#include <parquet/statistics.h>
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#include <iomanip>
#include <sstream>
#include <mutex>
#include <shared_mutex>
#include <tuple>
#include <set>
#include <fstream>
#include <condition_variable>
#include <thread>
#include <atomic>
#include <array>
#include <charconv>
#include <limits>

namespace lemo::metadata::service_algorithms {
// Only a missing, writable key on an active pin can warrant another scan.
template <class Probe>
NdvDecision choose_ndv(const MetadataRead &read, const NdvPolicy &policy,
                       const std::function<bool()> &cancelled, Probe probe) {
    if (!policy.enabled) return {NdvReason::Disabled};
    if (cancelled && cancelled()) return {NdvReason::Cancelled};
    if (!read.selected_file_rows) return {NdvReason::InvalidInput};
    if (!*read.selected_file_rows) return {NdvReason::Empty};
    if (*read.selected_file_rows > policy.max_rows) return {NdvReason::RowBudget};
    if (read.files.size() > policy.max_files) return {NdvReason::FileBudget};
    std::set<uint32_t> eligible;
    for (const auto &field : read.schema) {
        if (field.id && field.id <= INT32_MAX && field.type == LogicalType{LogicalTypeId::BigInt})
            eligible.insert(field.id);
    }
    auto reason = NdvReason::NoEligibleField;
    for (const auto *group : {&policy.key_fields, &policy.other_fields}) {
        for (auto id : *group) {
            if (!eligible.erase(id)) continue;
            if (cancelled && cancelled()) return {NdvReason::Cancelled};
            const auto state = probe(id);
            if (cancelled && cancelled()) return {NdvReason::Cancelled};
            if (!state.current) return {NdvReason::InvalidInput};
            if (!state.occupied) return {NdvReason::Collect, id};
            if (!state.counts) reason = NdvReason::UnusableCache;
            else if (reason == NdvReason::NoEligibleField) reason = NdvReason::Cached;
        }
    }
    return {reason};
}

inline void add_file_rows(std::optional<uint64_t> &total, int64_t rows) {
    if (!total) return;
    if (rows < 0 || uint64_t(rows) > UINT64_MAX - *total)
        total.reset();
    else
        *total += uint64_t(rows);
}

namespace fs = std::filesystem;
namespace ice = iceberg;
inline void require(bool ok, const std::string &message) {
    if (!ok)
        throw std::runtime_error(message);
}
inline MetadataError convert(const ice::Error &e) {
    MetadataErrorCode code = MetadataErrorCode::Validation;
    switch (e.kind) {
    case ice::ErrorKind::kCommitStateUnknown:
        code = MetadataErrorCode::Unknown;
        break;
    case ice::ErrorKind::kCommitFailed:
    case ice::ErrorKind::kAlreadyExists:
        code = MetadataErrorCode::Conflict;
        break;
    case ice::ErrorKind::kIOError:
        code = MetadataErrorCode::IO;
        break;
    case ice::ErrorKind::kNotFound:
    case ice::ErrorKind::kNoSuchNamespace:
    case ice::ErrorKind::kNoSuchTable:
        code = MetadataErrorCode::NotFound;
        break;
    default:
        break;
    }
    return {code, e.message};
}
template <class T> inline T take(ice::Result<T> r) {
    if (!r)
        throw convert(r.error());
    return std::move(*r);
}
inline void take(ice::Status r) {
    if (!r)
        throw convert(r.error());
}
inline void end(std::istream &in) {
    in >> std::ws;
    require(in.eof(), "trailing protocol data");
}
inline void identifier(const std::string &s) {
    require(!s.empty() && s.size() <= 128 &&
                s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") ==
                    s.npos,
            "invalid identifier");
}
inline bool valid_pg_receipt_operation(const std::string &operation) {
    return operation.size() == 75 && operation.rfind("pg-receipt-", 0) == 0 &&
        operation.find_first_not_of("0123456789abcdef", 11) == std::string::npos;
}
inline void sync_file(const fs::path &path) {
    int fd = open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    require(fd >= 0, "open for durability failed");
    int result = fsync(fd);
    close(fd);
    require(result == 0, "file durability failed");
}
inline void sync_dir(const fs::path &path) {
    int fd = open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    require(fd >= 0, "open directory for durability failed");
    int result = fsync(fd);
    close(fd);
    require(result == 0, "directory durability failed");
}
inline void durable_directories(const fs::path &directory, const fs::path &root) {
    const auto relative = directory.lexically_relative(root);
    require(!relative.empty() && *relative.begin() != "..", "directory outside durability root");
    fs::create_directories(directory);
    for (auto path = directory; !path.empty(); path = path.parent_path()) {
        sync_dir(path);
        if (path == root)
            break;
    }
    sync_dir(root.parent_path());
}
struct SealSummary {
    std::string digest;
    uint64_t rows = 0;
    bool has_log = false;

    std::string encode() const {
        return std::string(has_log ? "seal_log_v1 " : "seal_summary_v1 ") + digest + ' ' + std::to_string(rows);
    }
};
inline std::optional<SealSummary> seal_summary(std::string_view record) {
    const bool has_log = record.starts_with("seal_log_v1 ");
    if (!has_log && !record.starts_with("seal_summary_v1 ")) return std::nullopt;
    std::istringstream in{std::string(record)};
    std::string tag;
    SealSummary summary;
    summary.has_log = has_log;
    require(bool(in >> tag >> summary.digest >> summary.rows) && summary.digest.size() == 64 &&
            summary.digest.find_first_not_of("0123456789abcdef") == std::string::npos,
            "invalid durable seal summary");
    end(in);
    return summary;
}
inline std::vector<MetadataFile> decode_seal(std::string_view selected) {
    std::istringstream in{std::string(selected)};
    auto files = metadata_files(in);
    end(in);
    return files;
}
inline uint64_t selected_row_count(const std::vector<MetadataFile> &files) {
    uint64_t rows = 0;
    for (const auto &file : files) {
        require(file.rows <= UINT64_MAX - rows, "write receipt row count overflow");
        rows += file.rows;
    }
    return rows;
}
inline fs::path seal_log_path(const fs::path &root, std::string_view payload) {
    return root / "sealed-writes" / (fingerprint_bytes(payload).sha256 + ".txt");
}
inline std::string read_seal_log(const fs::path &path, const std::optional<SealSummary> &summary) {
    std::string selected;
    try {
        selected = durable_metadata::read(path);
    } catch (const std::exception &error) {
        throw MetadataError(MetadataErrorCode::IO, std::string("cannot read durable seal log: ") + error.what());
    }
    if (selected.size() > metadata_seal_selection_limit ||
        (summary && summary->digest != fingerprint_bytes(selected).sha256))
        throw MetadataError(MetadataErrorCode::IO, "durable seal log does not match the operation");
    return selected;
}
inline ice::TableIdentifier table_identifier(const MetadataTable &t) {
    identifier(t.catalog);
    identifier(t.ns);
    identifier(t.name);
    return {{{t.ns}}, t.name};
}
inline std::shared_ptr<ice::PrimitiveType> ice_storage_type(StorageType t) {
    switch (t.kind) {
    case StorageTypeId::BigInt:
        return ice::int64();
    case StorageTypeId::Integer:
        return ice::int32();
    case StorageTypeId::Boolean:
        return ice::boolean();
    case StorageTypeId::Varchar:
        return ice::string();
    case StorageTypeId::Date:
        return ice::date();
    case StorageTypeId::Float:
        return ice::float32();
    case StorageTypeId::Double:
        return ice::float64();
    case StorageTypeId::Blob:
        return ice::binary();
    case StorageTypeId::Timestamp:
        return ice::timestamp();
    case StorageTypeId::TimestampTz:
        return ice::timestamp_tz();
    case StorageTypeId::Time:
        return ice::time();
    case StorageTypeId::Uuid:
        return ice::uuid();
    case StorageTypeId::Decimal:
        return ice::decimal(t.precision, t.scale);
    default:
        throw MetadataError(MetadataErrorCode::Unsupported, "type not supported by the Iceberg SQL bridge");
    }
}
inline std::shared_ptr<ice::PrimitiveType> ice_type(const LogicalType &logical) {
    if (!scalar_mapping(logical.kind))
        throw MetadataError(MetadataErrorCode::Unsupported, "type not supported by the Iceberg SQL bridge");
    return ice_storage_type(managed_storage_type(logical));
}
inline std::shared_ptr<ice::Schema> ice_schema(const LogicalSchema &schema, bool extended_time = false,
        const std::set<uint32_t> &standard_time = {}) {
    std::vector<ice::SchemaField> fields;
    for (const auto &f : schema) {
        const bool microseconds = extended_time && f.type.kind == LogicalTypeId::Time && !standard_time.count(f.id);
        fields.emplace_back(f.id, f.name, microseconds ? ice::int64() : ice_storage_type(managed_storage_type(f.type)), f.nullable,
            microseconds ? "lemo.logical-type.v1:TIME" : managed_type_annotation(f.type));
    }
    return std::make_shared<ice::Schema>(std::move(fields), 0);
}
// Only summarize complete, flat columns of the selected file bag. Iceberg
// bounds are inclusive cost hints, never proofs of exact extrema or NDV.
class ManifestColumns {
    struct Slot {
        MetadataColumnSummary summary;
        bool range;
    };
    const LogicalSchema &schema_;
    std::vector<Slot> slots_;
    size_t remaining_ = 65536;

    static std::optional<int64_t> endpoint(const std::map<int32_t, std::vector<uint8_t>> &bounds,
                                           const LogicalField &field) {
        const auto it = bounds.find(field.id);
        if (it == bounds.end()) return {};
        const auto storage = managed_storage_type(field.type);
        const bool wide = storage.kind == StorageTypeId::BigInt;
        if (it->second.size() != (wide ? 8 : 4)) return {};
        auto value = ice::Literal::Deserialize(it->second, ice_storage_type(storage));
        if (!value) return {};
        if (wide) return std::get<int64_t>(value->value());
        return std::get<int32_t>(value->value());
    }
public:
    explicit ManifestColumns(const LogicalSchema &schema) : schema_(schema) {
        if (schema.size() > max_manifest_columns) return;
        slots_.reserve(schema.size());
        for (const auto &field : schema)
            slots_.push_back({{field.id, 0}, statistics_range_type(field.type)});
    }
    bool enabled() const { return !slots_.empty(); }
    void add(const ice::DataFile &file) {
        if (file.record_count < 0 || remaining_ < slots_.size()) {
            slots_.clear();
            return;
        }
        remaining_ -= slots_.size();
        if (!file.record_count) return;
        for (size_t i = 0; i < slots_.size(); ++i) {
            auto &[column, range] = slots_[i];
            const auto &field = schema_[i];
            const auto values = file.value_counts.find(field.id);
            const auto nulls = file.null_value_counts.find(field.id);
            if (values == file.value_counts.end() || values->second != file.record_count ||
                    (nulls != file.null_value_counts.end() &&
                     (nulls->second < 0 || nulls->second > file.record_count || (!field.nullable && nulls->second)))) {
                column.null_count.reset();
                range = false;
                continue;
            }
            if (nulls == file.null_value_counts.end()) column.null_count.reset();
            else {
                // The caller stops on overflow of the enclosing row count.
                if (column.null_count) *column.null_count += uint64_t(nulls->second);
                if (nulls->second == file.record_count) continue;
            }
            if (!range) continue;
            const auto low = endpoint(file.lower_bounds, field);
            const auto high = endpoint(file.upper_bounds, field);
            if (!low || !high || !statistics_valid_range(field.type, *low, *high)) {
                range = false;
                continue;
            }
            if (!column.minimum || *low < *column.minimum) column.minimum = low;
            if (!column.maximum || *high > *column.maximum) column.maximum = high;
        }
    }
    std::vector<MetadataColumnSummary> finish() const {
        std::vector<MetadataColumnSummary> result;
        for (auto [column, range] : slots_) {
            if (!range) { column.minimum.reset(); column.maximum.reset(); }
            if (column.null_count || column.minimum) result.push_back(column);
        }
        return result;
    }
};

class MetadataPhase {
public:
    MetadataPhase(const char *phase,const std::string &operation = {})
        : phase_(phase),operation_(operation),started_(std::chrono::steady_clock::now()) {}
    void set_checked_uri(const std::string &uri) { object_uri_ = uri; }
    void mark_reused() noexcept { reused_ = true; }
    void cache_columns(size_t bytes) noexcept { cache_bytes_ = bytes; }
    ~MetadataPhase() {
        if(!lemo::get_environment("LEMO_METADATA_IO_TRACE_ENABLED"))return;
        try {
            LogRecord record("metadata","iceberg","INFO","metadata_phase");
            if (reused_) record.field("reused", uint64_t(1));
            if (cache_bytes_) record.field("manifest_column_cache_bytes", *cache_bytes_);
            record.field("phase",phase_).field("operation_id",operation_).field("object_uri",object_uri_).field("duration_ns",static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-started_).count()));
            emit_log(std::cout,std::move(record));
        } catch(...) {} // Observation must never replace a result or cleanup.
    }
private:
    const char *phase_;std::string operation_,object_uri_;std::chrono::steady_clock::time_point started_;
    bool reused_ = false;
    std::optional<uint64_t> cache_bytes_;
};
inline int manifest_rewrite_threshold() {
    const auto *setting = lemo::get_environment("LEMO_METADATA_MANIFEST_REWRITE_MIN_COUNT");
    if (!setting) return 100;
    std::string_view value(setting);
    int count = 0;
    auto parsed = std::from_chars(value.data(), value.data() + value.size(), count);
    require(parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size() &&
            (count == 0 || count >= 2), "invalid manifest rewrite minimum count");
    return count;
}

struct ManifestRewritePlan {
    std::vector<ice::ManifestFile> selected;
    std::vector<ice::ManifestFile> kept;
};

inline ice::Result<ManifestRewritePlan> manifest_rewrite_plan(const ice::TableMetadata &metadata,
    const std::shared_ptr<ice::Snapshot> &snapshot, const std::shared_ptr<ice::FileIO> &io, int threshold) {
    ManifestRewritePlan plan;
    if (!snapshot || !threshold || metadata.format_version != 2 || metadata.partition_specs.size() != 1 ||
        !metadata.partition_specs.front()->IsUnpartitioned())
        return plan;
    const auto spec_id = metadata.partition_specs.front()->spec_id();
    const auto target = metadata.properties.Get(ice::TableProperties::kManifestTargetSizeBytes);
    ice::SnapshotReader reader(snapshot.get());
    ICEBERG_ASSIGN_OR_RAISE(auto manifests,reader.Manifests(io));
    std::vector<const ice::ManifestFile *> small;
    for (const auto &manifest : manifests) {
        if (manifest.content != ice::ManifestContent::kData || manifest.partition_spec_id != spec_id)
            return plan;
        if (manifest.manifest_length > 0 && manifest.manifest_length <= target / 2 &&
            manifest.added_files_count.has_value() && manifest.existing_files_count.has_value())
            small.push_back(&manifest);
    }
    if (small.size() < static_cast<size_t>(threshold))
        return plan;
    std::stable_sort(small.begin(),small.end(),[](auto left,auto right) {
        return left->manifest_length < right->manifest_length;
    });
    int64_t remaining = target;
    std::unordered_set<std::string_view> paths;
    // One bounded batch per durable job. A successful head schedules another probe.
    for (const auto *manifest : small) {
        if (manifest->manifest_length > remaining || plan.selected.size() == 128) break;
        remaining -= manifest->manifest_length;
        paths.insert(manifest->manifest_path);
        plan.selected.push_back(*manifest);
    }
    if (plan.selected.size() < 2) return ManifestRewritePlan{};
    for (const auto &manifest : manifests)
        if (!paths.contains(manifest.manifest_path)) plan.kept.push_back(manifest);
    return plan;
}

class RewriteManifests final : public ice::SnapshotUpdate {
  public:
    RewriteManifests(std::shared_ptr<ice::TransactionContext> context, int64_t parent, ManifestRewritePlan plan)
        : SnapshotUpdate(std::move(context)), parent_(parent), plan_(std::move(plan)) {}

    bool IsRetryable() const override { return false; }

  protected:
    std::string operation() override { return std::string(ice::DataOperation::kReplace); }
    ice::Status CleanUncommitted(const std::unordered_set<std::string> &) override {
        // OwnedIO delegates physical cleanup to the durable TM object ledger.
        return {};
    }
    std::unordered_map<std::string,std::string> Summary() override { return summary_.Build(); }
    ice::Result<std::vector<ice::ManifestFile>> Apply(const ice::TableMetadata &metadata,
        const std::shared_ptr<ice::Snapshot> &snapshot) override {
        if (!snapshot || snapshot->snapshot_id != parent_)
            return ice::CommitFailed("manifest rewrite parent changed");
        ICEBERG_ASSIGN_OR_RAISE(auto spec,metadata.PartitionSpec());
        ICEBERG_ASSIGN_OR_RAISE(auto schema,metadata.Schema());
        const auto &io = ctx_->table->io();
        ice::RollingManifestWriter writer([&] {
            auto path = ManifestPath();
            RegisterStagedFile(path);
            return ice::ManifestWriter::MakeWriter(2,SnapshotId(),path,io,spec,schema);
        },target_manifest_size_bytes());
        int64_t expected = 0;
        int64_t rewritten = 0;
        for (const auto &manifest : plan_.selected) {
            expected += int64_t(*manifest.added_files_count) + *manifest.existing_files_count;
            ICEBERG_ASSIGN_OR_RAISE(auto reader,ice::ManifestReader::Make(manifest,io,schema,spec,true));
            ICEBERG_ASSIGN_OR_RAISE(auto entries,reader->LiveEntriesStream());
            for (;;) {
                ICEBERG_ASSIGN_OR_RAISE(auto entry,entries->Next());
                if (!entry) break;
                if (!entry->data_file || !entry->snapshot_id || !entry->sequence_number || !entry->file_sequence_number)
                    return ice::ValidationFailed("manifest rewrite requires committed v2 file identity");
                ICEBERG_RETURN_UNEXPECTED(writer.WriteExistingEntry(entry->data_file,*entry->snapshot_id,
                    *entry->sequence_number,entry->file_sequence_number));
                ++rewritten;
            }
        }
        if (rewritten != expected)
            return ice::ValidationFailed("manifest rewrite changed active file count");
        ICEBERG_RETURN_UNEXPECTED(writer.Close());
        ICEBERG_ASSIGN_OR_RAISE(auto merged,writer.ToManifestFiles());
        if (merged.size() >= plan_.selected.size())
            return ice::ValidationFailed("manifest rewrite did not reduce manifest count");
        merged.insert(merged.end(),plan_.kept.begin(),plan_.kept.end());
        summary_ = BuildManifestCountSummary(merged,static_cast<int32_t>(plan_.selected.size()));
        return merged;
    }

  private:
    int64_t parent_;
    ManifestRewritePlan plan_;
};

// All Iceberg-created objects pass through this gate. Automatic deletion is
// denied; explicit reclaim below requires a durable abort and matching receipt.
class OwnedIO final : public ice::FileIO {
  public:
    OwnedIO(fs::path root, std::shared_ptr<Warehouse> warehouse, std::shared_ptr<SqliteStore> store, std::optional<CommitContext> ctx = {})
        : root_(std::move(root)), warehouse_(std::move(warehouse)), store_(std::move(store)), ctx_(std::move(ctx)),
          base_(ice::arrow::ArrowFileSystemFileIO::MakeLocalFileIO()) {}
    std::function<void(const std::string &)> before_publication;
    void checked(const std::string &name) { warehouse_->check(name); }
    void reuse_verified_input(const std::string &uri, WarehouseCache::File path) {
        std::lock_guard lock(inputs_mutex_);
        inputs_.insert_or_assign(uri,path);
    }
    class Input final : public ice::InputFile {
        std::string location_;
        WarehouseCache::File file_;
        std::unique_ptr<ice::InputFile> local_;
      public:
        Input(std::string location, WarehouseCache::File file, std::unique_ptr<ice::InputFile> local)
            : location_(std::move(location)), file_(std::move(file)), local_(std::move(local)) {}
        std::string_view location() const override { return location_; }
        ice::Result<int64_t> Size() const override { return local_->Size(); }
        ice::Result<std::unique_ptr<ice::SeekableInputStream>> Open() override { return local_->Open(); }
    };
    ice::Result<std::unique_ptr<ice::InputFile>> NewInputFile(std::string name) override {
        try {
            MetadataPhase phase("input_file",ctx_?ctx_->operation_id:std::string{});
            std::lock_guard lock(inputs_mutex_);
            const auto reuse=lemo::get_environment("LEMO_METADATA_IO_REUSE_ENABLED");
            const bool enabled=!reuse || std::string_view(reuse)!="0";
            const auto found = enabled ? inputs_.find(name) : inputs_.end();
            WarehouseCache::File path;
            if (found != inputs_.end()) {
                // A cached location does not grant access to the URI on a later open.
                checked(name);
                path = found->second;
            } else {
                // Warehouse::read validates the URI before resolving or staging it.
                path = warehouse_->read(name);
                if (enabled) inputs_.emplace(name, path);
            }
            phase.set_checked_uri(name);
            auto local = take(base_->NewInputFile(path->string()));
            return std::unique_ptr<ice::InputFile>(new Input(std::move(name), std::move(path), std::move(local)));
        } catch (const std::exception &e) {
            return ice::IOError(e.what());
        }
    }
    ice::Result<std::unique_ptr<ice::InputFile>> NewInputFile(std::string name, size_t length) override {
        (void)length;
        return NewInputFile(std::move(name));
    }
    class Stream final : public ice::PositionOutputStream {
        WarehouseCache::File file_;
        std::unique_ptr<ice::PositionOutputStream> base_;
        OwnedIO &io_;
        std::string path_;
        bool done_ = false;

      public:
        Stream(WarehouseCache::File file, std::unique_ptr<ice::PositionOutputStream> base, OwnedIO &io, std::string path)
            : file_(std::move(file)), base_(std::move(base)), io_(io), path_(std::move(path)) {}
        ice::Result<int64_t> Position() const override { return base_->Position(); }
        ice::Status Write(std::span<const std::byte> b) override { return base_->Write(b); }
        ice::Status Flush() override { return base_->Flush(); }
        ice::Status Close() override {
            if (done_)
                return {};
            ICEBERG_RETURN_UNEXPECTED(base_->Close());
            try {
                const auto &local = *file_;
                sync_file(local);
                sync_dir(local.parent_path());
                auto f = fingerprint_local_file(local);
                if (io_.warehouse_->remote()) io_.warehouse_->publish(path_, local);
                take(io_.store_->acknowledge_object(*io_.ctx_, path_, f.bytes, f.sha256));
                {std::lock_guard lock(io_.inputs_mutex_);io_.inputs_.insert_or_assign(path_,file_);}
                if(io_.before_publication)io_.before_publication(path_);
                done_ = true;
                return {};
            } catch (const std::exception &e) {
                return ice::IOError(e.what());
            }
        }
    };
    class Output final : public ice::OutputFile {
        OwnedIO &io_;
        std::string path_;

      public:
        Output(OwnedIO &io, std::string path) : io_(io), path_(std::move(path)) {}
        std::string_view location() const override { return path_; }
        ice::Result<std::unique_ptr<ice::PositionOutputStream>> Create() override {
            try {
                require(io_.ctx_.has_value(), "read-only FileIO");
                io_.checked(path_);
                // Remote exclusivity is enforced atomically by CREATE(overwrite=false).
                if(!io_.warehouse_->remote())
                    require(!io_.warehouse_->exists(path_), "immutable object already exists");
                take(io_.store_->reserve_object(*io_.ctx_, path_));
                const auto local = io_.warehouse_->stage(path_);
                // Remote staging lives in the cache, already created and pinned by
                // Warehouse. Only local table directories belong to the durable tree.
                if (!io_.warehouse_->remote()) durable_directories(local->parent_path(), io_.root_);
                auto output = take(io_.base_->NewOutputFile(local->string()));
                auto stream = take(output->Create());
                return std::unique_ptr<ice::PositionOutputStream>(new Stream(local, std::move(stream), io_, path_));
            } catch (const std::exception &e) {
                return ice::IOError(e.what());
            }
        }
        ice::Result<std::unique_ptr<ice::PositionOutputStream>> CreateOrOverwrite() override {
            return Create();
        }
    };
    ice::Result<std::unique_ptr<ice::OutputFile>> NewOutputFile(std::string path) override {
        try {
            checked(path);
            return std::unique_ptr<ice::OutputFile>(new Output(*this, std::move(path)));
        } catch (const std::exception &e) {
            return ice::IOError(e.what());
        }
    }
    ice::Status DeleteFile(const std::string &) override {
        return ice::NotAllowed("automatic object deletion is gated; explicit reclaim required");
    }

  private:
    fs::path root_;
    std::shared_ptr<Warehouse> warehouse_;
    std::shared_ptr<SqliteStore> store_;
    std::optional<CommitContext> ctx_;
    std::unique_ptr<ice::FileIO> base_;
    std::mutex inputs_mutex_;
    std::map<std::string,WarehouseCache::File> inputs_;
};
// This checks the native immutable layout at both the pinned base and live head.
// Expose the fixed library's history validators for an unchanged write,
// which does not apply a SnapshotUpdate.
struct PartitionOverwriteHistory : ice::MergingSnapshotUpdate {
    using ice::MergingSnapshotUpdate::ValidateAddedDataFiles;
    using ice::MergingSnapshotUpdate::ValidateDeletedDataFiles;
    using ice::MergingSnapshotUpdate::ValidateNoNewDeleteFiles;
};
inline std::optional<int64_t> file_partition_value(const ice::DataFile &file) {
    const auto values = file.partition.values();
    const auto *key = values.size() == 1 ? std::get_if<int64_t>(&values.front().value()) : nullptr;
    return key ? std::optional<int64_t>(*key) : std::nullopt;
}
inline bool identity_partition_type(LogicalTypeId kind) {
    return kind == LogicalTypeId::BigInt || kind == LogicalTypeId::Integer || kind == LogicalTypeId::Date ||
        kind == LogicalTypeId::Varchar || kind == LogicalTypeId::Boolean || kind == LogicalTypeId::Decimal ||
        kind == LogicalTypeId::Timestamp || kind == LogicalTypeId::TimestampTz || kind == LogicalTypeId::Blob ||
        kind == LogicalTypeId::Float || kind == LogicalTypeId::Double || kind == LogicalTypeId::Time || kind == LogicalTypeId::Uuid;
}
inline bool rewrite_partition_matches(const ice::DataFile &file, const ice::PartitionSpec &spec,
    const std::optional<int64_t> &partition) {
    if (file.partition_spec_id != spec.spec_id()) return false;
    const auto values = file.partition.values();
    if (spec.fields().empty()) return !partition && values.empty();
    if (partition) return spec.fields().size() == 1 && file_partition_value(file) == partition;
    return values.size() == spec.fields().size();
}
using RewritePartitionValues = std::vector<std::optional<std::string>>;
inline RewritePartitionValues rewrite_partition_values(const ice::PartitionValues &partition) {
    RewritePartitionValues key;
    for (const auto &value : partition.values()) {
        if (value.IsNull()) {
            key.emplace_back(std::nullopt);
        } else {
            const auto encoded = take(value.Serialize());
            key.emplace_back(std::in_place, encoded.begin(), encoded.end());
        }
    }
    return key;
}
inline bool same_rewrite_partition(const ice::PartitionValues &left, const ice::PartitionValues &right) {
    return rewrite_partition_values(left) == rewrite_partition_values(right);
}
inline void validate_overwrite_file(const MetadataWrite &write, const ice::DataFile &file) {
    if (!file.record_count || !write.is_partition_overwrite()) return;
    if (write.overwrite_values) {
        const auto values = file.partition.values();
        require(values.size() == 1, "overwrite file has no single partition value");
        std::optional<std::string> key;
        if (!values.front().IsNull()) {
            const auto bytes = take(values.front().Serialize());
            key.emplace(bytes.begin(), bytes.end());
        }
        const auto &selected = write.overwrite_values->values;
        require(std::find(selected.begin(), selected.end(), key) != selected.end(),
            "selected file is outside the overwrite partition scope");
        return;
    }
    const auto key = file_partition_value(file);
    const bool selected = key && (write.overwrite_partitions
        ? std::binary_search(write.overwrite_partitions->begin(), write.overwrite_partitions->end(), *key)
        : *key == *write.overwrite_partition);
    require(selected, "selected file is outside the overwrite partition scope");
}
inline bool day_partition(const ice::PartitionSpec &spec) {
    const auto fields = spec.fields();
    return fields.size() == 1 && fields.front().transform()->transform_type() == ice::TransformType::kDay;
}
inline uint32_t partition_source(const ice::PartitionSpec &spec, const LogicalSchema &schema) {
    const auto fields = spec.fields();
    if (fields.empty()) return 0;
    require(fields.size() <= schema.size(), "managed partition layout exceeds schema width");
    std::set<int32_t> sources;
    for (const auto &partition : fields) {
        const auto transform = partition.transform()->transform_type();
        const auto source_id = partition.source_id();
        require(sources.insert(source_id).second, "partition fields require distinct source columns");
        const auto source = std::find_if(schema.begin(), schema.end(), [&](const auto &field) {
            return field.id == static_cast<uint32_t>(source_id);
        });
        require(source_id > 0 && source != schema.end() &&
                    ((transform == ice::TransformType::kDay &&
                      (source->type.kind == LogicalTypeId::Timestamp || source->type.kind == LogicalTypeId::TimestampTz)) ||
                     (transform == ice::TransformType::kIdentity && identity_partition_type(source->type.kind))),
                "unsupported managed partition transform or source type");
    }
    return static_cast<uint32_t>(fields.front().source_id());
}
inline bool bigint_partition(uint32_t source, const LogicalSchema &schema) {
    return std::any_of(schema.begin(), schema.end(), [&](const auto &field) {
        return field.id == source && field.type.kind == LogicalTypeId::BigInt;
    });
}
inline std::pair<int64_t, int64_t> overwrite_day_bounds(int32_t day) {
    constexpr int64_t micros_per_day = 86400000000;
    const auto start = static_cast<__int128>(day) * micros_per_day;
    const auto end = start + micros_per_day;
    require(start > std::numeric_limits<int64_t>::min() && end < std::numeric_limits<int64_t>::max(),
        "overwrite DATE is outside the finite timestamp day range");
    return {static_cast<int64_t>(start), static_cast<int64_t>(end)};
}
inline std::vector<ice::Literal> typed_overwrite_literals(const MetadataWrite &write, bool by_day) {
    auto scope = *write.overwrite_values;
    normalize_overwrite_values(scope);
    const auto field = std::find_if(write.schema.begin(), write.schema.end(),
        [&](const auto &column) { return column.id == scope.source_id; });
    require(field != write.schema.end() && identity_partition_type(field->type.kind),
        "typed overwrite source is not a supported partition field");
    auto type = ice_storage_type(by_day ? StorageType{StorageTypeId::Date} : managed_storage_type(field->type));
    std::vector<ice::Literal> result;
    for (const auto &bytes : scope.values) {
        if (!bytes) { result.push_back(ice::Literal::Null(type)); continue; }
        auto value = take(ice::Literal::Deserialize(
            std::span<const uint8_t>(reinterpret_cast<const uint8_t *>(bytes->data()), bytes->size()), type));
        if (by_day) (void)overwrite_day_bounds(std::get<int32_t>(value.value()));
        if (field->type.kind == LogicalTypeId::Time) {
            const auto micros = std::get<int64_t>(value.value());
            require(micros >= 0 && micros < 86400000000LL, "overwrite TIME outside a day");
        }
        if (field->type.kind == LogicalTypeId::Decimal) {
            ice::int128_t limit = 1;
            for (uint32_t i = 0; i < field->type.precision; ++i) limit *= 10;
            const auto unscaled = std::get<ice::Decimal>(value.value()).value();
            require(unscaled > -limit && unscaled < limit, "overwrite DECIMAL exceeds its precision");
        }
        if (field->type.kind == LogicalTypeId::Float)
            value = ice::Literal::Float(float_from_bits<float>(iceberg_float_bits(std::get<float>(value.value()))));
        if (field->type.kind == LogicalTypeId::Double)
            value = ice::Literal::Double(float_from_bits<double>(iceberg_float_bits(std::get<double>(value.value()))));
        const auto canonical = take(value.Serialize());
        require(std::string(canonical.begin(), canonical.end()) == *bytes,
            "overwrite partition value is not a canonical Iceberg literal");
        result.push_back(std::move(value));
    }
    return result;
}
inline std::shared_ptr<ice::Expression> day_overwrite_filter(
    const LogicalField &field, const std::vector<ice::Literal> &days) {
    std::vector<std::shared_ptr<ice::Expression>> filters;
    for (const auto &day : days) {
        if (day.IsNull()) {
            filters.push_back(ice::Expressions::IsNull(field.name));
            continue;
        }
        const auto [start, end] = overwrite_day_bounds(std::get<int32_t>(day.value()));
        const auto timestamp = [&](int64_t micros) {
            return field.type.kind == LogicalTypeId::TimestampTz ? ice::Literal::TimestampTz(micros)
                                                           : ice::Literal::Timestamp(micros);
        };
        filters.push_back(ice::Expressions::And(
            ice::Expressions::GreaterThanOrEqual(field.name, timestamp(start)),
            ice::Expressions::LessThan(field.name, timestamp(end))));
    }
    while (filters.size() > 1) {
        size_t next = 0;
        for (size_t i = 0; i < filters.size(); i += 2)
            filters[next++] = i + 1 < filters.size() ? ice::Expressions::Or(filters[i], filters[i + 1])
                                                   : filters[i];
        filters.resize(next);
    }
    return filters.empty() ? ice::Expressions::AlwaysFalse() : filters.front();
}
inline std::pair<ice::int128_t, ice::int128_t> decimal_bounds(const ::parquet::Statistics &stats,
                                                    const ::parquet::ColumnDescriptor &column) {
    switch (column.physical_type()) {
    case ::parquet::Type::INT32: {
        const auto &values = static_cast<const ::parquet::Int32Statistics &>(stats);
        return {values.min(), values.max()};
    }
    case ::parquet::Type::INT64: {
        const auto &values = static_cast<const ::parquet::Int64Statistics &>(stats);
        return {values.min(), values.max()};
    }
    case ::parquet::Type::FIXED_LEN_BYTE_ARRAY: {
        const auto &values = static_cast<const ::parquet::FLBAStatistics &>(stats);
        return {take(ice::Decimal::FromBigEndian(values.min().ptr, column.type_length())).value(),
                take(ice::Decimal::FromBigEndian(values.max().ptr, column.type_length())).value()};
    }
    case ::parquet::Type::BYTE_ARRAY: {
        const auto &values = static_cast<const ::parquet::ByteArrayStatistics &>(stats);
        require(values.min().len <= 16 && values.max().len <= 16, "invalid DECIMAL partition bounds length");
        return {take(ice::Decimal::FromBigEndian(values.min().ptr, values.min().len)).value(),
                take(ice::Decimal::FromBigEndian(values.max().ptr, values.max().len)).value()};
    }
    default:
        throw MetadataError(MetadataErrorCode::Validation, "invalid DECIMAL partition statistics type");
    }
}
template <class T>
inline ice::Literal float_partition_value(const ::parquet::ColumnChunkMetaData &chunk) {
    const auto &metadata = chunk.key_value_metadata();
    const auto result = metadata ? metadata->Get("lemo.identity.float_bits")
                                 : arrow::Result<std::string>(arrow::Status::Invalid("missing column metadata"));
    require(result.ok(), "floating-point partition row group lacks exact identity statistics");
    const auto &encoded = *result;
    FloatBits<T> bits = 0;
    const auto parsed = std::from_chars(encoded.data(), encoded.data() + encoded.size(), bits);
    require(parsed.ec == std::errc{} && parsed.ptr == encoded.data() + encoded.size(),
            "invalid floating-point partition statistics");
    const auto value = float_from_bits<T>(bits);
    require(iceberg_float_bits(value) == bits, "non-canonical floating-point partition statistics");
    if constexpr (std::is_same_v<T, float>) return ice::Literal::Float(value);
    else return ice::Literal::Double(value);
}
// The caller must supply file descriptors from the pinned scan, keyed by
// their exact manifest path. Parquet contents cannot establish that a path
// belongs to the table or determine its partition.
using PositionDeleteInputs = std::map<std::string, std::shared_ptr<ice::DataFile>, std::less<>>;

inline const ice::DataFile &validate_position_delete_rows(::parquet::ParquetFileReader &reader,
    const MetadataFile &file, const ice::PartitionSpec &spec, const PositionDeleteInputs &inputs) {
    const auto metadata = reader.metadata();
    const auto schema = metadata->schema();
    require(file.position_delete && metadata->num_rows() > 0 &&
        static_cast<uint64_t>(metadata->num_rows()) == file.rows &&
        schema->num_columns() == 2 && schema->group_node()->field_count() == 2,
        "position delete Parquet row count or schema mismatch");
    const auto path_column = schema->Column(0);
    const auto position_column = schema->Column(1);
    const auto path_node = path_column->schema_node();
    const auto position_node = position_column->schema_node();
    const auto path_type = path_node->logical_type();
    const auto position_type = position_node->logical_type();
    require(path_node->field_id() == 2147483546 && path_node->name() == "file_path" &&
        path_column->physical_type() == ::parquet::Type::BYTE_ARRAY && path_type && path_type->is_string() &&
        position_node->field_id() == 2147483545 && position_node->name() == "pos" &&
        position_column->physical_type() == ::parquet::Type::INT64 &&
        (!position_type || position_type->is_none() ||
            (position_type->is_int() && static_cast<const ::parquet::IntLogicalType &>(*position_type).is_signed() &&
                static_cast<const ::parquet::IntLogicalType &>(*position_type).bit_width() == 64)) &&
        path_column->max_definition_level() == 0 && path_column->max_repetition_level() == 0 &&
        position_column->max_definition_level() == 0 && position_column->max_repetition_level() == 0,
        "invalid position delete Parquet fields");

    auto declared = *file.position_delete;
    normalize_position_delete_references(declared);
    auto next_reference = declared.referenced_data_files.begin();
    const ice::DataFile *first = nullptr;
    const ice::DataFile *previous = nullptr;
    int64_t previous_position = -1;
    int64_t total_rows = 0;
    constexpr int64_t batch_size = 1024;
    std::array<::parquet::ByteArray, batch_size> paths;
    std::array<int64_t, batch_size> positions;
    for (int index = 0; index < metadata->num_row_groups(); ++index) {
        const auto group = reader.RowGroup(index);
        const auto path_reader = std::static_pointer_cast<::parquet::ByteArrayReader>(group->Column(0));
        const auto position_reader = std::static_pointer_cast<::parquet::Int64Reader>(group->Column(1));
        const auto group_rows = group->metadata()->num_rows();
        require(group_rows >= 0 && group_rows <= metadata->num_rows() - total_rows,
            "invalid position delete Parquet row group count");
        int64_t position_count = 0;
        int64_t position_offset = 0;
        for (int64_t remaining = group_rows; remaining > 0;) {
            int64_t path_count = 0;
            const auto path_levels = path_reader->ReadBatch(std::min(batch_size, remaining),
                nullptr, nullptr, paths.data(), &path_count);
            require(path_count > 0 && path_levels == path_count, "truncated position delete paths");
            for (int64_t row = 0; row < path_count; ++row) {
                if (position_offset == position_count) {
                    const auto position_levels = position_reader->ReadBatch(std::min(batch_size, remaining - row),
                        nullptr, nullptr, positions.data(), &position_count);
                    require(position_count > 0 && position_levels == position_count, "truncated delete positions");
                    position_offset = 0;
                }
                require(paths[row].len > 0, "empty position delete path");
                const std::string_view path(reinterpret_cast<const char *>(paths[row].ptr), paths[row].len);
                if (!previous || path != previous->file_path) {
                    require(next_reference != declared.referenced_data_files.end() && path == *next_reference,
                        "position delete path differs from selected references or is out of order");
                    const auto input = inputs.find(path);
                    require(input != inputs.end() && input->second &&
                        input->second->content == ice::DataFile::Content::kData &&
                        input->second->partition_spec_id == spec.spec_id(),
                        "position delete path is not a data file in the pinned partition spec");
                    previous = input->second.get();
                    if (!first) first = previous;
                    require(same_rewrite_partition(first->partition, previous->partition),
                        "position delete file spans different partition values");
                    previous_position = -1;
                    ++next_reference;
                }
                const auto position = positions[position_offset++];
                require(position >= 0 && position >= previous_position && position < previous->record_count,
                    "position delete row ordinal is out of range or out of order");
                previous_position = position;
            }
            remaining -= path_count;
        }
        require(!path_reader->HasNext() && position_offset == position_count && !position_reader->HasNext(),
            "position delete row group has extra values");
        total_rows += group_rows;
    }
    require(total_rows == metadata->num_rows() && first && next_reference == declared.referenced_data_files.end(),
        "position delete rows do not cover the declared references");
    return *first;
}

inline std::shared_ptr<ice::DataFile> validate_parquet(const fs::path &path, const MetadataFile &f,
                                                const LogicalSchema &schema, const ice::PartitionSpec &spec,
                                                const std::shared_ptr<Warehouse> &warehouse = {},
                                                std::string *validated_identity = nullptr,
                                                const PositionDeleteInputs *delete_inputs = nullptr, const StorageSchema *storage_schema = nullptr) {
    if (f.position_delete) {
        require(delete_inputs && f.bytes <= INT64_MAX, "position delete requires a pinned input inventory");
        const bool remote = warehouse && warehouse->remote();
        const auto identity = remote ? warehouse->inspect(f.path).token : std::string{};
        const auto cached = remote ? warehouse->read(f.path, f.bytes) : nullptr;
        const auto &local_path = remote ? *cached : path;
        const auto fingerprint = fingerprint_local_file(local_path);
        require(fingerprint.bytes == f.bytes && fingerprint.sha256 == f.sha256, "selected delete file content changed");
        auto reader = ::parquet::ParquetFileReader::OpenFile(local_path.string(), false);
        const auto &input = validate_position_delete_rows(*reader, f, spec, *delete_inputs);
        if (remote) require(warehouse->identity(f.path) == identity, "selected HDFS delete file changed");
        if (validated_identity) *validated_identity = identity;
        auto file = std::make_shared<ice::DataFile>();
        file->content = ice::DataFile::Content::kPositionDeletes;
        file->file_path = f.path;
        file->partition_spec_id = spec.spec_id();
        file->partition = input.partition;
        file->record_count = f.rows;
        file->file_size_in_bytes = f.bytes;
        return file;
    }
    (void)partition_source(spec, schema);
    const auto partition_fields = spec.fields();
    std::vector<std::optional<ice::Literal>> partition_values(partition_fields.size());
    std::shared_ptr<::parquet::FileMetaData> md;
    if(warehouse && warehouse->remote()) {
        const auto identity=warehouse->inspect(f.path);
        require(identity.bytes==f.bytes,"selected HDFS size differs");
        require(f.bytes>=12,"truncated Parquet");
        require(warehouse->range(f.path,0,4)=="PAR1","invalid Parquet header");
        const auto tail=warehouse->range(f.path,f.bytes-8,8);
        require(tail.substr(4)=="PAR1","encrypted/invalid Parquet footer");
        uint32_t length=0;
        for(unsigned i=0;i<4;++i)length|=uint32_t(static_cast<unsigned char>(tail[i]))<<(8*i);
        require(length>0 && length<=64*1024*1024 && length<=f.bytes-12,"invalid Parquet metadata length");
        // Same footer bounds as Arrow SerializedFile; let native Parquet decode
        // Thrift and statistics. Never prefetch a tail block containing row data.
        std::string footer;footer.reserve(length);
        for(uint64_t offset=f.bytes-8-length;offset<f.bytes-8;) {
            auto part=warehouse->range(f.path,offset,std::min<uint64_t>(8*1024*1024,f.bytes-8-offset));
            offset+=part.size();footer+=part;
        }
        auto consumed=length;
        md=::parquet::FileMetaData::Make(footer.data(),&consumed);
        require(consumed==length,"trailing Parquet metadata bytes");
        require(warehouse->identity(f.path)==identity.token,"selected HDFS identity changed");
        if(validated_identity)*validated_identity=identity.token;
    } else {
        auto fingerprint = fingerprint_local_file(path);
        require(fingerprint.bytes == f.bytes && fingerprint.sha256 == f.sha256,"selected output content changed");
        auto reader=::parquet::ParquetFileReader::OpenFile(path.string(),false);
        md=reader->metadata();
    }
    auto ps = md->schema();
    require(md->num_rows() >= 0 && static_cast<uint64_t>(md->num_rows()) == f.rows &&
                ps->num_columns() == static_cast<int>(schema.size()) &&
                ps->group_node()->field_count() == static_cast<int>(schema.size()),
            "Parquet row count or flat schema mismatch");
    auto file = std::make_shared<ice::DataFile>();
    file->file_path = path.string();
    file->partition_spec_id = spec.spec_id();
    file->record_count = f.rows;
    file->file_size_in_bytes = f.bytes;
    require(!storage_schema || storage_schema->size() == schema.size(), "Parquet storage schema width mismatch");
    for (size_t i = 0; i < schema.size(); ++i) {
        const auto &logical_field = schema[i];
        require(!storage_schema || matches_managed_field(logical_field, storage_schema->at(i)),
                "Parquet storage field differs from logical schema");
        const auto storage = storage_schema ? storage_schema->at(i).type : managed_storage_type(logical_field.type);
        const StorageField field{logical_field.id, logical_field.name, storage, logical_field.nullable};
        const bool extended_time = logical_field.type.kind == LogicalTypeId::Time && storage.kind == StorageTypeId::BigInt;
        const bool adapted_integer = !extended_time && managed_logical_type(storage, {}) != logical_field.type;
        const auto partition = std::find_if(partition_fields.begin(), partition_fields.end(), [&](const auto &entry) {
            return static_cast<uint32_t>(entry.source_id()) == field.id;
        });
        const auto partition_id = partition == partition_fields.end() ? 0 : field.id;
        const bool partition_by_day = partition_id &&
            partition->transform()->transform_type() == ice::TransformType::kDay;
        const auto add_partition_value = [&](ice::Literal value) {
            partition_values[partition - partition_fields.begin()] = std::move(value);
        };
        auto col = ps->Column(i);
        auto node = col->schema_node();
        require(node->field_id() == static_cast<int>(field.id) && node->name() == field.name &&
                    col->max_repetition_level() == 0,
                "Parquet field ID/name mismatch");
        bool type = false;
        auto logical = node->logical_type();
        const auto plain_int = [&](int width) {
            if (!logical || logical->is_none())
                return true;
            if (!logical->is_int())
                return false;
            const auto &integer = static_cast<const ::parquet::IntLogicalType &>(*logical);
            return integer.is_signed() && integer.bit_width() == width;
        };
        switch (field.type.kind) {
        case StorageTypeId::BigInt:
            type = col->physical_type() == ::parquet::Type::INT64 && plain_int(64);
            break;
        case StorageTypeId::Integer:
            type = col->physical_type() == ::parquet::Type::INT32 && plain_int(32);
            break;
        case StorageTypeId::Date:
            type = col->physical_type() == ::parquet::Type::INT32 && logical && logical->is_date();
            break;
        case StorageTypeId::Boolean:
            type = col->physical_type() == ::parquet::Type::BOOLEAN;
            break;
        case StorageTypeId::Varchar:
            type = col->physical_type() == ::parquet::Type::BYTE_ARRAY && logical && logical->is_string();
            break;
        case StorageTypeId::Blob:
            type = col->physical_type() == ::parquet::Type::BYTE_ARRAY && (!logical || logical->is_none());
            break;
        case StorageTypeId::Time:
            if (col->physical_type() == ::parquet::Type::INT64 && logical && logical->is_time()) {
                const auto &time = static_cast<const ::parquet::TimeLogicalType &>(*logical);
                type = time.time_unit() == ::parquet::LogicalType::TimeUnit::MICROS && !time.is_adjusted_to_utc();
            }
            break;
        case StorageTypeId::Uuid:
            type = col->physical_type() == ::parquet::Type::FIXED_LEN_BYTE_ARRAY && col->type_length() == 16 &&
                logical && logical->is_UUID();
            break;
        case StorageTypeId::Float:
            type = col->physical_type() == ::parquet::Type::FLOAT && (!logical || logical->is_none());
            break;
        case StorageTypeId::Double:
            type = col->physical_type() == ::parquet::Type::DOUBLE && (!logical || logical->is_none());
            break;
        case StorageTypeId::Timestamp:
        case StorageTypeId::TimestampTz:
            if (col->physical_type() == ::parquet::Type::INT64 && logical && logical->is_timestamp()) {
                const auto &timestamp = static_cast<const ::parquet::TimestampLogicalType &>(*logical);
                type = timestamp.time_unit() == ::parquet::LogicalType::TimeUnit::MICROS &&
                    timestamp.is_adjusted_to_utc() == (field.type.kind == StorageTypeId::TimestampTz);
            }
            break;
        case StorageTypeId::Decimal:
            if (logical && logical->is_decimal()) {
                const auto &decimal = static_cast<const ::parquet::DecimalLogicalType &>(*logical);
                type = decimal.precision() == static_cast<int>(field.type.precision) &&
                       decimal.scale() == static_cast<int>(field.type.scale) &&
                       (col->physical_type() == ::parquet::Type::INT32 ||
                        col->physical_type() == ::parquet::Type::INT64 ||
                        col->physical_type() == ::parquet::Type::FIXED_LEN_BYTE_ARRAY ||
                        col->physical_type() == ::parquet::Type::BYTE_ARRAY);
            }
            break;
        default:
            break;
        }
        require(type, "Parquet physical/logical type mismatch");
        int64_t nulls = 0, values = 0, size = 0;
        bool known = true;
        const bool date_column = field.type.kind == StorageTypeId::Date;
        const bool uuid_partition = partition_id == field.id && field.type.kind == StorageTypeId::Uuid;
        const bool time_column = field.type.kind == StorageTypeId::Time;
        const bool int32_partition = partition_id == field.id && field.type.kind == StorageTypeId::Integer;
        const bool bytes_partition = partition_id == field.id &&
            (field.type.kind == StorageTypeId::Varchar || field.type.kind == StorageTypeId::Blob || uuid_partition);
        const bool timestamp_partition = partition_id == field.id &&
            (field.type.kind == StorageTypeId::Timestamp || field.type.kind == StorageTypeId::TimestampTz);
        const bool float_partition = partition_id == field.id &&
            (field.type.kind == StorageTypeId::Float || field.type.kind == StorageTypeId::Double);
        std::optional<std::string> bytes_value;
        std::optional<ice::Literal> float_value;
        const bool boolean_partition = partition_id == field.id && field.type.kind == StorageTypeId::Boolean;
        const bool decimal_partition = partition_id == field.id && field.type.kind == StorageTypeId::Decimal;
        bool complete_bounds = extended_time || adapted_integer || field.type.kind == StorageTypeId::BigInt || date_column || int32_partition ||
            boolean_partition || decimal_partition || timestamp_partition || time_column;
        const auto literal = [&](ice::int128_t value) {
            if (date_column) return ice::Literal::Date(static_cast<int32_t>(value));
            if (int32_partition) return ice::Literal::Int(static_cast<int32_t>(value));
            if (time_column) return ice::Literal::Time(static_cast<int64_t>(value));
            if (boolean_partition) return ice::Literal::Boolean(value != 0);
            if (decimal_partition) return ice::Literal::Decimal(value, field.type.precision, field.type.scale);
            if (timestamp_partition) return field.type.kind == StorageTypeId::Timestamp
                ? ice::Literal::Timestamp(static_cast<int64_t>(value))
                : ice::Literal::TimestampTz(static_cast<int64_t>(value));
            return ice::Literal::Long(static_cast<int64_t>(value));
        };
        std::optional<ice::int128_t> lower, upper;
        for (int g = 0; g < md->num_row_groups(); ++g) {
            auto row_group = md->RowGroup(g);
            auto chunk = row_group->ColumnChunk(i);
            values += chunk->num_values();
            size += chunk->total_compressed_size();
            auto stats = chunk->statistics();
            if(field.id==partition_id && row_group->num_rows()>0)
                require(chunk->num_values()==row_group->num_rows() && stats && stats->HasNullCount() &&
                        stats->null_count()>=0 && stats->null_count()<=row_group->num_rows(),
                        "partition row group lacks complete value counts");
            if (row_group->num_rows() > 0) {
                if (!stats || !stats->HasNullCount())
                    known = false;
                else
                    nulls += stats->null_count();
            }
            if (row_group->num_rows() == 0 ||
                (stats && stats->HasNullCount() && stats->null_count() == row_group->num_rows()))
                continue;
            if (float_partition) {
                auto value = field.type.kind == StorageTypeId::Float
                    ? float_partition_value<float>(*chunk) : float_partition_value<double>(*chunk);
                require(!float_value || *float_value == value, "partition file must contain one floating-point identity value");
                float_value = std::move(value);
                continue;
            }
            if (bytes_partition) {
                require(stats && stats->HasMinMax() && stats->is_min_value_exact().value_or(false) &&
                        stats->is_max_value_exact().value_or(false),
                        "byte partition file lacks exact Parquet bounds");
                if (uuid_partition) {
                    const auto &bounds = static_cast<const ::parquet::FLBAStatistics &>(*stats);
                    const std::string minimum(reinterpret_cast<const char *>(bounds.min().ptr), 16);
                    const std::string maximum(reinterpret_cast<const char *>(bounds.max().ptr), 16);
                    require(minimum == maximum && (!bytes_value || *bytes_value == minimum),
                            "partition file must contain one UUID identity value");
                    bytes_value = minimum;
                    continue;
                }
                const auto &bounds = static_cast<const ::parquet::ByteArrayStatistics &>(*stats);
                const auto bytes = [](const ::parquet::ByteArray &v) {
                    return v.len ? std::string_view(reinterpret_cast<const char *>(v.ptr), v.len) : std::string_view{};
                };
                const auto minimum = bytes(bounds.min());
                require(minimum == bytes(bounds.max()) && (!bytes_value || *bytes_value == minimum),
                        "partition file must contain one byte sequence");
                if (!bytes_value) bytes_value.emplace(minimum);
                continue;
            }
            if (!complete_bounds)
                continue;
            if (!stats || !stats->HasMinMax()) {
                complete_bounds = false;
                continue;
            }
            ice::int128_t min_value, max_value;
            if (decimal_partition || (adapted_integer && field.type.kind == StorageTypeId::Decimal)) {
                std::tie(min_value, max_value) = decimal_bounds(*stats, *col);
                require(ice::Decimal(min_value).FitsInPrecision(field.type.precision) &&
                        ice::Decimal(max_value).FitsInPrecision(field.type.precision),
                        "DECIMAL partition bounds exceed declared precision");
            } else if (boolean_partition) {
                const auto &boolean = static_cast<const ::parquet::BoolStatistics &>(*stats);
                min_value = boolean.min();
                max_value = boolean.max();
            } else if (date_column || int32_partition || (adapted_integer && field.type.kind == StorageTypeId::Integer)) {
                const auto &integer = static_cast<const ::parquet::Int32Statistics &>(*stats);
                min_value = integer.min();
                max_value = integer.max();
            } else {
                const auto &integer = static_cast<const ::parquet::Int64Statistics &>(*stats);
                min_value = integer.min();
                max_value = integer.max();
            }
            if (extended_time)
                require(min_value >= 0 && max_value <= 86400000000LL, "managed TIME microseconds exceed [00:00,24:00]");
            if (time_column)
                require(min_value >= 0 && max_value < 86400000000LL, "Iceberg TIME requires a value within [00:00,24:00)");
            // Non-partition DATE metrics are optional. Never publish a partial
            // range if a row group includes a DuckDB infinity sentinel.
            if (min_value > max_value || (date_column && field.id != partition_id &&
                    (min_value <= -INT32_MAX || max_value >= INT32_MAX))) {
                complete_bounds = false;
                continue;
            }
            lower = lower ? std::min(*lower, min_value) : min_value;
            upper = upper ? std::max(*upper, max_value) : max_value;
        }
        if (adapted_integer && (nulls != md->num_rows() || !known)) {
            require(known && complete_bounds && lower && upper,
                    "managed integer column lacks complete range evidence");
            ice::int128_t minimum = 0, maximum = 0;
            switch (logical_field.type.kind) {
            case LogicalTypeId::TinyInt: minimum = INT8_MIN; maximum = INT8_MAX; break;
            case LogicalTypeId::SmallInt: minimum = INT16_MIN; maximum = INT16_MAX; break;
            case LogicalTypeId::UTinyInt: maximum = UINT8_MAX; break;
            case LogicalTypeId::USmallInt: maximum = UINT16_MAX; break;
            case LogicalTypeId::UInteger: maximum = UINT32_MAX; break;
            case LogicalTypeId::UBigInt: maximum = static_cast<ice::int128_t>(UINT64_MAX); break;
            default: throw std::logic_error("unknown managed integer range");
            }
            require(*lower >= minimum && *upper <= maximum,
                    "managed integer values exceed their logical type");
        }
        require(field.nullable || (known && nulls == 0),
                "required target contains NULL or lacks null evidence");
        if ((time_column || extended_time) && (nulls != md->num_rows() || !known))
            require(complete_bounds && lower && upper, "TIME column lacks valid range statistics");
        if (partition_id && field.id == partition_id) {
            require(known, "partition file lacks NULL evidence");
            if (nulls == md->num_rows()) {
                add_partition_value(partition_by_day
                    ? ice::Literal::Null(ice_storage_type({StorageTypeId::Date}))
                    : ice::Literal::Null(ice_storage_type(field.type)));
            } else if (bytes_partition) {
                require(nulls == 0 && bytes_value.has_value(), "partition file must contain one byte sequence");
                if (uuid_partition) {
                    const auto bytes = std::span<const uint8_t>(
                        reinterpret_cast<const uint8_t *>(bytes_value->data()), bytes_value->size());
                    add_partition_value(ice::Literal::UUID(take(ice::Uuid::FromBytes(bytes))));
                } else {
                    add_partition_value(field.type.kind == StorageTypeId::Blob
                        ? ice::Literal::Binary(std::vector<uint8_t>(bytes_value->begin(), bytes_value->end()))
                        : ice::Literal::String(std::move(*bytes_value)));
                }
            } else if (float_partition) {
                require(nulls == 0 && float_value.has_value(), "partition file must contain one floating-point identity value");
                file->nan_value_counts[field.id] = float_value->IsNaN() ? md->num_rows() : 0;
                add_partition_value(std::move(*float_value));
            } else if (partition_by_day) {
                require(nulls == 0 && complete_bounds && lower && upper &&
                        *lower > -INT64_MAX && *upper < INT64_MAX,
                        "day partition file lacks finite timestamp bounds or contains NULL");
                const auto day = iceberg_day(static_cast<int64_t>(*lower));
                require(day == iceberg_day(static_cast<int64_t>(*upper)),
                        "day partition file spans multiple days");
                add_partition_value(ice::Literal::Date(day));
            } else {
                require(nulls == 0 && complete_bounds && lower && upper && *lower == *upper,
                        "partition file must contain one identity value");
                require(!date_column || (*lower > -INT32_MAX && *upper < INT32_MAX),
                        "DATE partition requires a finite date");
                require(!timestamp_partition || (*lower > -INT64_MAX && *upper < INT64_MAX),
                        "Iceberg timestamp partition requires a finite timestamp");
                add_partition_value(literal(*lower));
            }
        }
        file->value_counts[field.id] = values;
        file->column_sizes[field.id] = size;
        if (known)
            file->null_value_counts[field.id] = nulls;
        if (complete_bounds && lower && upper) {
            file->lower_bounds[field.id] = take(literal(*lower).Serialize());
            file->upper_bounds[field.id] = take(literal(*upper).Serialize());
        }
    }
    for (auto &value : partition_values) {
        require(value.has_value(), "partition field lacks footer evidence");
        file->partition.AddValue(std::move(*value));
    }
    return file;
}
// Only independent file reads run here. Catalog ownership/state stays on the
// serialized service thread, and native TaskGroup drains all accepted work.
class ValidationExecutor final : public ice::Executor {
    std::shared_ptr<arrow::internal::ThreadPool> pool_;
public:
    ValidationExecutor() {
        auto pool=arrow::internal::ThreadPool::Make(2);
        if(!pool.ok())throw MetadataError(MetadataErrorCode::IO,pool.status().ToString());
        pool_=std::move(*pool);
    }
    ice::Status Submit(ice::ExecutorTask task) override {
        auto status=pool_->Spawn([task=std::move(task)]() mutable {std::move(task)();});
        if(!status.ok())return ice::IOError(status.ToString());
        return {};
    }
};
inline ValidatedFileSet validate_remote_files(const std::vector<MetadataFile> &files,
    const LogicalSchema &schema,const ice::PartitionSpec &spec,const std::shared_ptr<Warehouse> &warehouse,
    const PositionDeleteInputs *delete_inputs = nullptr, const StorageSchema *storage_schema = nullptr) {
    ValidatedFileSet result;
    result.files.resize(files.size());result.identities.resize(files.size());
    const auto flag=lemo::get_environment("LEMO_METADATA_PARALLEL_VALIDATION_ENABLED");
    const bool parallel=files.size()>1 && (!flag || std::string_view(flag)!="0");
    std::unique_ptr<ValidationExecutor> executor;
    ice::TaskGroup group;
    if(parallel) {executor=std::make_unique<ValidationExecutor>();group.SetExecutor(std::ref(*executor));}
    for(size_t i=0;i<files.size();++i)group.Submit([&,i]() -> ice::Status {
        try {
            auto reader=warehouse->independent_reader();
            result.files[i]=validate_parquet({},files[i],schema,spec,reader,&result.identities[i],delete_inputs,storage_schema);
            result.files[i]->file_path=files[i].path;
            return {};
        } catch(const std::exception &error) {return ice::IOError(error.what());}
        catch(...) {return ice::IOError("unexpected file validation failure");}
    });
    take(std::move(group).Run());
    return result;
}
template<class Context>
std::function<void()> observation_check(Context *context) {
    return [context] {
        if (context->IsCancelled())
            throw RpcStatusError({grpc::StatusCode::CANCELLED, "metadata observation cancelled"});
    };
}
inline RpcStatusError rpc_error(const MetadataError &error) {
    grpc::StatusCode code=grpc::StatusCode::FAILED_PRECONDITION;
    switch(error.code) {
    case MetadataErrorCode::Validation:code=grpc::StatusCode::INVALID_ARGUMENT;break;
    case MetadataErrorCode::Conflict:code=grpc::StatusCode::ALREADY_EXISTS;break;
    case MetadataErrorCode::NotFound:code=grpc::StatusCode::NOT_FOUND;break;
    case MetadataErrorCode::IO:code=grpc::StatusCode::DATA_LOSS;break;
    case MetadataErrorCode::Unsupported:code=grpc::StatusCode::UNIMPLEMENTED;break;
    case MetadataErrorCode::PermissionDenied:code=grpc::StatusCode::PERMISSION_DENIED;break;
    default:break;
    }
    return RpcStatusError({code,error.what()});
}
template<class Action> void checked(Action action) {
    try {return action();}
    catch(const MetadataError &error){throw rpc_error(error);}
    catch(const CatalogStorageError &error){throw RpcStatusError({grpc::StatusCode::DATA_LOSS,error.what()});}
    catch(const fs::filesystem_error &error){throw RpcStatusError({grpc::StatusCode::DATA_LOSS,error.what()});}
    catch(const std::out_of_range &error){throw RpcStatusError({grpc::StatusCode::NOT_FOUND,error.what()});}
}
struct Command {
    std::string action, operation, name, ns, connector, root, transaction_id, management_action, expected_id;
    MetadataTable table;
    MetadataProperties properties;
    int64_t revision=0;
    std::optional<MetadataIntegerEquality> equality;
    LogicalSchema schema;
    MetadataWrite write;
    std::vector<MetadataFile> files;
    std::string worker, previous_worker;
    bool attempt_closed = false;
    bool partition_attempt = false;
    bool snapshot_only = false;
};
inline void validate_command(const Command &call) {
    auto valid_text=[](const std::string &value,size_t maximum=1048576) {
        require(value.size()<=maximum && value.find('\0')==std::string::npos,"invalid metadata text");
    };
    for (const auto *value:{&call.operation,&call.name,&call.ns,&call.connector,&call.root,&call.transaction_id})
        valid_text(*value,16384);
    for (const auto *value:{&call.write.operation,&call.write.query,&call.write.table_id,&call.write.base_metadata})
        valid_text(*value);
    for (const auto &file : call.write.rewrite_files) {
        valid_text(file, 4096);
        require(!file.empty(), "empty rewrite file path");
    }
    require(call.properties.size()<=1000,"too many metadata properties");
    for (const auto &[key,value]:call.properties) {
        valid_text(key,128);valid_text(value,16384);
        require(!key.empty() && key!="exists" && key!="location","invalid metadata property key");
    }
    if (call.action=="create" || !call.write.schema.empty()) {
        const auto &schema = call.action == "create" ? call.schema : call.write.schema;
        require(schema.size() <= 1000, "metadata schema too wide");
        validate_schema(schema);
    }
    for (const auto &file:call.files) {
        valid_text(file.query);valid_text(file.path);valid_text(file.sha256);
    }
}
} // namespace lemo::metadata::service_algorithms
