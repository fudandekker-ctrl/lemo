#include "lemo/common/iceberg_day.hpp"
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

namespace lemo::metadata {
namespace fs = std::filesystem;
namespace ice = iceberg;
namespace {
void require(bool ok, const std::string &message) {
    if (!ok)
        throw std::runtime_error(message);
}
MetadataError convert(const ice::Error &e) {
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
template <class T> T take(ice::Result<T> r) {
    if (!r)
        throw convert(r.error());
    return std::move(*r);
}
void take(ice::Status r) {
    if (!r)
        throw convert(r.error());
}
void end(std::istream &in) {
    in >> std::ws;
    require(in.eof(), "trailing protocol data");
}
void identifier(const std::string &s) {
    require(!s.empty() && s.size() <= 128 &&
                s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") ==
                    s.npos,
            "invalid identifier");
}
bool valid_pg_receipt_operation(const std::string &operation) {
    return operation.size() == 75 && operation.rfind("pg-receipt-", 0) == 0 &&
        operation.find_first_not_of("0123456789abcdef", 11) == std::string::npos;
}
void sync_file(const fs::path &path) {
    int fd = open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    require(fd >= 0, "open for durability failed");
    int result = fsync(fd);
    close(fd);
    require(result == 0, "file durability failed");
}
void sync_dir(const fs::path &path) {
    int fd = open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    require(fd >= 0, "open directory for durability failed");
    int result = fsync(fd);
    close(fd);
    require(result == 0, "directory durability failed");
}
void durable_directories(const fs::path &directory, const fs::path &root) {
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
std::optional<SealSummary> seal_summary(std::string_view record) {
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
std::vector<MetadataFile> decode_seal(std::string_view selected) {
    std::istringstream in{std::string(selected)};
    auto files = metadata_files(in);
    end(in);
    return files;
}
uint64_t selected_row_count(const std::vector<MetadataFile> &files) {
    uint64_t rows = 0;
    for (const auto &file : files) {
        require(file.rows <= UINT64_MAX - rows, "write receipt row count overflow");
        rows += file.rows;
    }
    return rows;
}
fs::path seal_log_path(const fs::path &root, std::string_view payload) {
    return root / "sealed-writes" / (fingerprint_bytes(payload).sha256 + ".txt");
}
std::string read_seal_log(const fs::path &path, const std::optional<SealSummary> &summary) {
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
ice::TableIdentifier table_identifier(const MetadataTable &t) {
    identifier(t.catalog);
    identifier(t.ns);
    identifier(t.name);
    return {{{t.ns}}, t.name};
}
std::shared_ptr<ice::PrimitiveType> ice_type(const DataType &t) {
    switch (t.kind) {
    case TypeKind::BigInt:
        return ice::int64();
    case TypeKind::Integer:
        return ice::int32();
    case TypeKind::Boolean:
        return ice::boolean();
    case TypeKind::Varchar:
        return ice::string();
    case TypeKind::Date:
        return ice::date();
    case TypeKind::Float:
        return ice::float32();
    case TypeKind::Double:
        return ice::float64();
    case TypeKind::Blob:
        return ice::binary();
    case TypeKind::Timestamp:
        return ice::timestamp();
    case TypeKind::TimestampTz:
        return ice::timestamp_tz();
    case TypeKind::Time:
        return ice::time();
    case TypeKind::Uuid:
        return ice::uuid();
    case TypeKind::Decimal:
        return ice::decimal(t.precision, t.scale);
    default:
        throw MetadataError(MetadataErrorCode::Unsupported, "type not supported by the Iceberg SQL bridge");
    }
}
std::shared_ptr<ice::Schema> ice_schema(const Schema &schema) {
    std::vector<ice::SchemaField> fields;
    for (const auto &f : schema)
        fields.emplace_back(f.id, f.name, ice_type(f.type), f.nullable);
    return std::make_shared<ice::Schema>(std::move(fields), 0);
}
// All Iceberg-created objects pass through this gate. Automatic deletion is
// denied; explicit reclaim below requires a durable abort and matching receipt.
class MetadataPhase {
public:
    MetadataPhase(const char *phase,const std::string &operation = {}, const std::string &object_uri = {})
        : phase_(phase),operation_(operation),object_uri_(object_uri),started_(std::chrono::steady_clock::now()) {}
    ~MetadataPhase() {
        if(!lemo::get_environment("LEMO_METADATA_IO_TRACE_ENABLED"))return;
        try {
            LogRecord record("metadata","iceberg","INFO","metadata_phase");
            record.field("phase",phase_).field("operation_id",operation_).field("object_uri",object_uri_).field("duration_ns",static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now()-started_).count()));
            emit_log(std::cout,std::move(record));
        } catch(...) {} // Observation must never replace a result or cleanup.
    }
private:
    const char *phase_;std::string operation_,object_uri_;std::chrono::steady_clock::time_point started_;
};
int manifest_rewrite_threshold() {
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

ice::Result<ManifestRewritePlan> manifest_rewrite_plan(const ice::TableMetadata &metadata,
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

class OwnedIO final : public ice::FileIO {
  public:
    OwnedIO(fs::path root, std::shared_ptr<Warehouse> warehouse, std::shared_ptr<SqliteStore> store, std::optional<CommitContext> ctx = {})
        : root_(std::move(root)), warehouse_(std::move(warehouse)), store_(std::move(store)), ctx_(std::move(ctx)),
          base_(ice::arrow::ArrowFileSystemFileIO::MakeLocalFileIO()) {}
    std::function<void(const std::string &)> before_publication;
    void checked(const std::string &name) { warehouse_->check(name); }
    void reuse_verified_input(const std::string &uri, const fs::path &path) {
        std::lock_guard lock(inputs_mutex_);
        inputs_.insert_or_assign(uri,path);
    }
    class Input final : public ice::InputFile {
        std::string location_;
        std::unique_ptr<ice::InputFile> local_;
      public:
        Input(std::string location, std::unique_ptr<ice::InputFile> local)
            : location_(std::move(location)), local_(std::move(local)) {}
        std::string_view location() const override { return location_; }
        ice::Result<int64_t> Size() const override { return local_->Size(); }
        ice::Result<std::unique_ptr<ice::SeekableInputStream>> Open() override { return local_->Open(); }
    };
    ice::Result<std::unique_ptr<ice::InputFile>> NewInputFile(std::string name) override {
        try {
            checked(name);
            MetadataPhase phase("input_file",ctx_?ctx_->operation_id:std::string{},name);
            std::lock_guard lock(inputs_mutex_);
            const auto reuse=lemo::get_environment("LEMO_METADATA_IO_REUSE_ENABLED");
            const bool enabled=!reuse || std::string_view(reuse)!="0";
            auto found=inputs_.find(name);
            const auto path=enabled && found!=inputs_.end()?found->second:warehouse_->read(name);
            if(enabled)inputs_.insert_or_assign(name,path);
            auto local = take(base_->NewInputFile(path.string()));
            return std::unique_ptr<ice::InputFile>(new Input(std::move(name), std::move(local)));
        } catch (const std::exception &e) {
            return ice::IOError(e.what());
        }
    }
    ice::Result<std::unique_ptr<ice::InputFile>> NewInputFile(std::string name, size_t length) override {
        (void)length;
        return NewInputFile(std::move(name));
    }
    class Stream final : public ice::PositionOutputStream {
        std::unique_ptr<ice::PositionOutputStream> base_;
        OwnedIO &io_;
        std::string path_;
        bool done_ = false;

      public:
        Stream(std::unique_ptr<ice::PositionOutputStream> base, OwnedIO &io, std::string path)
            : base_(std::move(base)), io_(io), path_(std::move(path)) {}
        ice::Result<int64_t> Position() const override { return base_->Position(); }
        ice::Status Write(std::span<const std::byte> b) override { return base_->Write(b); }
        ice::Status Flush() override { return base_->Flush(); }
        ice::Status Close() override {
            if (done_)
                return {};
            ICEBERG_RETURN_UNEXPECTED(base_->Close());
            try {
                const auto local = io_.warehouse_->stage(path_);
                sync_file(local);
                sync_dir(local.parent_path());
                auto f = fingerprint_local_file(local);
                if (io_.warehouse_->remote()) io_.warehouse_->publish(path_, local);
                take(io_.store_->acknowledge_object(*io_.ctx_, path_, f.bytes, f.sha256));
                {std::lock_guard lock(io_.inputs_mutex_);io_.inputs_.insert_or_assign(path_,local);}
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
                durable_directories(local.parent_path(), io_.root_);
                auto output = take(io_.base_->NewOutputFile(local.string()));
                auto stream = take(output->Create());
                return std::unique_ptr<ice::PositionOutputStream>(new Stream(std::move(stream), io_, path_));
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
    std::map<std::string,fs::path> inputs_;
};
// This checks the native immutable layout at both the pinned base and live head.
// Expose the fixed library's history validators for an unchanged write,
// which does not apply a SnapshotUpdate.
struct PartitionOverwriteHistory : ice::MergingSnapshotUpdate {
    using ice::MergingSnapshotUpdate::ValidateAddedDataFiles;
    using ice::MergingSnapshotUpdate::ValidateDeletedDataFiles;
    using ice::MergingSnapshotUpdate::ValidateNoNewDeleteFiles;
};
std::optional<int64_t> file_partition_value(const ice::DataFile &file) {
    const auto values = file.partition.values();
    const auto *key = values.size() == 1 ? std::get_if<int64_t>(&values.front().value()) : nullptr;
    return key ? std::optional<int64_t>(*key) : std::nullopt;
}
bool identity_partition_type(TypeKind kind) {
    return kind == TypeKind::BigInt || kind == TypeKind::Integer || kind == TypeKind::Date ||
        kind == TypeKind::Varchar || kind == TypeKind::Boolean || kind == TypeKind::Decimal ||
        kind == TypeKind::Timestamp || kind == TypeKind::TimestampTz || kind == TypeKind::Blob ||
        kind == TypeKind::Float || kind == TypeKind::Double || kind == TypeKind::Time || kind == TypeKind::Uuid;
}
bool rewrite_partition_matches(const ice::DataFile &file, const ice::PartitionSpec &spec,
    const std::optional<int64_t> &partition) {
    if (file.partition_spec_id != spec.spec_id()) return false;
    const auto values = file.partition.values();
    if (spec.fields().empty()) return !partition && values.empty();
    if (partition) return spec.fields().size() == 1 && file_partition_value(file) == partition;
    return values.size() == spec.fields().size();
}
using RewritePartitionValues = std::vector<std::optional<std::string>>;
RewritePartitionValues rewrite_partition_values(const ice::PartitionValues &partition) {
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
bool same_rewrite_partition(const ice::PartitionValues &left, const ice::PartitionValues &right) {
    return rewrite_partition_values(left) == rewrite_partition_values(right);
}
void validate_overwrite_file(const MetadataWrite &write, const ice::DataFile &file) {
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
bool day_partition(const ice::PartitionSpec &spec) {
    const auto fields = spec.fields();
    return fields.size() == 1 && fields.front().transform()->transform_type() == ice::TransformType::kDay;
}
uint32_t partition_source(const ice::PartitionSpec &spec, const Schema &schema) {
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
                      (source->type.kind == TypeKind::Timestamp || source->type.kind == TypeKind::TimestampTz)) ||
                     (transform == ice::TransformType::kIdentity && identity_partition_type(source->type.kind))),
                "unsupported managed partition transform or source type");
    }
    return static_cast<uint32_t>(fields.front().source_id());
}
bool bigint_partition(uint32_t source, const Schema &schema) {
    return std::any_of(schema.begin(), schema.end(), [&](const auto &field) {
        return field.id == source && field.type.kind == TypeKind::BigInt;
    });
}
std::pair<int64_t, int64_t> overwrite_day_bounds(int32_t day) {
    constexpr int64_t micros_per_day = 86400000000;
    const auto start = static_cast<__int128>(day) * micros_per_day;
    const auto end = start + micros_per_day;
    require(start > std::numeric_limits<int64_t>::min() && end < std::numeric_limits<int64_t>::max(),
        "overwrite DATE is outside the finite timestamp day range");
    return {static_cast<int64_t>(start), static_cast<int64_t>(end)};
}
std::vector<ice::Literal> typed_overwrite_literals(const MetadataWrite &write, bool by_day) {
    auto scope = *write.overwrite_values;
    normalize_overwrite_values(scope);
    const auto field = std::find_if(write.schema.begin(), write.schema.end(),
        [&](const auto &column) { return column.id == scope.source_id; });
    require(field != write.schema.end() && identity_partition_type(field->type.kind),
        "typed overwrite source is not a supported partition field");
    auto type = ice_type(by_day ? DataType{TypeKind::Date} : field->type);
    std::vector<ice::Literal> result;
    for (const auto &bytes : scope.values) {
        if (!bytes) { result.push_back(ice::Literal::Null(type)); continue; }
        auto value = take(ice::Literal::Deserialize(
            std::span<const uint8_t>(reinterpret_cast<const uint8_t *>(bytes->data()), bytes->size()), type));
        if (by_day) (void)overwrite_day_bounds(std::get<int32_t>(value.value()));
        if (field->type.kind == TypeKind::Time) {
            const auto micros = std::get<int64_t>(value.value());
            require(micros >= 0 && micros < 86400000000LL, "overwrite TIME outside a day");
        }
        if (field->type.kind == TypeKind::Decimal) {
            ice::int128_t limit = 1;
            for (uint32_t i = 0; i < field->type.precision; ++i) limit *= 10;
            const auto unscaled = std::get<ice::Decimal>(value.value()).value();
            require(unscaled > -limit && unscaled < limit, "overwrite DECIMAL exceeds its precision");
        }
        if (field->type.kind == TypeKind::Float)
            value = ice::Literal::Float(float_from_bits<float>(iceberg_float_bits(std::get<float>(value.value()))));
        if (field->type.kind == TypeKind::Double)
            value = ice::Literal::Double(float_from_bits<double>(iceberg_float_bits(std::get<double>(value.value()))));
        const auto canonical = take(value.Serialize());
        require(std::string(canonical.begin(), canonical.end()) == *bytes,
            "overwrite partition value is not a canonical Iceberg literal");
        result.push_back(std::move(value));
    }
    return result;
}
std::shared_ptr<ice::Expression> day_overwrite_filter(
    const ColumnField &field, const std::vector<ice::Literal> &days) {
    std::vector<std::shared_ptr<ice::Expression>> filters;
    for (const auto &day : days) {
        if (day.IsNull()) {
            filters.push_back(ice::Expressions::IsNull(field.name));
            continue;
        }
        const auto [start, end] = overwrite_day_bounds(std::get<int32_t>(day.value()));
        const auto timestamp = [&](int64_t micros) {
            return field.type.kind == TypeKind::TimestampTz ? ice::Literal::TimestampTz(micros)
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
std::pair<ice::int128_t, ice::int128_t> decimal_bounds(const ::parquet::Statistics &stats,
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
ice::Literal float_partition_value(const ::parquet::ColumnChunkMetaData &chunk) {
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

const ice::DataFile &validate_position_delete_rows(::parquet::ParquetFileReader &reader,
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

std::shared_ptr<ice::DataFile> validate_parquet(const fs::path &path, const MetadataFile &f,
                                                const Schema &schema, const ice::PartitionSpec &spec,
                                                const std::shared_ptr<Warehouse> &warehouse = {},
                                                std::string *validated_identity = nullptr,
                                                const PositionDeleteInputs *delete_inputs = nullptr) {
    if (f.position_delete) {
        require(delete_inputs && f.bytes <= INT64_MAX, "position delete requires a pinned input inventory");
        const bool remote = warehouse && warehouse->remote();
        const auto identity = remote ? warehouse->inspect(f.path).token : std::string{};
        const auto local_path = remote ? warehouse->read(f.path, f.bytes) : path;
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
    for (size_t i = 0; i < schema.size(); ++i) {
        const auto &field = schema[i];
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
        case TypeKind::BigInt:
            type = col->physical_type() == ::parquet::Type::INT64 && plain_int(64);
            break;
        case TypeKind::Integer:
            type = col->physical_type() == ::parquet::Type::INT32 && plain_int(32);
            break;
        case TypeKind::Date:
            type = col->physical_type() == ::parquet::Type::INT32 && logical && logical->is_date();
            break;
        case TypeKind::Boolean:
            type = col->physical_type() == ::parquet::Type::BOOLEAN;
            break;
        case TypeKind::Varchar:
            type = col->physical_type() == ::parquet::Type::BYTE_ARRAY && logical && logical->is_string();
            break;
        case TypeKind::Blob:
            type = col->physical_type() == ::parquet::Type::BYTE_ARRAY && (!logical || logical->is_none());
            break;
        case TypeKind::Time:
            if (col->physical_type() == ::parquet::Type::INT64 && logical && logical->is_time()) {
                const auto &time = static_cast<const ::parquet::TimeLogicalType &>(*logical);
                type = time.time_unit() == ::parquet::LogicalType::TimeUnit::MICROS && !time.is_adjusted_to_utc();
            }
            break;
        case TypeKind::Uuid:
            type = col->physical_type() == ::parquet::Type::FIXED_LEN_BYTE_ARRAY && col->type_length() == 16 &&
                logical && logical->is_UUID();
            break;
        case TypeKind::Float:
            type = col->physical_type() == ::parquet::Type::FLOAT && (!logical || logical->is_none());
            break;
        case TypeKind::Double:
            type = col->physical_type() == ::parquet::Type::DOUBLE && (!logical || logical->is_none());
            break;
        case TypeKind::Timestamp:
        case TypeKind::TimestampTz:
            if (col->physical_type() == ::parquet::Type::INT64 && logical && logical->is_timestamp()) {
                const auto &timestamp = static_cast<const ::parquet::TimestampLogicalType &>(*logical);
                type = timestamp.time_unit() == ::parquet::LogicalType::TimeUnit::MICROS &&
                    timestamp.is_adjusted_to_utc() == (field.type.kind == TypeKind::TimestampTz);
            }
            break;
        case TypeKind::Decimal:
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
        const bool date_partition = partition_id == field.id && field.type.kind == TypeKind::Date;
        const bool uuid_partition = partition_id == field.id && field.type.kind == TypeKind::Uuid;
        const bool time_column = field.type.kind == TypeKind::Time;
        const bool int32_partition = partition_id == field.id && field.type.kind == TypeKind::Integer;
        const bool bytes_partition = partition_id == field.id &&
            (field.type.kind == TypeKind::Varchar || field.type.kind == TypeKind::Blob || uuid_partition);
        const bool timestamp_partition = partition_id == field.id &&
            (field.type.kind == TypeKind::Timestamp || field.type.kind == TypeKind::TimestampTz);
        const bool float_partition = partition_id == field.id &&
            (field.type.kind == TypeKind::Float || field.type.kind == TypeKind::Double);
        std::optional<std::string> bytes_value;
        std::optional<ice::Literal> float_value;
        const bool boolean_partition = partition_id == field.id && field.type.kind == TypeKind::Boolean;
        const bool decimal_partition = partition_id == field.id && field.type.kind == TypeKind::Decimal;
        bool complete_bounds = field.type.kind == TypeKind::BigInt || date_partition || int32_partition ||
            boolean_partition || decimal_partition || timestamp_partition || time_column;
        const auto literal = [&](ice::int128_t value) {
            if (date_partition) return ice::Literal::Date(static_cast<int32_t>(value));
            if (int32_partition) return ice::Literal::Int(static_cast<int32_t>(value));
            if (time_column) return ice::Literal::Time(static_cast<int64_t>(value));
            if (boolean_partition) return ice::Literal::Boolean(value != 0);
            if (decimal_partition) return ice::Literal::Decimal(value, field.type.precision, field.type.scale);
            if (timestamp_partition) return field.type.kind == TypeKind::Timestamp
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
                auto value = field.type.kind == TypeKind::Float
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
            if (decimal_partition) {
                std::tie(min_value, max_value) = decimal_bounds(*stats, *col);
                require(ice::Decimal(min_value).FitsInPrecision(field.type.precision) &&
                        ice::Decimal(max_value).FitsInPrecision(field.type.precision),
                        "DECIMAL partition bounds exceed declared precision");
            } else if (boolean_partition) {
                const auto &boolean = static_cast<const ::parquet::BoolStatistics &>(*stats);
                min_value = boolean.min();
                max_value = boolean.max();
            } else if (date_partition || int32_partition) {
                const auto &integer = static_cast<const ::parquet::Int32Statistics &>(*stats);
                min_value = integer.min();
                max_value = integer.max();
            } else {
                const auto &integer = static_cast<const ::parquet::Int64Statistics &>(*stats);
                min_value = integer.min();
                max_value = integer.max();
            }
            if (time_column)
                require(min_value >= 0 && max_value < 86400000000LL, "Iceberg TIME requires a value within [00:00,24:00)");
            if (min_value > max_value) {
                complete_bounds = false;
                continue;
            }
            lower = lower ? std::min(*lower, min_value) : min_value;
            upper = upper ? std::max(*upper, max_value) : max_value;
        }
        require(field.nullable || (known && nulls == 0),
                "required target contains NULL or lacks null evidence");
        if (time_column && (nulls != md->num_rows() || !known))
            require(complete_bounds && lower && upper, "TIME column lacks valid range statistics");
        if (partition_id && field.id == partition_id) {
            require(known, "partition file lacks NULL evidence");
            if (nulls == md->num_rows()) {
                add_partition_value(partition_by_day
                    ? ice::Literal::Null(ice_type({TypeKind::Date}))
                    : ice::Literal::Null(ice_type(field.type)));
            } else if (bytes_partition) {
                require(nulls == 0 && bytes_value.has_value(), "partition file must contain one byte sequence");
                if (uuid_partition) {
                    const auto bytes = std::span<const uint8_t>(
                        reinterpret_cast<const uint8_t *>(bytes_value->data()), bytes_value->size());
                    add_partition_value(ice::Literal::UUID(take(ice::Uuid::FromBytes(bytes))));
                } else {
                    add_partition_value(field.type.kind == TypeKind::Blob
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
                require(!date_partition || (*lower > -INT32_MAX && *upper < INT32_MAX),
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
ValidatedFileSet validate_remote_files(const std::vector<MetadataFile> &files,
    const Schema &schema,const ice::PartitionSpec &spec,const std::shared_ptr<Warehouse> &warehouse,
    const PositionDeleteInputs *delete_inputs = nullptr) {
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
            result.files[i]=validate_parquet({},files[i],schema,spec,reader,&result.identities[i],delete_inputs);
            result.files[i]->file_path=files[i].path;
            return {};
        } catch(const std::exception &error) {return ice::IOError(error.what());}
        catch(...) {return ice::IOError("unexpected file validation failure");}
    });
    take(std::move(group).Run());
    return result;
}
} // namespace
struct Service::Impl : wire::Metadata::CallbackService {
    NetworkServer *rpc_server=nullptr;
    struct Command {
        std::string action, operation, name, ns, connector, root, transaction_id, management_action, expected_id;
        MetadataTable table;
        MetadataProperties properties;
        int64_t revision=0;
        std::optional<MetadataIntegerEquality> equality;
        Schema schema;
        MetadataWrite write;
        std::vector<MetadataFile> files;
        std::string worker, previous_worker;
        bool attempt_closed = false;
        bool partition_attempt = false;
        bool snapshot_only = false;
    };
    struct Response {
        std::string state="ok";
        MetadataRead read;
        std::vector<MetadataCatalog> catalogs;
        std::vector<MetadataNamespace> namespaces;
        std::vector<MetadataTable> tables;
        MetadataNamespace database;
        MetadataCatalogDescription catalog;
        MetadataTableDescription table;
        bool exists=false;
    };

    fs::path root, database;
    int lock = -1;
    // The directory registry is stable while a table request uses its names.
    // Only catalog/namespace mutations require exclusive access.
    std::shared_mutex catalog_changes;
    std::mutex table_locks_mutex;
    using TableKey = std::tuple<std::string, std::string, std::string>;
    std::map<TableKey, std::weak_ptr<std::shared_mutex>> table_locks;

    using DescriptionKey = std::tuple<std::string, std::string, std::string>;
    std::mutex description_mutex;
    std::map<DescriptionKey, size_t> description_reads;
    struct DescriptionHold {
        Impl &owner;
        DescriptionKey key;
        DescriptionHold(Impl &service, const InternalIcebergProvider::DescriptionRead &read)
            : owner(service), key(read.catalog_id, read.description.table.table_id,
                                  read.description.table.metadata) {
            std::lock_guard guard(owner.description_mutex);
            ++owner.description_reads[key];
        }
        DescriptionHold(const DescriptionHold &) = delete;
        DescriptionHold &operator=(const DescriptionHold &) = delete;
        ~DescriptionHold() {
            std::lock_guard guard(owner.description_mutex);
            auto found = owner.description_reads.find(key);
            if (!--found->second) owner.description_reads.erase(found);
        }
    };
    bool description_held(const std::string &catalog_id, const std::string &table_id,
                          const std::string &metadata = {}) {
        std::lock_guard guard(description_mutex);
        if (!metadata.empty()) return description_reads.contains({catalog_id, table_id, metadata});
        const auto found = description_reads.lower_bound({catalog_id, table_id, {}});
        return found != description_reads.end() && std::get<0>(found->first) == catalog_id &&
            std::get<1>(found->first) == table_id;
    }

    std::shared_ptr<std::shared_mutex> table_lock(const MetadataTable &table) {
        std::lock_guard guard(table_locks_mutex);
        std::erase_if(table_locks, [](const auto &entry) { return entry.second.expired(); });
        auto &entry = table_locks[{table.catalog, table.ns, table.name}];
        auto lock = entry.lock();
        if (!lock) {
            lock = std::make_shared<std::shared_mutex>();
            entry = lock;
        }
        return lock;
    }
    std::atomic<bool> maintenance_stopping{false};
    std::mutex maintenance_mutex;
    std::condition_variable maintenance_wake;
    std::thread maintenance_thread;
    std::unique_ptr<CatalogManager> manager;
    std::shared_ptr<SqliteStore> receipt_reader;
    std::shared_ptr<Warehouse> warehouse, maintenance_warehouse;
    std::unique_ptr<InternalIcebergProvider> provider;
    std::unique_ptr<CatalogRouter> router;
    std::function<void(bool)> publication_observer;
    std::function<void(const std::string &)> description_observer;
    const int rewrite_threshold = manifest_rewrite_threshold();
    explicit Impl(fs::path p, std::function<void(bool)> observer,
                  std::function<void(const std::string &)> read_observer, std::string hudi_bridge)
        : root(fs::absolute(p).lexically_normal()), database(root / "catalog.db"),
          publication_observer(std::move(observer)), description_observer(std::move(read_observer)) {
        fs::create_directories(root);
        root = fs::canonical(root);
        database = root / "catalog.db";
        lock = open((root / "service.lock").c_str(), O_CREAT | O_RDWR | O_NOFOLLOW | O_CLOEXEC, 0600);
        require(lock >= 0 && flock(lock, LOCK_EX | LOCK_NB) == 0, "metadata service already active");
        // Refuse legacy authority before any execution or cleanup.
        // Opening an empty SQLite file during a failed first boot does not
        // establish a local catalog authority. Permit correcting configuration.
        const bool existing_catalog = fs::exists(database) && fs::file_size(database) != 0;
        sqlite3 *db = nullptr;
        require(sqlite3_open(database.c_str(), &db) == SQLITE_OK, "open metadata database");
        sqlite3_stmt *s = nullptr;
        sqlite3_prepare_v2(db,
                           "SELECT 1 FROM sqlite_master WHERE type='table' AND name IN "
                           "('tables','snapshots','write_intents') LIMIT 1",
                           -1, &s, nullptr);
        bool legacy = sqlite3_step(s) == SQLITE_ROW;
        sqlite3_finalize(s);
        sqlite3_close(db);
        require(!legacy,
                "legacy Catalog database requires explicit migration; retained without execution or cleanup");
        warehouse = std::make_shared<Warehouse>(root, existing_catalog);
        maintenance_warehouse=warehouse->independent_reader(true);
        manager = std::make_unique<CatalogManager>(database);
        auto initialized = std::make_shared<SqliteStore>(database, manager->list().front().id);
        take(initialized->InitializeSchema());
        receipt_reader = std::move(initialized);
        take(receipt_reader->enable_query_only());
        sync_dir(root);
        sync_dir(root.parent_path());
        ice::avro::RegisterAll();
        for(const auto &catalog:manager->list())if(catalog.managed) {
            auto lifecycle=std::make_shared<SqliteStore>(database,catalog.id);
            take(lifecycle->Initialize());
            auto compact=lifecycle->compact_finished_read_pins();
            if(!compact)capture_log([&] {log_stderr("metadata","iceberg","WARN","read_pin_compaction_pending",compact.error().message);});
            try {
                // Read the old records from one connection while upgrading them on another.
                SqliteStore writer(database, catalog.id);
                take(writer.Initialize());
                take(lifecycle->visit_terminal_writes([this, &writer](std::string payload, std::string record) {
                    try {
                        if (record.empty() && !seal_log_exists(seal_log_path(root, payload))) return;
                        std::istringstream request(payload);
                        const auto write = metadata_write(request);
                        end(request);
                        cleanup_seal(write, writer, record);
                    } catch (const std::exception &error) { validation_cleanup_error(error); }
                }));
            } catch(const std::exception &error) {validation_cleanup_error(error);}
        }
        provider = std::make_unique<InternalIcebergProvider>(*manager, root,
            [this](std::shared_ptr<SqliteStore> source) {
                return std::make_shared<OwnedIO>(root, warehouse->independent_reader(), std::move(source));
            }, warehouse->location());
        router = std::make_unique<CatalogRouter>(*provider, root, hudi_bridge.empty()?LEMO_HUDI_BRIDGE:std::move(hudi_bridge));
        maintenance_thread=std::thread([this] {maintenance_loop();});
    }
    ~Impl() {
        maintenance_stopping=true;maintenance_wake.notify_all();
        if(maintenance_thread.joinable())maintenance_thread.join();
        if (lock >= 0)
            close(lock);
    }
    std::shared_ptr<SqliteStore> store(const MetadataTable &t, std::optional<CommitContext> ctx = {}) {
        table_identifier(t);
        const auto catalog_id = manager->get(t.catalog).id;
        auto s = std::make_shared<SqliteStore>(database, catalog_id, std::move(ctx));
        take(s->Initialize());
        s->publication_observer = publication_observer;
        return s;
    }
    std::shared_ptr<ice::sql::SqlCatalog> catalog(const MetadataTable &t, std::shared_ptr<SqliteStore> s,
                                                  std::shared_ptr<ice::FileIO> io) {
        const auto catalog_id = manager->get(t.catalog).id;
        return take(ice::sql::SqlCatalog::Make(
            {.name = t.catalog, .uri = database.string(), .warehouse_location = warehouse->location() + "/" + catalog_id},
            std::move(io), std::move(s)));
    }
    std::shared_ptr<ice::Table> fixed(const MetadataTable &t, const std::string &location,
                                      std::shared_ptr<SqliteStore> s,std::shared_ptr<Warehouse> storage = {}) {
        auto io = std::make_shared<OwnedIO>(root, storage?std::move(storage):warehouse->independent_reader(), s);
        auto md = take(ice::TableMetadataUtil::Read(*io, location));
        return take(ice::Table::Make(table_identifier(t), std::move(md), location, io, catalog(t, s, io)));
    }
    void validation_cleanup_error(const std::exception &error) {
        capture_log([&] {log_stderr("metadata","iceberg","WARN","validation_cleanup_pending",error.what());});
    }
    bool seal_log_exists(const fs::path &path) {
        auto temporary = path;
        temporary += ".tmp";
        return fs::exists(fs::symlink_status(path)) || fs::exists(fs::symlink_status(temporary));
    }
    void save_seal_log(const MetadataWrite &write, const CommitContext &ctx, const std::string &selected) {
        const auto path = seal_log_path(root, ctx.payload);
        if (fs::exists(fs::symlink_status(path))) {
            const auto previous = read_seal_log(path, {});
            if (previous != selected) ValidatedFiles(root, warehouse).remove(write, decode_seal(previous));
        }
        durable_directories(path.parent_path(), root);
        durable_metadata::write(path, selected);
    }
    void cleanup_seal(const MetadataWrite &write, SqliteStore &s, std::string_view record) {
        auto summary = seal_summary(record);
        if (summary && !summary->has_log) return;
        const auto ctx = context(write);
        const auto path = seal_log_path(root, ctx.payload);
        if (summary || record.empty()) {
            // The terminal state already owns the receipt and all Attempt cleanup fences.
            // Removing validation material first makes a missing log safe on another restart.
            if (fs::exists(fs::symlink_status(path)))
                ValidatedFiles(root, warehouse).remove(write, decode_seal(read_seal_log(path, summary)));
            auto temporary = path;
            temporary += ".tmp";
            fs::remove(temporary);
            if (fs::exists(path.parent_path())) durable_metadata::erase(path);
            if (!summary) return;
        } else {
            const auto files = decode_seal(record);
            ValidatedFiles(root, warehouse).remove(write, files);
            summary = SealSummary{fingerprint_bytes(record).sha256, selected_row_count(files), false};
        }
        summary->has_log = false;
        take(s.compact_terminal_seal(ctx, record, summary->encode()));
    }
    void cleanup_seal(const MetadataWrite &write, const std::shared_ptr<SqliteStore> &s) {
        try {
            auto record = take(s->seal_record(context(write)));
            cleanup_seal(write, *s, record ? std::string_view(*record) : std::string_view{});
        } catch (const std::exception &error) { validation_cleanup_error(error); }
    }
    MetadataRead describe(const MetadataTable &t, const std::string &location, const std::string &transaction_id,
                          std::shared_ptr<SqliteStore> s, std::shared_ptr<ice::Table> table = {},
                          std::shared_ptr<Warehouse> storage = {},
                          std::optional<MetadataIntegerEquality> equality = {}, bool snapshot_only = false) {
        if(table)require(table->metadata_file_location()==location,"commit result differs from receipt");
        else table = fixed(t, location, s, std::move(storage));
        auto md = table->metadata();
        require(md->format_version == 2 && md->partition_specs.size() == 1,
                "managed reads require Iceberg v2 with one partition specification");
        const auto public_schema = iceberg_public_schema(*take(table->schema()));
        (void)partition_source(*take(table->spec()),public_schema);
        MetadataRead r;
        r.table = t;
        r.transaction_id = transaction_id;
        r.table_id = take(s->metadata_identity(t.ns, t.name, location));
        r.metadata = location;
        r.revision = take(s->revision_by_id(r.table_id, location));
        r.snapshot = std::max<int64_t>(0, md->current_snapshot_id);
        r.schema_id = md->current_schema_id;
        r.schema = public_schema;
        if (snapshot_only) {
            require(!transaction_id.empty() && !equality && !md->table_uuid.empty(),
                    "snapshot-only read requires a fixed transaction without a file predicate");
            r.pinned_iceberg_uuid = md->table_uuid;
            return r;
        }
        if (!transaction_id.empty() && r.snapshot != 0) {
            MetadataPhase phase("plan_files",transaction_id);
            auto builder = take(table->NewScan());
            builder->UseSnapshot(r.snapshot).Project(take(table->schema()));
            if (equality) {
                const auto snapshot = take(md->SnapshotById(r.snapshot));
                const auto scan_schema = iceberg_public_schema(*take(md->SchemaById(
                    snapshot->schema_id.value_or(ice::Schema::kInitialSchemaId))));
                for (const auto &field : r.schema) {
                    // UseSnapshot binds filters against the snapshot's Schema.
                    // A newly added column may only exist in the current Schema.
                    if (field.id == equality->field_id && field.type.kind == TypeKind::BigInt &&
                        std::find(scan_schema.begin(), scan_schema.end(), field) != scan_schema.end()) {
                        builder->Filter(ice::Expressions::Equal(field.name, ice::Literal::Long(equality->value)));
                        break;
                    }
                }
            }
            auto scan = take(builder->Build());
            for (auto &task : take(scan->PlanFiles())) {
                require(task->delete_files().empty(),
                        "delete files require a scan implementation; refusing direct Parquet read");
                require(task->data_file()->file_format == ice::FileFormatType::kParquet,
                        "only Parquet data supported");
                r.files.push_back(task->data_file()->file_path);
            }
        }
        return r;
    }
    MetadataRead committed_result(const MetadataTable &t,const CommitContext &ctx,
        const std::shared_ptr<SqliteStore> &s,std::shared_ptr<ice::Table> table = {},
        std::shared_ptr<Warehouse> storage = {}) {
        const auto deleted = ctx.payload.starts_with("cow_") || ctx.payload.starts_with("pg_receipt cow_") ?
            take(s->deleted_rows(ctx)) : std::optional<uint64_t>{};
        if(auto saved=take(s->commit_result(ctx))) {std::istringstream in(*saved);auto result=metadata_read(in);end(in);result.deleted_rows=deleted;return result;}
        const auto receipt=take(s->receipt(ctx));require(receipt.has_value(),"missing commit receipt");
        auto result=describe(t,receipt->metadata_location,"",s,std::move(table),std::move(storage));
        std::ostringstream encoded;metadata_read(encoded,result);take(s->save_commit_result(ctx,encoded.str()));result.deleted_rows=deleted;return result;
    }
    CommitContext context(const MetadataWrite &w) {
        std::ostringstream payload;
        metadata_write(payload, w);
        return {w.operation, payload.str(), w.table_id, w.table.ns, w.table.name,
                {}, w.overwrite && !w.is_partition_overwrite() ? w.base_metadata : std::string{}};
    }
    std::string data_path(const MetadataWrite &w, size_t i, const std::string &table_location) {
        identifier(w.operation);
        return table_location + "/data/" + w.operation + "/" + std::to_string(i) + ".parquet";
    }
    std::string candidate_path(const MetadataWrite &w,const MetadataFile &f,const std::string &table_location,std::optional<size_t> index={}) {
        const auto directory=data_path(w,0,table_location);
        return directory.substr(0,directory.rfind('/')+1) + "stage-" + std::to_string(f.stage) + "-task-" +
            std::to_string(f.task) + "-attempt-" + std::to_string(f.attempt) +
            (index?"-file-"+std::to_string(*index):"") + ".parquet";
    }
    std::string selected_candidate(const MetadataWrite &w,const MetadataFile &file,const std::string &location,
                                   const ice::PartitionSpec &spec) {
        if(spec.fields().empty() && !w.row_delta)return candidate_path(w,file,location);
        const auto marker=file.path.rfind("-file-");
        require(marker!=std::string::npos && marker+6+8<file.path.size() && file.path.ends_with(".parquet"),"partition file ordinal missing");
        const auto number=std::string_view(file.path).substr(marker+6,file.path.size()-marker-6-8);
        size_t ordinal=0;
        const auto parsed=std::from_chars(number.data(),number.data()+number.size(),ordinal);
        require(parsed.ec==std::errc{} && parsed.ptr==number.data()+number.size() && ordinal<10000,
                "invalid partition file ordinal");
        return candidate_path(w,file,location,ordinal);
    }
    static IcebergRowWriteIsolation copy_on_write_isolation(const ice::TableMetadata &metadata, bool update) {
        const auto command = update ? IcebergRowWriteCommand::Update : IcebergRowWriteCommand::Delete;
        const auto &source = metadata.properties.configs();
        const auto settings = iceberg_row_write_settings(command, MetadataProperties(source.begin(), source.end()));
        if (settings.mode != IcebergRowWriteMode::CopyOnWrite)
            throw MetadataError(MetadataErrorCode::Unsupported, std::string(update ? "UPDATE" : "DELETE") +
                " write mode is not supported by the copy-on-write path: merge-on-read");
        return settings.isolation;
    }
    struct WriteTarget {
        std::string location;
        std::shared_ptr<ice::PartitionSpec> spec;
        std::shared_ptr<ice::Table> base, current;
        IcebergRowWriteIsolation row_write_isolation;
    };
    WriteTarget validate_target(const MetadataWrite &w, std::shared_ptr<SqliteStore> s,
                                const std::shared_ptr<Warehouse> &storage) {
        MetadataPhase phase("validate_target",w.operation);
        require(manager->get(w.table.catalog).managed, "catalog has no write ownership");
        require(take(s->table_identity(w.table.ns, w.table.name)) == w.table_id,
                "target table identity changed");
        if (w.is_partition_overwrite() || w.cow_delete || !w.rewrite_files.empty() || w.row_delta)
            require(take(s->metadata_identity(w.table.ns, w.table.name, w.base_metadata)) == w.table_id,
                    "write base belongs to another table");
        auto base = fixed(w.table, w.base_metadata, s, storage);
        require(base->metadata()->current_schema_id == w.schema_id &&
                    iceberg_public_schema(*take(base->schema())) == w.schema,
                "target schema contract changed");
        auto head = take(s->GetTableMetadataLocation(w.table.ns, w.table.name));
        require(head.has_value(), "target removed");
        // Exact immutable version already loaded above. Only a changed head
        // requires another metadata read; the CAS still fences publication.
        auto current = *head==w.base_metadata?base:fixed(w.table, *head, s, storage);
        if(current->metadata()->current_schema_id!=w.schema_id || iceberg_public_schema(*take(current->schema()))!=w.schema)
            throw MetadataError(MetadataErrorCode::Conflict,"concurrent schema change");
        if (w.overwrite && !w.is_partition_overwrite() && *head != w.base_metadata)
            throw MetadataError(MetadataErrorCode::Conflict, "overwrite conflict: base head changed");
        auto spec = take(base->spec());
        const auto current_spec = take(current->spec());
        require(base->metadata()->format_version == 2 && base->metadata()->partition_specs.size() == 1 &&
                current->metadata()->partition_specs.size() == 1 &&
                *spec == *current_spec,
                "target partition specification changed");
        const auto source = partition_source(*spec,w.schema);
        if (day_partition(*spec))
            require((!w.overwrite || w.overwrite_values) && !w.overwrite_partition && !w.overwrite_partitions &&
                    !w.cow_delete && !w.cow_update && !w.row_delta && !w.rewrite_partition,
                    "day partition writes require append, typed date overwrite or file rewrite");
        if (spec->fields().size() > 1)
            require(!w.overwrite && !w.is_partition_overwrite() && !w.cow_delete && !w.cow_update &&
                        !w.row_delta && !w.rewrite_partition,
                    "multi-field partition writes require append or file rewrite");
        const bool bigint_identity = spec->fields().size() == 1 && bigint_partition(source, w.schema);
        if (!w.rewrite_files.empty())
            require((!w.rewrite_partition || bigint_identity) && base->metadata()->current_snapshot_id > 0,
                "file rewrite requires a current snapshot and a partition value matching the table layout");
        auto row_write_isolation = IcebergRowWriteIsolation::Serializable;
        if (w.row_delta) {
            const auto &metadata = *base->metadata();
            const auto snapshot = std::max<int64_t>(0, metadata.current_snapshot_id);
            require(w.row_delta->base_snapshot == snapshot, "row delta snapshot differs from the fixed metadata");
            if (snapshot > 0) {
                const auto pinned = take(metadata.SnapshotById(snapshot));
                require(pinned->schema_id.value_or(ice::Schema::kInitialSchemaId) == w.schema_id,
                    "row delta requires a base snapshot with the current schema");
            }
            const auto &properties = metadata.properties.configs();
            const auto settings = iceberg_row_write_settings(w.row_delta->command,
                MetadataProperties(properties.begin(), properties.end()));
            if (settings.mode != IcebergRowWriteMode::MergeOnRead)
                throw MetadataError(MetadataErrorCode::Unsupported, "row delta requires merge-on-read write mode");
            row_write_isolation = settings.isolation;
        }
        if (w.cow_delete) {
            row_write_isolation = copy_on_write_isolation(*base->metadata(), w.cow_update);
            require(!source && !w.overwrite && !w.is_partition_overwrite(), "COW DELETE requires an unpartitioned table");
            (void)delete_filter(w);
            if (base->metadata()->current_snapshot_id > 0) {
                const auto snapshot = take(base->metadata()->SnapshotById(base->metadata()->current_snapshot_id));
                require(snapshot->schema_id.value_or(ice::Schema::kInitialSchemaId) == w.schema_id,
                    "COW DELETE requires a base snapshot with the current schema");
            }
        }
        if (w.overwrite_values) {
            require(w.overwrite && source && source == w.overwrite_values->source_id,
                "typed overwrite source differs from the partition source");
            (void)typed_overwrite_literals(w, day_partition(*spec));
        } else if (w.is_partition_overwrite()) require(w.overwrite && bigint_identity, "partition overwrite requires BIGINT identity and overwrite intent");
        else require(!source || !w.overwrite,"partitioned writes require append");
        return {base->metadata()->location,std::move(spec),std::move(base),std::move(current),row_write_isolation};
    }
    std::shared_ptr<ice::Expression> delete_filter(const MetadataWrite &w) {
        const auto &predicate = *w.cow_delete;
        const auto field = std::find_if(w.schema.begin(), w.schema.end(), [&](const auto &column) {
            return column.id == predicate.field_id && column.type.kind == TypeKind::BigInt;
        });
        require(field != w.schema.end(), "COW DELETE requires one BIGINT field");
        return ice::Expressions::Equal(field->name, ice::Literal::Long(predicate.value));
    }
    std::vector<std::shared_ptr<ice::DataFile>> rewrite_inputs(const MetadataWrite &w,
        const std::shared_ptr<ice::Table> &table, bool checking_current = false) {
        const auto snapshot = table->metadata()->current_snapshot_id;
        if (checking_current && snapshot <= 0)
            throw MetadataError(MetadataErrorCode::Conflict, "rewrite input is no longer live");
        const auto spec = take(table->spec());
        auto builder = take(table->NewScan());
        builder->UseSnapshot(snapshot).Project(take(table->schema()));
        std::set<std::string> paths(w.rewrite_files.begin(), w.rewrite_files.end());
        std::vector<std::shared_ptr<ice::DataFile>> inputs;
        int64_t total_bytes = 0;
        constexpr int64_t max_bytes = metadata_rewrite_byte_limit;
        for (const auto &task : take(take(builder->Build())->PlanFiles())) {
            const auto &file = task->data_file();
            if (!paths.erase(file->file_path)) continue;
            require(task->delete_files().empty() && file->file_format == ice::FileFormatType::kParquet,
                "rewrite requires data-only Parquet");
            require(rewrite_partition_matches(*file,*spec,w.rewrite_partition),
                "rewrite input is outside the selected partition");
            require(inputs.empty() || same_rewrite_partition(inputs.front()->partition,file->partition),
                "rewrite inputs cross partitions");
            require(file->file_size_in_bytes > 0 && file->file_size_in_bytes <= max_bytes - total_bytes,
                "rewrite input exceeds 64 MiB");
            total_bytes += file->file_size_in_bytes;
            inputs.push_back(file);
        }
        if (checking_current && !paths.empty())
            throw MetadataError(MetadataErrorCode::Conflict, "rewrite input is no longer live: " + *paths.begin());
        require(paths.empty(), "rewrite input is not live in the fixed snapshot");
        require(!inputs.empty(), "rewrite requires fixed input files");
        return inputs;
    }
    PositionDeleteInputs position_delete_inputs(const MetadataWrite &w, const std::vector<MetadataFile> &selected,
        const std::shared_ptr<ice::Table> &base) {
        PositionDeleteInputs inputs;
        for (const auto &file : selected) {
            if (!file.position_delete) {
                require(!w.row_delta || w.row_delta->command != IcebergRowWriteCommand::Delete || file.rows == 0,
                    "row delta DELETE cannot add data rows");
                continue;
            }
            require(w.row_delta.has_value(), "position delete file requires a row delta write");
            for (const auto &path : file.position_delete->referenced_data_files)
                inputs.try_emplace(path, nullptr);
        }
        if (inputs.empty()) return inputs;
        const auto snapshot = w.row_delta->base_snapshot;
        require(snapshot > 0, "position deletes require a nonempty base snapshot");
        auto builder = take(base->NewScan());
        builder->UseSnapshot(snapshot).Project(take(base->schema()));
        size_t missing = inputs.size();
        for (const auto &task : take(take(builder->Build())->PlanFiles())) {
            const auto &file = task->data_file();
            const auto input = inputs.find(file->file_path);
            if (input == inputs.end()) continue;
            require(!input->second && file->file_format == ice::FileFormatType::kParquet,
                "row delta references a duplicate or non-Parquet data file");
            input->second = file;
            --missing;
        }
        require(missing == 0, "position delete path is not live in the fixed snapshot");
        return inputs;
    }
    MetadataRead commit(const MetadataWrite &w, std::shared_ptr<SqliteStore> s, const CommitContext &ctx,
                        const std::shared_ptr<Warehouse> &storage) {
        MetadataPhase phase("commit",w.operation);
        if (auto old = take(s->receipt(ctx))) {
            cleanup_seal(w,s);
            return committed_result(w.table,ctx,s,{},storage);
        }
        // Exclusive process ownership + serialized handler means a missing SQLite
        // receipt after prior execution/restart proves no pointer publication.
        take(s->reconcile_unpublished(ctx));
        require(take(s->write_state(ctx)) == "ready", "write is not sealed and ready");
        const auto target = validate_target(w, s, storage);
        const auto &table_location = target.location;
        const auto &spec = target.spec;
        const auto base_snapshot = target.base->metadata()->current_snapshot_id;
        const auto record = take(s->seal_record(ctx));
        require(record.has_value(), "write has no sealed files");
        const auto summary = seal_summary(*record);
        require(!summary || summary->has_log, "unpublished write has no seal log");
        const auto files = decode_seal(summary ? read_seal_log(seal_log_path(root, ctx.payload), summary) : *record);
        const auto delete_inputs = position_delete_inputs(w, files, target.base);
        std::vector<std::shared_ptr<ice::DataFile>> data;
        { MetadataPhase phase("commit.files",w.operation);
          ValidatedFiles validation(root,storage);
          auto verified = w.row_delta ? std::optional<ValidatedFileSet>{} :
              validation.load(w, files, ice_schema(w.schema), spec);
          const bool reused = verified.has_value();
          if(!reused) {
            verified.emplace();
            if(storage->remote()) *verified=validate_remote_files(files,w.schema,*spec,storage,&delete_inputs);
            else for(size_t i=0;i<files.size();++i) {
                const auto uri=files[i].path==selected_candidate(w,files[i],table_location,*spec)?files[i].path:data_path(w,i,table_location);
                require(!w.row_delta || uri == files[i].path, "sealed row delta file is outside its Attempt namespace");
                auto file=validate_parquet(uri,files[i],w.schema,*spec,{},nullptr,&delete_inputs);
                file->file_path=uri;
                verified->files.push_back(std::move(file));
                verified->identities.emplace_back();
            }
          }
          if (storage->remote()) {
              const auto objects = take(s->objects(ctx));
              std::map<std::string_view, std::string_view> bindings;
              for (const auto &object : objects) bindings.emplace(object.path, object.gc_identity);
              std::set<std::string_view> namespaces;
              for (size_t i = 0; i < files.size(); ++i) {
                  const auto binding = bindings.at(files[i].path);
                  if (binding.empty()) continue; // Pre-upgrade seal.
                  const auto split = binding.find('/');
                  require(split != binding.npos && binding.substr(split + 1) == verified->identities.at(i),
                          "sealed HDFS object identity changed");
                  namespaces.insert(binding.substr(0, split));
              }
              for (const auto token : namespaces) storage->require_gc_namespace(token);
          }
          if (!reused && !w.row_delta) validation.save(w,files,*verified,ice_schema(w.schema),spec);
          data=std::move(verified->files);
        }
        auto commit_context = ctx;
        const bool append = !w.overwrite && !w.is_partition_overwrite() && !w.row_delta &&
            !w.cow_delete && !w.cow_update && w.rewrite_files.empty();
        const bool empty_task_append = append &&
            std::all_of(data.begin(), data.end(), [](const auto &file) { return !file->record_count; }) &&
            take(s->has_registered_write_attempt(ctx));
        if (w.row_delta || empty_task_append) {
            for (const auto &file : data)
                if (!file->record_count) commit_context.unused_write_files.push_back(file->file_path);
            std::erase_if(data, [](const auto &file) { return !file->record_count; });
            s = store(w.table, commit_context);
        }
        if (w.is_partition_overwrite()) {
            for (const auto &file : data) {
                validate_overwrite_file(w, *file);
                if (!file->record_count) commit_context.unused_write_files.push_back(file->file_path);
            }
            std::erase_if(data, [](const auto &file) { return !file->record_count; });
            s = store(w.table, commit_context);
        }
        std::vector<std::shared_ptr<ice::DataFile>> replaced;
        if (w.cow_delete) {
            uint64_t original_rows = 0, retained_rows = 0;
            if (base_snapshot > 0) {
                const auto &base = target.base;
                auto builder = take(base->NewScan());
                builder->UseSnapshot(base_snapshot).Project(take(base->schema())).Filter(delete_filter(w));
                for (const auto &task : take(take(builder->Build())->PlanFiles())) {
                    require(task->delete_files().empty() && task->data_file()->file_format == ice::FileFormatType::kParquet,
                        "COW DELETE requires data-only Parquet");
                    const auto &file = task->data_file();
                    require(file->record_count >= 0 && uint64_t(file->record_count) <= UINT64_MAX - original_rows,
                        "COW DELETE input row count overflow");
                    original_rows += file->record_count;
                    replaced.push_back(file);
                }
            }
            for (const auto &file : data) {
                require(file->record_count >= 0 && uint64_t(file->record_count) <= UINT64_MAX - retained_rows,
                    "COW DELETE output row count overflow");
                retained_rows += file->record_count;
            }
            require(retained_rows <= original_rows, "COW DELETE output exceeds input rows");
            if (w.cow_update) {
                require(retained_rows == original_rows, "UPDATE must preserve the input row count");
                uint64_t matched = 0;
                for (const auto &file : files) {
                    require(file.matched_rows && *file.matched_rows <= file.rows &&
                        *file.matched_rows <= UINT64_MAX - matched, "invalid selected UPDATE count");
                    matched += *file.matched_rows;
                }
                commit_context.deleted_rows = matched;
            } else {
                commit_context.deleted_rows = original_rows - retained_rows;
            }
            for (const auto &file : data)
                if (!*commit_context.deleted_rows || !file->record_count)
                    commit_context.unused_write_files.push_back(file->file_path);
            std::erase_if(data, [](const auto &file) { return !file->record_count; });
            s = store(w.table, commit_context);
        }
        if (!w.rewrite_files.empty()) {
            replaced = rewrite_inputs(w, target.base);
            int64_t rows = 0;
            for (const auto &file : replaced) {
                require(file->record_count >= 0 && file->record_count <= INT64_MAX - rows, "rewrite row count overflow");
                rows += file->record_count;
            }
            require(data.size() == 1 && data.front()->record_count == rows, "rewrite must preserve the input row count");
            require(rewrite_partition_matches(*data.front(),*spec,w.rewrite_partition),
                "rewrite output is outside the selected partition");
            require(same_rewrite_partition(data.front()->partition,replaced.front()->partition),
                "rewrite output differs from the fixed input partition");
        }
        take(s->mark_committing(ctx));
        MetadataPhase native_phase("commit.native_and_describe",w.operation);
        auto io = std::make_shared<OwnedIO>(root, storage, s, ctx);
        auto cat = catalog(w.table, s, io);
        auto table = take(cat->LoadTable(table_identifier(w.table)));
        std::shared_ptr<ice::Expression> filter = ice::Expressions::AlwaysTrue();
        if (w.cow_delete) filter = delete_filter(w);
        if (w.is_partition_overwrite()) {
            const auto source = partition_source(*spec, w.schema);
            const auto field = std::find_if(w.schema.begin(), w.schema.end(),
                [source](const auto &column) { return column.id == source; });
            if (w.overwrite_values && day_partition(*spec)) {
                filter = day_overwrite_filter(*field, typed_overwrite_literals(w, true));
            } else if (w.overwrite_values) {
                std::vector<ice::Literal> keys;
                bool has_null = false, has_nan = false;
                for (auto &value : typed_overwrite_literals(w, false)) {
                    if (value.IsNull()) has_null = true;
                    else if (value.IsNaN()) has_nan = true;
                    else keys.push_back(std::move(value));
                }
                if (keys.empty()) filter = ice::Expressions::AlwaysFalse();
                else filter = ice::Expressions::In(field->name, std::move(keys));
                if (has_null) filter = ice::Expressions::Or(filter, ice::Expressions::IsNull(field->name));
                if (has_nan) filter = ice::Expressions::Or(filter, ice::Expressions::IsNaN(field->name));
            } else if (w.overwrite_partitions) {
                std::vector<ice::Literal> keys;
                keys.reserve(w.overwrite_partitions->size());
                for (const auto value : *w.overwrite_partitions) keys.push_back(ice::Literal::Long(value));
                filter = ice::Expressions::In(field->name, std::move(keys));
            } else {
                filter = ice::Expressions::Equal(field->name, ice::Literal::Long(*w.overwrite_partition));
            }
        }
        if (w.is_partition_overwrite() || w.cow_delete) {
            const auto md = table->metadata();
            std::shared_ptr<ice::Snapshot> parent;
            if (md->current_snapshot_id > 0) parent = take(md->SnapshotById(md->current_snapshot_id));
            const auto start = base_snapshot > 0 ? std::optional<int64_t>(base_snapshot) : std::nullopt;
            if (parent) {
                const auto check_history = [](ice::Status status) {
                    if (!status && status.error().kind == ice::ErrorKind::kValidationFailed)
                        throw MetadataError(MetadataErrorCode::Conflict, status.error().message);
                    take(std::move(status));
                };
                if (target.row_write_isolation == IcebergRowWriteIsolation::Serializable) {
                    check_history(PartitionOverwriteHistory::ValidateAddedDataFiles(*md, start, filter, parent, table->io()));
                    check_history(PartitionOverwriteHistory::ValidateDeletedDataFiles(*md, start, filter, parent, table->io()));
                }
                check_history(PartitionOverwriteHistory::ValidateNoNewDeleteFiles(*md, start, filter, parent, table->io()));
            } else if (start) {
                throw MetadataError(MetadataErrorCode::Conflict, "partition overwrite base snapshot is no longer an ancestor");
            }
            const bool unchanged = w.cow_delete ? *commit_context.deleted_rows == 0 : [&] {
                if (!data.empty()) return false;
                auto scan = take(table->NewScan());
                scan->Filter(filter);
                return !parent || take(take(scan->Build())->PlanFiles()).empty();
            }();
            if (unchanged) {
                const std::string head(table->metadata_file_location());
                auto result = describe(w.table, head, "", s, table);
                std::ostringstream encoded;
                metadata_read(encoded, result);
                take(s->record_unchanged_write(head, encoded.str()));
                cleanup_seal(w, s);
                result.deleted_rows = commit_context.deleted_rows;
                return result;
            }
        }
        if ((w.row_delta || empty_task_append) && data.empty()) {
            const std::string head(table->metadata_file_location());
            auto result = describe(w.table, head, "", s, table);
            std::ostringstream encoded;
            metadata_read(encoded, result);
            take(s->record_unchanged_write(head, encoded.str()));
            cleanup_seal(w, s);
            return result;
        }
        auto transaction = take(table->NewTransaction());
        { MetadataPhase phase("commit.snapshot_update",w.operation);
        if (w.row_delta) {
            auto delta = take(transaction->NewRowDelta());
            if (base_snapshot > 0) delta->ValidateFromSnapshot(base_snapshot);
            std::vector<std::string> references;
            references.reserve(delete_inputs.size());
            for (const auto &entry : delete_inputs) references.push_back(entry.first);
            delta->ValidateDataFilesExist(references);
            if (w.row_delta->command != IcebergRowWriteCommand::Delete) {
                delta->ValidateDeletedFiles();
                delta->ValidateNoConflictingDeleteFiles();
            }
            // Until a bound scan predicate is part of the write contract,
            // RowDelta's default true filter validates the full table.
            if (target.row_write_isolation == IcebergRowWriteIsolation::Serializable)
                delta->ValidateNoConflictingDataFiles();
            for (const auto &file : data) {
                if (file->content == ice::DataFile::Content::kPositionDeletes) delta->AddDeletes(file);
                else delta->AddRows(file);
            }
            auto staged = delta->Commit();
            if (!staged && staged.error().kind == ice::ErrorKind::kValidationFailed)
                throw MetadataError(MetadataErrorCode::Conflict, staged.error().message);
            take(std::move(staged));
        } else if (!w.rewrite_files.empty()) {
            auto rewrite = take(transaction->NewRewriteFiles());
            rewrite->ValidateFromSnapshot(base_snapshot);
            for (const auto &file : replaced) rewrite->DeleteDataFile(file);
            rewrite->AddDataFile(data.front());
            auto staged = rewrite->Commit();
            if (!staged && staged.error().kind == ice::ErrorKind::kValidationFailed)
                throw MetadataError(MetadataErrorCode::Conflict, staged.error().message);
            take(std::move(staged));
        } else if (w.cow_delete) {
            auto update = take(transaction->NewOverwrite());
            if (base_snapshot > 0) update->ValidateFromSnapshot(base_snapshot);
            update->ConflictDetectionFilter(filter);
            if (target.row_write_isolation == IcebergRowWriteIsolation::Serializable)
                update->ValidateNoConflictingData();
            update->ValidateNoConflictingDeletes();
            for (const auto &file : replaced) update->DeleteFile(file);
            for (const auto &file : data) update->AddFile(file);
            auto staged = update->Commit();
            if (!staged && staged.error().kind == ice::ErrorKind::kValidationFailed)
                throw MetadataError(MetadataErrorCode::Conflict, staged.error().message);
            take(std::move(staged));
        } else if (w.overwrite) {
            auto update = take(transaction->NewOverwrite());
            update->OverwriteByRowFilter(filter);
            const auto start = w.is_partition_overwrite() ? base_snapshot : table->metadata()->current_snapshot_id;
            if (start > 0) update->ValidateFromSnapshot(start);
            if (w.is_partition_overwrite()) {
                update->ConflictDetectionFilter(filter);
                if (!data.empty()) update->ValidateAddedFilesMatchOverwriteFilter();
            }
            update->ValidateNoConflictingData().ValidateNoConflictingDeletes();
            for (auto &f : data)
                update->AddFile(f);
            take(update->Commit());
        } else if (data.size() > 1) {
            auto update = take(transaction->NewMergeAppend());
            for (auto &file : data)
                update->AppendFile(file);
            take(update->Commit());
        } else {
            auto update = take(transaction->NewFastAppend());
            for (auto &f : data)
                update->AppendFile(f);
            take(update->Commit());
        }
        }
        auto result = [&] {MetadataPhase phase("commit.transaction",w.operation);return transaction->Commit();}();
        if (!result) {
            if (auto receipt = take(s->receipt(ctx))) {
                cleanup_seal(w,s);
                return committed_result(w.table,ctx,s,{},storage);
            }
            if ((w.cow_delete || !w.rewrite_files.empty() || w.row_delta) &&
                result.error().kind == ice::ErrorKind::kValidationFailed)
                throw MetadataError(MetadataErrorCode::Conflict, result.error().message);
            throw convert(result.error());
        }
        auto receipt = take(s->receipt(ctx));
        if (!receipt)
            throw MetadataError(MetadataErrorCode::Unknown, "commit returned without atomic receipt");
        cleanup_seal(w,s);
        return committed_result(w.table,ctx,s,*result);
    }
    MetadataRead publish_write(const MetadataWrite &w, const std::shared_ptr<SqliteStore> &s,
        const CommitContext &ctx, const std::shared_ptr<Warehouse> &storage) {
        try {
            return commit(w,s,ctx,storage);
        } catch (const MetadataError &error) {
            if ((!w.rewrite_files.empty() || w.row_delta) &&
                error.code == MetadataErrorCode::Conflict && !take(s->receipt(ctx))) {
                take(s->reconcile_unpublished(ctx));
                if (w.row_delta) take(s->abort_write(ctx, true));
                else take(s->abort_write(ctx,true,std::string_view(error.what()).substr(0,4096)));
                cleanup_seal(w,s);
            }
            throw;
        }
    }
    void reclaim_aborted_object(const SqliteStore::Object &object,
                                const std::shared_ptr<SqliteStore> &s,
                                const std::shared_ptr<Warehouse> &storage) {
        require(!take(s->is_pinned(object.path)), "object is pinned");
        if (!storage->exists(object.path)) return;
        const auto actual = storage->fingerprint(object.path, object.bytes);
        require(actual.bytes == static_cast<uint64_t>(object.bytes) && actual.sha256 == object.sha256,
                "reclaim object changed");
        storage->remove(object.path);
    }
    Response execute(const Command &call, const std::function<void()> &cancelled = {}) {
        MetadataPhase phase(call.action.c_str(),call.write.operation);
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
            const auto &schema=call.action=="create"?call.schema:call.write.schema;
            require(schema.size()<=1000,"metadata schema too wide");
            validate_schema(schema);
        }
        for (const auto &file:call.files) {
            valid_text(file.query);valid_text(file.path);valid_text(file.sha256);
        }
        const auto &verb=call.action;
        const bool reading = verb=="begin-read" || verb=="commit-read" ||
                             verb=="abort-read" || verb=="cancel-read";
        const bool writing = verb=="begin" || verb=="seal" || verb=="status" ||
                             verb=="commit" || verb=="abort" || verb=="reclaim" || verb=="write-attempt" || verb=="abort-unsealed-rewrite";
        const bool describing = verb=="table-describe" || verb=="table-exists" || verb=="table-layout";
        const bool observing = describing || verb=="catalogs" || verb=="catalog-describe" ||
                               verb=="namespaces" || verb=="namespace-describe" || verb=="tables";
        // BeginRead may abandon admission before creating a durable pin. Once
        // acquisition starts, its original result-unknown/cleanup protocol owns
        // the outcome, just as writes and read finalization retain theirs.
        const bool cancellable_lock_wait = observing || verb=="begin-read";
        const auto check = [&] { if (cancellable_lock_wait && cancelled) cancelled(); };
        const auto acquire = [&](auto &lock) {
            if (!cancellable_lock_wait || !cancelled) { lock.lock(); return; }
            check();
            while (!lock.try_lock()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
                check();
            }
            check();
        };
        const bool table_operation = reading || writing || verb=="create" || describing;
        std::unique_lock<std::shared_mutex> catalog_write(catalog_changes, std::defer_lock);
        std::shared_lock<std::shared_mutex> catalog_read(catalog_changes, std::defer_lock);
        if (verb=="manage" || verb=="catalog-attach" || verb=="catalog-detach")
            catalog_write.lock();
        else
            acquire(catalog_read);
        const auto &target=writing ? call.write.table : call.table;
        if (describing) {
            table_identifier(target);
            if (verb=="table-layout") require(!call.root.empty(),"missing layout metadata URI");
        }
        const bool internal_description = describing && !router->external(target.catalog);
        auto table_mutex = table_operation ? table_lock(target) : nullptr;
        std::shared_lock<std::shared_mutex> table_read;
        std::unique_lock<std::shared_mutex> table_write;
        if (table_mutex) {
            if (internal_description && manager->get(target.catalog).managed) {
                table_read = std::shared_lock(*table_mutex, std::defer_lock);
                acquire(table_read);
            } else {
                table_write = std::unique_lock(*table_mutex, std::defer_lock);
                acquire(table_write);
            }
        }
        check();
        Response response;
        if (internal_description && (verb == "table-describe" || verb == "table-layout")) {
            auto prepared = provider->prepare_description(target, call.root, verb == "table-describe");
            // Registration precedes releasing the table lock. Retirement/drop
            // fences new acquisitions under that same lock before GC can run.
            DescriptionHold hold(*this, prepared);
            if (table_read.owns_lock()) table_read.unlock();
            if (table_write.owns_lock()) table_write.unlock();
            catalog_read.unlock();
            if (description_observer) description_observer(prepared.description.table.metadata);
            response.table = provider->read_description(std::move(prepared), check);
            return response;
        }
        if (!internal_description && (verb == "table-describe" || verb == "table-layout")) {
            auto prepared = router->prepare_description(target,call.root);
            if(table_read.owns_lock())table_read.unlock();
            if(table_write.owns_lock())table_write.unlock();
            catalog_read.unlock();
            response.table = router->read_description(std::move(prepared),check);
            return response;
        }
        if(verb=="catalogs"){response.catalogs=router->catalogs();return response;}
        if(verb=="catalog-describe"){identifier(call.name);response.catalog=router->catalog(call.name);return response;}
        if(verb=="namespaces"){identifier(call.name);response.namespaces=router->namespaces(call.name);return response;}
        if(verb=="namespace-describe"){identifier(call.name);identifier(call.ns);response.database=router->database(call.name,call.ns);return response;}
        if(verb=="tables"){identifier(call.name);identifier(call.ns);response.tables=router->tables(call.name,call.ns);return response;}
        if (verb=="table-describe") {
            response.table = internal_description ? provider->table(target,call.root,check) : router->table(target,call.root);
            return response;
        }
        if (verb=="table-exists") {
            response.exists = internal_description ? provider->exists(target) : router->exists(target);
            return response;
        }
        if (verb=="table-layout") {
            response.table = internal_description ? provider->table_layout(target,call.root,check) : router->table_layout(target,call.root);
            return response;
        }
        if(verb=="manage") {
            identifier(call.operation);identifier(call.name);
            const auto &action=call.management_action;
            require(action=="catalog-create" || action=="catalog-rename" || action=="catalog-drop" ||
                action=="namespace-create" || action=="namespace-replace" || action=="namespace-drop","invalid management action");
            const bool namespace_action=action.rfind("namespace-",0)==0;
            if(namespace_action || action=="catalog-rename")identifier(call.ns);else require(call.ns.empty(),"unexpected namespace");
            require((namespace_action && action!="namespace-drop") || call.properties.empty(),"unexpected management properties");
            router->manage(call.operation,action,call.name,call.ns,call.properties);return response;
        }
        if(verb=="catalog-attach") {identifier(call.operation);identifier(call.name);router->attach(call.operation,call.name,call.connector,call.root);return response;}
        if(verb=="catalog-detach") {identifier(call.operation);identifier(call.name);router->detach(call.operation,call.name);return response;}
        if(verb=="catalog-refresh") {identifier(call.name);router->refresh(call.name);return response;}
        table_identifier(target);
        if(router->external(target.catalog))throw MetadataError(MetadataErrorCode::Unsupported,"external catalog is metadata-only; execution and writes unsupported");
        if (verb == "create") {
            response.read=create_table(call.table,call.operation,call.schema,false);
            return response;
        }
        const auto storage = warehouse->independent_reader();
        if (reading) {
            const auto &t=call.table;const auto &id=call.transaction_id;
            require(!id.empty() && id.size()<=16384 && id.find('\0')==std::string::npos,"invalid transaction identity");
            const auto revision=call.revision;require(revision>=0,"invalid revision");
            auto s = store(t);
            if (verb != "begin-read") {
                take(s->finish_read_transaction(id, t.ns, t.name, verb == "commit-read", verb == "cancel-read"));
                return response;
            }
            require(!call.expected_id.empty(),"read acquisition requires expected table identity; update client");
            require(!call.snapshot_only || !call.equality, "snapshot-only read cannot carry a file predicate");
            check(); // Last cancellation point before the persistent acquisition.
            const auto location = take(s->begin_read_transaction(id, t.ns, t.name, revision, call.expected_id));
            response.read=describe(t,location,id,s,{},storage,call.equality,call.snapshot_only);return response;
        }
        auto w=call.write;validate_schema(w.schema);
        if (w.row_delta || std::any_of(call.files.begin(), call.files.end(),
                [](const MetadataFile &file) { return file.position_delete.has_value(); }))
            throw MetadataError(MetadataErrorCode::Unsupported,
                "Iceberg position deletes require the row delta scan provider");
        table_identifier(w.table);
        identifier(w.operation);
        require(!w.query.empty(), "query identity required");
        if (w.pg_receipt) require(valid_pg_receipt_operation(w.operation), "invalid scoped write operation");
        auto ctx = context(w);
        auto s = store(w.table, ctx);
        if (verb == "begin") {
            auto state = s->write_state(ctx);
            if (state) {
                if (!w.rewrite_files.empty() && *state == "aborted")
                    throw MetadataError(MetadataErrorCode::Conflict,"file rewrite operation was aborted");
                if (!take(s->receipt(ctx))) validate_target(w, s, storage);
                return response;
            }
            if (state.error().kind != ice::ErrorKind::kNotFound)
                throw convert(state.error());
            take(s->validate_new_write(ctx, w.base_metadata));
            const auto target = validate_target(w, s, storage);
            if (!w.rewrite_files.empty()) {
                (void)rewrite_inputs(w, target.base);
                if (target.base->metadata()->current_snapshot_id != target.current->metadata()->current_snapshot_id) {
                    try {
                        (void)rewrite_inputs(w, target.current, true);
                    } catch (const MetadataError &error) {
                        if (error.code == MetadataErrorCode::Conflict)
                            take(s->abort_write(ctx,true,std::string_view(error.what()).substr(0,4096),w.base_metadata));
                        throw;
                    }
                }
            }
            take(s->begin_write(ctx, w.base_metadata));
            return response;
        }
        if (verb == "write-attempt") {
            require(!call.files.empty() && !call.worker.empty() && call.worker.size() <= 1024 &&
                    call.worker.find('\0') == std::string::npos && call.previous_worker.size() <= 1024 &&
                    call.previous_worker.find('\0') == std::string::npos &&
                    (!call.attempt_closed || call.previous_worker.empty()), "invalid write Attempt registration");
            const auto &file = call.files.front();
            const auto location = warehouse->location() + "/" + manager->get(w.table.catalog).id +
                                  "/.tables/" + w.table_id;
            require(file.query == w.query &&
                    file.path == candidate_path(w,file,location,call.partition_attempt?std::optional<size_t>(0):std::nullopt),
                    "write Attempt path or Query identity changed");
            if(call.partition_attempt && call.attempt_closed) {
                require(call.files.size()>1 && call.files.size()<=10001 &&
                        !file.bytes && !file.rows && file.sha256.empty(),"invalid partition Attempt inventory");
                std::vector<SqliteStore::Object> files;
                for(size_t index=1;index<call.files.size();++index) {
                    const auto &closed=call.files[index];
                    require(closed.query==file.query && closed.stage==file.stage && closed.task==file.task &&
                            closed.attempt==file.attempt && closed.path==candidate_path(w,file,location,index-1) &&
                            closed.bytes>0 && closed.bytes<=INT64_MAX && closed.sha256.size()==64 &&
                            closed.sha256.find_first_not_of("0123456789abcdef")==std::string::npos,
                            "invalid closed partition file");
                    files.push_back({closed.path,static_cast<int64_t>(closed.bytes),closed.sha256});
                }
                take(s->close_partition_attempt(ctx,file.path,call.worker,files));
                return response;
            }
            require(call.files.size()==1,"unexpected Attempt file inventory");
            if (call.attempt_closed)
                require(file.bytes > 0 && file.bytes <= INT64_MAX && file.sha256.size() == 64 &&
                        file.sha256.find_first_not_of("0123456789abcdef") == std::string::npos,
                        "invalid closed Attempt fingerprint");
            else
                require(file.bytes == 0 && file.rows == 0 && file.sha256.empty(),
                        "dispatch registration cannot confirm a file");
            if (call.attempt_closed && warehouse->remote()) {
                take(s->close_single_file_attempt(ctx, {file.path, static_cast<int64_t>(file.bytes), file.sha256},
                                                  call.worker));
                return response;
            }
            take(s->record_attempt(ctx,file.path,call.worker,
                                  call.attempt_closed ? static_cast<int64_t>(file.bytes) : -1,file.sha256,call.previous_worker));
            return response;
        }
        if (verb == "seal") {
            const auto &files = call.files;
            const auto selected = encode_metadata_seal_selection(files);
            auto state = take(s->write_state(ctx));
            require(state != "aborted", "write aborted");
            require(w.rewrite_files.empty() || files.size() == 1, "rewrite requires one selected Parquet file");
            require(!files.empty(), "selected set must include the terminal Task, even for zero-row output");
            std::set<std::string> paths;
            for (const auto &f : files) {
                require(f.matched_rows.has_value() == w.cow_update && (!f.matched_rows || *f.matched_rows <= f.rows),
                    "invalid selected UPDATE row count");
                require(f.query == w.query && paths.insert(f.path).second,
                        "mixed/duplicate selected Attempt");
                require(f.bytes > 0 && f.bytes <= INT64_MAX && f.rows <= INT64_MAX && f.sha256.size() == 64 && f.sha256.find_first_not_of("0123456789abcdef")==std::string::npos,
                        "invalid selected descriptor");
            }
            const SealSummary summary{fingerprint_bytes(selected).sha256, selected_row_count(files), true};
            if (state != "preparing") {
                const auto record = take(s->seal_record(ctx));
                require(record.has_value(), "write has no sealed files");
                const auto previous = seal_summary(*record);
                require(previous ? previous->digest == summary.digest && previous->rows == summary.rows
                                 : *record == selected, "sealed selection changed");
                return response;
            }
            const auto target = validate_target(w, s, storage);
            const auto &table_location = target.location;
            const auto &spec = target.spec;
            const auto delete_inputs = position_delete_inputs(w, files, target.base);
            std::shared_ptr<ice::DataFile> rewrite_input;
            if (!w.rewrite_files.empty()) rewrite_input = rewrite_inputs(w,target.base).front();
            std::map<std::pair<uint32_t,uint32_t>,std::vector<const MetadataFile *>> tasks;
            for(const auto &file:files)tasks[{file.stage,file.task}].push_back(&file);
            for(const auto &[task,group]:tasks) {
                const auto &first=*group.front();
                if(spec->fields().empty() && !w.row_delta) {
                    require(group.size()==1,"mixed or duplicate selected Attempt");
                    continue;
                }
                for(size_t index=0;index<group.size();++index)
                    require(group[index]->attempt==first.attempt &&
                            group[index]->path==candidate_path(w,first,table_location,index),
                            "mixed or incomplete selected partition Attempt");
                take(s->validate_partition_attempt(ctx,first.path,group.size()));
            }
            ValidatedFiles validation(root,storage);
            // The private validation manifest encodes data files only.
            auto cached = w.row_delta ? std::optional<ValidatedFileSet>{} :
                validation.load(w, files, ice_schema(w.schema), spec);
            ValidatedFileSet verified;
            std::string gc_namespace;
            if(storage->remote() && !cached) {
                for(const auto &file:files) {
                    require(file.path==selected_candidate(w,file,table_location,*spec),"selected file outside operation/Attempt namespace");
                    take(s->reserve_object(ctx,file.path));
                }
                cached=validate_remote_files(files,w.schema,*spec,storage,&delete_inputs);
            }
            for (size_t i = 0; i < files.size(); ++i) {
                const auto candidate=selected_candidate(w,files[i],table_location,*spec);
                if(storage->remote() || files[i].path==candidate) {
                    require(files[i].path==candidate,"selected file outside operation/Attempt namespace");
                    take(s->reserve_object(ctx,candidate));
                    std::string identity;
                    auto file=cached?cached->files.at(i):
                        validate_parquet(candidate,files[i],w.schema,*spec,storage,&identity,&delete_inputs);
                    validate_overwrite_file(w, *file);
                    if (!w.rewrite_files.empty())
                        require(rewrite_partition_matches(*file,*spec,w.rewrite_partition) &&
                            same_rewrite_partition(file->partition,rewrite_input->partition),
                            "rewrite output is outside the selected partition");
                    file->file_path=candidate;
                    verified.files.push_back(std::move(file));
                    verified.identities.push_back(cached?cached->identities.at(i):std::move(identity));
                    const auto &observed = verified.identities.back();
                    std::string gc_identity;
                    if (!observed.empty() && !observed.ends_with(':')) {
                        if (gc_namespace.empty()) gc_namespace = storage->gc_namespace();
                        gc_identity = gc_namespace + '/' + observed;
                    }
                    take(s->acknowledge_object(ctx,candidate,files[i].bytes,files[i].sha256,gc_identity));
                    continue;
                }
                require(!w.row_delta, "row delta selection requires a registered Attempt path");
                auto destination = data_path(w, i,table_location);
                take(s->reserve_object(ctx, destination));
                // Local administrative compatibility import only. Production
                // Task writes always use candidate_path; HDFS never enters here.
                if (storage->exists(destination)) validate_parquet(destination,files[i],w.schema,*spec);
                else {
                    validate_parquet(files[i].path,files[i],w.schema,*spec);
                    durable_directories(fs::path(destination).parent_path(),root);
                    storage->publish(destination,files[i].path);
                    validate_parquet(destination,files[i],w.schema,*spec);
                }
                take(s->acknowledge_object(ctx, destination, files[i].bytes, files[i].sha256));
            }
            save_seal_log(w, ctx, selected);
            if(storage->remote() && !w.row_delta)validation.save(w,files,verified,ice_schema(w.schema),spec);
            std::vector<std::string> winner_paths(paths.begin(),paths.end());
            take(s->seal_write(ctx, summary.encode(), winner_paths));
            return response;
        }
        if (verb == "status") {
            if (take(s->receipt(ctx)))
                {response.state="committed";return response;}
            take(s->reconcile_unpublished(ctx));
            response.state=take(s->write_state(ctx));return response;
        }
        if (verb == "commit") {
            response.read=publish_write(w,s,ctx,storage);return response;
        }
        if (verb == "abort-unsealed-rewrite") {
            require(!w.rewrite_files.empty(), "expected a file rewrite");
            auto state = s->write_state(ctx);
            if (!state && state.error().kind == ice::ErrorKind::kNotFound)
                state = s->fence_unregistered_rewrite(ctx);
            response.state = take(std::move(state));
            if (response.state == "preparing") {
                take(s->abort_write(ctx,true));
                cleanup_seal(w,s);
                response.state = "aborted";
            }
            return response;
        }
        if (verb == "abort" || verb == "reclaim") {
            take(s->reconcile_unpublished(ctx));
            take(s->abort_write(ctx, true));
            cleanup_seal(w,s);
            if (verb == "reclaim") {
                for (const auto &object : take(s->objects(ctx))) {
                    if (object.bytes < 0 || object.sha256.size() != 64) continue;
                    reclaim_aborted_object(object, s, storage);
                    take(s->record_aborted_object_cleanup(object.path, true));
                }
            }
            response.state="aborted";return response;
        }
        throw std::runtime_error("unknown metadata operation");
    }
    struct ExpirationPolicy { int64_t older=0; int retain=0,metadata=0; };
    ExpirationPolicy expiration_policy(const std::string &payload) {
        std::istringstream in(payload);std::string tag;ExpirationPolicy p;
        require(bool(in>>tag>>p.older>>p.retain>>p.metadata) && tag=="LEMO_EXPIRE","invalid maintenance request");end(in);return p;
    }
    void add_protected_files(const MetadataTable &t,const std::string &location,const std::shared_ptr<SqliteStore> &s,
        std::set<std::string> &paths,bool all_snapshots) {
        paths.insert(location);auto table=fixed(t,location,s,maintenance_warehouse);auto md=table->metadata();
        for(const auto &snapshot:md->snapshots) {
            if(!snapshot || (!all_snapshots && snapshot->snapshot_id!=md->current_snapshot_id))continue;
            paths.insert(snapshot->manifest_list);ice::SnapshotReader snapshots(snapshot.get());
            for(const auto &manifest:take(snapshots.Manifests(table->io()))) {
                paths.insert(manifest.manifest_path);
                ice::TableMetadataCache cache(md.get());
                auto specs=take(cache.GetPartitionSpecsById());
                auto reader=take(ice::ManifestReader::Make(manifest,table->io(),take(md->Schema()),specs.get()));
                for(const auto &entry:take(reader->LiveEntries()))if(entry.data_file)paths.insert(entry.data_file->file_path);
            }
        }
    }
    ManifestRewritePlan rewrite_plan(const std::shared_ptr<ice::Table> &table, int threshold) {
        auto metadata = table->metadata();
        if (metadata->current_snapshot_id < 0) return {};
        return take(manifest_rewrite_plan(*metadata,take(metadata->SnapshotById(metadata->current_snapshot_id)),
                                          table->io(),threshold));
    }
    void reuse_probe_object(const std::shared_ptr<OwnedIO> &io, const std::shared_ptr<SqliteStore> &s,
                            const std::string &table_id, const std::string &uri) {
        if (!warehouse->remote()) return;
        auto receipt = take(s->committed_object(table_id,uri));
        if (!receipt) return;
        // The publish path already fsynced this local copy. Its durable HDFS
        // close receipt lets the background probe skip a second remote open.
        for (const auto &storage : {warehouse,maintenance_warehouse}) {
            const auto path = storage->stage(uri);
            if (!fs::is_regular_file(path)) continue;
            const auto fingerprint = fingerprint_local_file(path);
            if (fingerprint.bytes == static_cast<uint64_t>(receipt->bytes) && fingerprint.sha256 == receipt->sha256) {
                io->reuse_verified_input(uri,path);
                return;
            }
        }
    }
    void probe_manifest_rewrite(const std::shared_ptr<SqliteStore> &s, const SqliteStore::RewriteProbe &probe) {
        std::shared_lock catalog_guard(catalog_changes);
        auto io = std::make_shared<OwnedIO>(root,maintenance_warehouse,s);
        reuse_probe_object(io,s,probe.table_id,probe.base);
        auto metadata = take(ice::TableMetadataUtil::Read(*io,probe.base));
        bool qualified = false;
        if (metadata->current_snapshot_id >= 0) {
            auto snapshot = take(metadata->SnapshotById(metadata->current_snapshot_id));
            reuse_probe_object(io,s,probe.table_id,snapshot->manifest_list);
            auto plan = take(manifest_rewrite_plan(*metadata,snapshot,io,rewrite_threshold));
            qualified = !plan.selected.empty();
        }
        take(s->finish_rewrite_probe(probe,qualified));
    }
    void publish_manifest_rewrite(const MetadataTable &t, const SqliteStore::Maintenance &job) {
        std::shared_lock catalog_guard(catalog_changes);
        auto initial = store(t);
        auto ctx = CommitContext{job.operation,job.payload,take(initial->metadata_identity(t.ns,t.name,job.base)),
                                 t.ns,t.name};
        auto s = store(t,ctx);
        if (take(s->receipt(ctx))) return;
        // A previous attempt may have stopped before publication. Its immutable
        // outputs are disposable even if this operation later commits new objects.
        take(s->discard_rewrite_outputs(ctx));
        take(s->reconcile_unpublished(ctx));
        auto io = std::make_shared<OwnedIO>(root,maintenance_warehouse,s,ctx);
        auto table = take(catalog(t,s,io)->LoadTable(table_identifier(t)));
        if (table->metadata_file_location() != job.base)
            throw MetadataError(MetadataErrorCode::Conflict,"manifest rewrite base head changed");
        // The queued job already qualified. Reuse its exact base across restarts,
        // independent of a changed trigger threshold.
        auto plan = rewrite_plan(table,2);
        if (plan.selected.empty())
            throw MetadataError(MetadataErrorCode::Validation,"manifest rewrite has no eligible batch");
        if (take(s->write_state(ctx)) == "preparing")
            take(s->seal_write(ctx,"manifest rewrite"));
        take(s->mark_committing(ctx));
        auto native = take(ice::TransactionContext::Make(table,ice::TransactionKind::kUpdate));
        auto rewrite = std::make_shared<RewriteManifests>(std::move(native),table->metadata()->current_snapshot_id,
                                                          std::move(plan));
        auto status = rewrite->Commit();
        if (take(s->receipt(ctx))) return;
        take(s->discard_rewrite_outputs(ctx));
        take(std::move(status));
        throw MetadataError(MetadataErrorCode::Unknown,"manifest rewrite returned without a publication receipt");
    }
    void publish_expiration(const MetadataTable &t,const SqliteStore::Maintenance &job) {
        std::shared_lock catalog_guard(catalog_changes);
        auto table_mutex = table_lock(t);
        std::lock_guard table_guard(*table_mutex);
        auto initial=store(t);auto ctx=CommitContext{job.operation,job.payload,take(initial->table_identity(t.ns,t.name)),t.ns,t.name};
        auto s=store(t,ctx);
        if(take(s->receipt(ctx)))return;
        const auto policy=expiration_policy(job.payload);
        auto head=take(s->GetTableMetadataLocation(t.ns,t.name));if(!head || *head!=job.base)throw MetadataError(MetadataErrorCode::Conflict,"expiration head changed; preview and submit a new operation");
        // Materialize original acknowledgements before any JSON becomes eligible.
        for(const auto &saved:take(s->saved_commits(t.ns,t.name)))
            if(!take(s->commit_result(saved.context)))
                (void)committed_result(t,saved.context,s,fixed(t,saved.metadata,s,maintenance_warehouse));
        take(s->reconcile_unpublished(ctx));
        const auto state=take(s->write_state(ctx));
        if(state=="preparing")take(s->seal_write(ctx,"maintenance expiration"));
        take(s->mark_committing(ctx));
        auto io=std::make_shared<OwnedIO>(root,maintenance_warehouse,s,ctx);
        io->before_publication=[this,t,s,ctx,policy,base=job.base,io_weak=std::weak_ptr<OwnedIO>(io)](const std::string &path) {
            if(!path.ends_with(".metadata.json"))return;
            auto io=io_weak.lock();require(bool(io),"expired maintenance IO");
            auto after=take(ice::TableMetadataUtil::Read(*io,path));
            auto before=take(ice::TableMetadataUtil::Read(*io,base));
            auto candidates=take(ice::PlanExpiredSnapshotFiles(io,*before,*after));
            std::set<int64_t> live;for(const auto &snapshot:after->snapshots)if(snapshot)live.insert(snapshot->snapshot_id);
            const auto versions=take(s->table_versions(t.ns,t.name));std::vector<std::string> retired;
            for(size_t i=0;i<versions.size();++i) {
                if(!take(s->version_readable(versions[i])))continue;
                auto md=take(ice::TableMetadataUtil::Read(*io,versions[i]));
                const bool old_json=i+static_cast<size_t>(policy.metadata-1)<versions.size();
                if(old_json || (md->current_snapshot_id>0 && !live.count(md->current_snapshot_id)))retired.push_back(versions[i]);
                // Keep the native metadata-log window independently of data retention.
                bool logged=false;for(const auto &entry:after->metadata_log)if(entry.metadata_file==versions[i])logged=true;
                if(old_json && !logged)candidates.push_back(versions[i]);
            }
            // Already retired JSON may become collectible after the native log advances.
            for(const auto &version:versions)if(!take(s->version_readable(version))) {
                bool logged=false;for(const auto &entry:after->metadata_log)if(entry.metadata_file==version)logged=true;
                if(!logged)candidates.push_back(version);
            }
            take(s->seal_gc_generation(ctx,path,candidates,retired));
        };
        auto cat=catalog(t,s,io);auto table=take(cat->LoadTable(table_identifier(t)));
        if(table->metadata_file_location()!=job.base)throw MetadataError(MetadataErrorCode::Conflict,"expiration head changed; preview and submit a new operation");
        auto transaction=take(table->NewTransaction());
        auto properties=take(transaction->NewUpdateProperties());
        properties->Set("write.metadata.previous-versions-max",std::to_string(policy.metadata-1));take(properties->Commit());
        auto expiration=take(transaction->NewExpireSnapshots());
        expiration->ExpireOlderThan(policy.older).RetainLast(policy.retain).CleanupLevel(ice::CleanupLevel::kNone);
        take(expiration->Commit());
        auto result=transaction->Commit();
        if(!result && !take(s->receipt(ctx)))throw convert(result.error());
        (void)committed_result(t,ctx,s,result?*result:fixed(t,take(s->receipt(ctx))->metadata_location,s,maintenance_warehouse));
    }
    void remove_committed_object(const SqliteStore::Object &object, const char *identity_error) {
        if (!object.gc_identity.empty()) {
            maintenance_warehouse->remove_committed_inode(object.path, object.gc_identity);
            return;
        }
        if (!maintenance_warehouse->exists(object.path)) return;
        const auto actual = maintenance_warehouse->fingerprint(object.path, object.bytes);
        require(actual.bytes == static_cast<uint64_t>(object.bytes) && actual.sha256 == object.sha256, identity_error);
        maintenance_warehouse->remove(object.path);
    }
    void collect_expiration(const MetadataTable &t,const SqliteStore::Maintenance &job) {
        std::shared_lock catalog_guard(catalog_changes);
        auto s=store(t);std::set<std::string> protected_paths;
        const auto catalog_id = manager->get(t.catalog).id;
        const auto table_id = take(s->table_identity(t.ns, t.name));
        // New acquisitions of retired versions are atomically fenced at publication.
        // Remaining old roots can only disappear. New writes own fresh immutable URIs.
        for(const auto &location:take(s->read_roots(t.ns,t.name)))add_protected_files(t,location,s,protected_paths,false);
        for(const auto &payload:take(s->pending_write_payloads(t.ns,t.name))) {
            std::istringstream in(payload);
            // A legacy create has no MetadataWrite base; conservatively retain on ambiguity.
            auto write=metadata_write(in);end(in);
            if(write.table.catalog==t.catalog && write.table.ns==t.ns && write.table.name==t.name)add_protected_files(t,write.base_metadata,s,protected_paths,true);
        }
        for(const auto &location:take(s->schema_roots(t.ns,t.name)))add_protected_files(t,location,s,protected_paths,true);
        const auto head=take(s->GetTableMetadataLocation(t.ns,t.name));require(head.has_value(),"GC table disappeared");
        add_protected_files(t,*head,s,protected_paths,true);
        bool recorded_failure=false;
        const auto candidates=take(s->gc_objects(job.operation));
        for(const auto &object:candidates) {
            if(maintenance_stopping)return;
            if(protected_paths.count(object.path))continue;
            // Retired versions cannot acquire new description holds. A hold
            // registered before retirement keeps its JSON until physical read exit.
            if(description_held(catalog_id, table_id, object.path))continue;
            require(object.bytes>=0 && object.sha256.size()==64,"GC ownership confirmation missing");
            take(s->fence_gc(job.operation,object.path));
            try {
                remove_committed_object(object, "GC object identity changed");
            } catch (const std::exception &error) {
                // Retain the fenced item for retry and keep moving through this
                // generation. Catalog failures still stop the entire pass.
                if (!recorded_failure) {
                    take(s->maintenance_error(job.operation,object.path+": "+error.what()));
                    recorded_failure=true;
                }
                continue;
            }
            take(s->finish_gc_object(job.operation,object.path));
        }
        take(s->checkpoint_gc(job.operation,candidates.empty()?std::string_view{}:std::string_view(candidates.back().path)));
    }
    void collect_drop(const MetadataTable &t,const std::shared_ptr<SqliteStore> &s,const SqliteStore::Drop &job) {
        std::shared_lock catalog_guard(catalog_changes);
        if(take(s->drop_readers(job)))return;
        // The old name is already tombstoned. New same-name tables have a new
        // ID and cannot add holds to this purge generation.
        if(description_held(manager->get(t.catalog).id, job.table_id))return;
        if(job.state!="deleting") {
            // Materialize every original result before deleting any native JSON.
            // These queries are fixed to the tombstoned ID, never the current name.
            for(const auto &saved:take(s->saved_commits_by_id(job.table_id)))
                if(!take(s->commit_result(saved.context)))
                    (void)committed_result(t,saved.context,s,fixed(t,saved.metadata,s,maintenance_warehouse));
            auto table=fixed(t,job.metadata,s,maintenance_warehouse);auto md=table->metadata();
            require(md->properties.Get(ice::TableProperties::kGcEnabled),"table configuration disables physical GC");
            std::vector<std::string> paths;
            const auto add=[&](const std::string &path) {
                paths.push_back(path);
                if(paths.size()==256){take(s->stage_drop_paths(job,paths));paths.clear();}
            };
            add(job.metadata);
            for(const auto &entry:md->metadata_log)add(entry.metadata_file);
            for(const auto &snapshot:md->snapshots) {
                require(bool(snapshot),"invalid drop snapshot");
                add(snapshot->manifest_list);ice::SnapshotReader snapshots(snapshot.get());
                for(const auto &manifest:take(snapshots.Manifests(table->io()))) {
                    add(manifest.manifest_path);ice::TableMetadataCache cache(md.get());
                    auto specs=take(cache.GetPartitionSpecsById());
                    auto reader=take(ice::ManifestReader::Make(manifest,table->io(),take(md->Schema()),specs.get()));
                    auto entries=take(reader->EntriesStream());
                    while(auto entry=take(entries->Next())) {
                        require(bool(entry->data_file),"invalid drop manifest entry");
                        add(entry->data_file->file_path);
                    }
                }
            }
            // Statistics are not emitted by the current writer. Reject unsupported
            // evidence rather than silently reporting a complete purge.
            require(md->statistics.empty() && md->partition_statistics.empty(),"drop statistics files require an ownership adapter");
            take(s->stage_drop_paths(job,paths));
            take(s->seal_drop_plan(job,{}));
        }
        for(const auto &object:take(s->drop_objects(job))) {
            if(maintenance_stopping)return;
            try {
                remove_committed_object(object, "drop object identity changed");
            } catch (const std::exception &error) {
                take(s->retry_drop_object(job,object.path,object.path+": "+error.what()));
                continue;
            }
            take(s->finish_drop_object(job,object.path));
        }
        take(s->complete_drop(job));
    }
    void recover_partition_upload(const SqliteStore::UploadCandidate &candidate,
                                  const std::shared_ptr<SqliteStore> &store) {
        const auto &object=candidate.object;
        const auto &storage=maintenance_warehouse;
        if(!candidate.inode.empty()) {
            require(!take(store->is_pinned(object.path)),"upload recovery object is pinned");
            const auto done=storage->remove_closed_upload_inode(object.path,candidate.inode);
            take(store->progress_partition_upload(object.path,{},done));
            return;
        }
        WarehouseIdentity before;
        try {
            before=storage->inspect(object.path);
        } catch(const HdfsObjectNotFound &) {
            // Only NameNode FileStatus can prove absence. A DataNode OPEN
            // failure must leave a previously verified candidate pending.
            take(store->progress_partition_upload(object.path,candidate.verified_identity,
                                                   !candidate.verified_identity.empty()));
            return;
        }
        require(!before.token.ends_with(":") && before.bytes==static_cast<uint64_t>(object.bytes),
                "upload recovery requires exact HDFS file identity and length");
        require(candidate.verified_identity.empty() || candidate.verified_identity==before.token,
                "previously verified HDFS file identity changed");
        if(!storage->closed(object.path)) {
            take(store->progress_partition_upload(object.path,{},false));
            return;
        }
        const auto actual=storage->fingerprint(object.path,before.bytes);
        require(actual.bytes==before.bytes && actual.sha256==object.sha256,
                "HDFS upload differs from registered content");
        require(storage->closed(object.path) && storage->identity(object.path)==before.token,
                "HDFS upload changed during recovery");
        require(!take(store->is_pinned(object.path)),"upload recovery object is pinned");
        take(store->progress_partition_upload(object.path,before.token,false));
        storage->remove(object.path);
        take(store->progress_partition_upload(object.path,before.token,true));
    }
    void maintenance_loop() noexcept {
        while(!maintenance_stopping) {
            try { maintenance_warehouse->cleanup_lease_probe(); }
            catch (const std::exception &error) {
                capture_log([&] { log_stderr("metadata", "gc", "WARN", "lease_probe_cleanup_pending", error.what()); });
            }
            try {
                std::vector<CatalogObject> catalogs;{std::shared_lock guard(catalog_changes);catalogs=manager->list();}
                for(const auto &catalog:catalogs)if(catalog.managed) {
                    auto s=std::make_shared<SqliteStore>(database,catalog.id);take(s->Initialize());
                    if(maintenance_warehouse->remote())for(const auto &candidate:take(s->pending_partition_uploads())) {
                        if(maintenance_stopping)break;
                        // The SQLite loser/abort disposition is irreversible.
                        // Exact immutable URI verification does not need a foreground table lock.
                        try {recover_partition_upload(candidate,s);}
                        catch(const std::exception &e) {
                            take(s->progress_partition_upload(candidate.object.path,{},false));
                            capture_log([&]{log_stderr("metadata","gc","WARN","partition_upload_pending",e.what());});
                        }
                    }
                    for (const auto &candidate : take(s->pending_aborted_objects())) {
                        if (maintenance_stopping) break;
                        const auto &object = candidate.object;
                        auto lock = table_lock({catalog.name, candidate.ns, candidate.table});
                        std::unique_lock guard(*lock, std::try_to_lock);
                        if (!guard.owns_lock()) {
                            take(s->record_aborted_object_cleanup(object.path, false));
                            continue;
                        }
                        try {
                            reclaim_aborted_object(object, s, maintenance_warehouse);
                            take(s->record_aborted_object_cleanup(object.path, true));
                        } catch (const std::exception &e) {
                            take(s->record_aborted_object_cleanup(object.path, false));
                            capture_log([&]{log_stderr("metadata","gc","WARN","aborted_gc_pending",e.what());});
                        }
                    }
                    for(const auto &job:take(s->pending_drops())) {
                        if(maintenance_stopping)break;
                        try {collect_drop({catalog.name,job.ns,job.table},s,job);}
                        catch(const std::exception &e){take(s->drop_error(job,e.what()));}
                    }
                    if (rewrite_threshold) {
                        for (const auto &probe : take(s->rewrite_probes())) {
                            if (maintenance_stopping) break;
                            try { probe_manifest_rewrite(s,probe); }
                            catch (const std::exception &e) {
                                take(s->retry_rewrite_probe(probe));
                                capture_log([&]{log_stderr("metadata","iceberg","WARN","manifest_probe_pending",e.what());});
                            }
                        }
                    }
                    for(const auto &job:take(s->maintenance_jobs())) {
                        if(maintenance_stopping)break;
                        MetadataTable t{catalog.name,job.ns,job.table};
                        try {
                            if (job.payload == kManifestRewritePayload) {
                                publish_manifest_rewrite(t,job);
                                continue;
                            }
                            if(job.state=="queued")publish_expiration(t,job);
                            for(const auto &current:take(s->maintenance_jobs()))if(current.operation==job.operation && current.state=="published")collect_expiration(t,current);
                        }catch(const MetadataError &e) {take(s->maintenance_error(job.operation,e.what(),e.code==MetadataErrorCode::Conflict || e.code==MetadataErrorCode::Validation));}
                        catch(const std::exception &e) {take(s->maintenance_error(job.operation,e.what()));}
                    }
                }
            }catch(const std::exception &e) {capture_log([&]{log_stderr("metadata","gc","WARN","maintenance_pending",e.what());});}
            std::unique_lock guard(maintenance_mutex);maintenance_wake.wait_for(guard,std::chrono::seconds(1),[this]{return maintenance_stopping.load();});
        }
    }
    MetadataMaintenance maintenance_status(const MetadataTable &t,const std::string &operation) {
        auto s=store(t);for(const auto &job:take(s->maintenance_jobs(false)))if(job.operation==operation) {
            require(job.ns==t.ns && job.table==t.name,"maintenance table mismatch");return {job.state,job.after,job.error};
        }
        throw MetadataError(MetadataErrorCode::NotFound,"maintenance operation not found");
    }
    CommitContext schema_context(const wire::MetadataAddColumnRequest &request) {
        auto t=protobuf::from_wire(request.table());std::ostringstream payload;payload<<"LEMO_SCHEMA_ADD 1 ";metadata_table(payload,t);
        payload<<std::quoted(request.expected_table_id())<<' '<<std::quoted(request.expected_metadata())<<' '<<request.expected_schema_id()<<' ';
        metadata_schema(payload,{{1,request.column_name(),protobuf::from_wire(request.column_type()),true}});
        return {request.operation(),payload.str(),request.expected_table_id(),t.ns,t.name,request.expected_metadata()};
    }
    using CreatePartitionFields = std::vector<std::pair<uint32_t, bool>>;
    CreatePartitionFields create_partition_fields(const wire::SqlCreateMapping &request) {
        CreatePartitionFields result;
        for (const auto &field : request.partition_fields())
            result.emplace_back(field.source_id(), field.day());
        return result;
    }
    std::shared_ptr<ice::PartitionSpec> create_partition_spec(const Schema &schema, uint32_t source,
            bool by_day, const CreatePartitionFields &additional = {}) {
        const auto selected = additional.empty() && source ? CreatePartitionFields{{source, by_day}} : additional;
        if (selected.empty()) return ice::PartitionSpec::Unpartitioned();
        require(selected.size() <= schema.size() && (additional.empty() || (!source && !by_day)),
            "invalid partition field list");
        std::set<uint32_t> sources;
        std::vector<ice::PartitionField> fields;
        for (const auto &[id, day] : selected) {
            require(sources.insert(id).second, "partition fields require distinct source columns");
            const auto field = std::find_if(schema.begin(), schema.end(),
                [id](const auto &column) { return column.id == id; });
            require(id && id <= INT32_MAX && field != schema.end() &&
                (day ? (field->type.kind == TypeKind::Timestamp || field->type.kind == TypeKind::TimestampTz)
                     : identity_partition_type(field->type.kind)), "unsupported partition source type");
            fields.emplace_back(static_cast<int32_t>(id),
                ice::PartitionSpec::kLegacyPartitionDataIdStart + static_cast<int32_t>(fields.size()),
                day ? field->name + "_day" : field->name,
                day ? ice::Transform::Day() : ice::Transform::Identity());
        }
        return take(ice::PartitionSpec::Make(*ice_schema(schema), ice::PartitionSpec::kInitialSpecId,
            std::move(fields), false));
    }
    CommitContext create_context(const MetadataTable &t,const std::string &op,const Schema &schema,bool sql,uint32_t partition=0,bool by_day=false, const CreatePartitionFields &fields = {}) {
        table_identifier(t);identifier(op);validate_schema(schema);
        require(!router->external(t.catalog) && manager->get(t.catalog).managed,"create requires managed catalog");
        std::ostringstream payload;
        if(sql)payload<<(!fields.empty() ? (fields.size() == 2 ? "LEMO_SQL_CREATE 4 " : "LEMO_SQL_CREATE 5 ") : by_day ? "LEMO_SQL_CREATE 3 " :
                         partition ? "LEMO_SQL_CREATE 2 " : "LEMO_SQL_CREATE 1 ");
        if (!fields.empty() && fields.size() != 2) payload << fields.size() << ' ';
        if (!fields.empty())
            for (const auto &[source, day] : fields) payload << source << ' ' << day << ' ';
        if(partition)payload<<partition<<' ';
        metadata_table(payload,t);
        metadata_schema(payload,schema);
        return {op,payload.str(),manager->get(t.catalog).id+"-"+op,t.ns,t.name};
    }

    MetadataRead create_table(const MetadataTable &t,const std::string &op,const Schema &schema,bool sql,uint32_t partition=0,bool by_day=false, const CreatePartitionFields &fields = {}) {
        const auto ctx=create_context(t,op,schema,sql,partition,by_day,fields);
        auto s=store(t,ctx);
        if(!sql)take(s->begin_write(ctx));
        if(take(s->receipt(ctx)))return committed_result(t,ctx,s);
        take(s->reconcile_unpublished(ctx));
        auto io=std::make_shared<OwnedIO>(root,warehouse->independent_reader(),s,ctx);
        auto cat=catalog(t,s,io);
        const auto id=table_identifier(t);
        {
            // Administrative create can provision a missing namespace. Two
            // different table names in it must agree on the same creation.
            auto namespace_mutex = table_lock({t.catalog, t.ns, {}});
            std::lock_guard namespace_guard(*namespace_mutex);
            if (!take(cat->NamespaceExists(id.ns))) {
                require(!sql, "SQL CREATE requires an existing namespace");
                take(cat->CreateNamespace(id.ns, {}));
            }
        }
        if(sql && take(cat->TableExists(id)))
            throw MetadataError(MetadataErrorCode::Conflict,"SQL CREATE target already exists");
        take(s->seal_write(ctx,"create"));
        take(s->mark_committing(ctx));
        const auto location=warehouse->location()+"/"+manager->get(t.catalog).id+"/.tables/"+ctx.table_id;
        if(!warehouse->remote())durable_directories(fs::path(location)/"metadata",root);
        static_assert(ice::TableMetadata::kDefaultTableFormatVersion==2,"managed create requires v2");
        auto table=take(cat->CreateTable(id,ice_schema(schema),create_partition_spec(schema,partition,by_day,fields),
                                        ice::SortOrder::Unsorted(),location,
                                        {{"write.metadata.delete-after-commit.enabled","false"}}));
        return committed_result(t,ctx,s,table);
    }

    void sql_create_control(const wire::SchemaControlRequest &request,const MetadataTable &t,
                            const SqliteStore::SchemaClient &client,wire::SchemaControlItem *item) {
        wire::SchemaControlRequest admitted;
        require(admitted.ParseFromString(client.request) && admitted.has_create(),"invalid SQL create admission");
        const auto &action=request.action();
        auto table_mutex = table_lock(t);
        std::lock_guard table_guard(*table_mutex);
        Schema schema;
        for(const auto &field:admitted.create().columns())schema.push_back(protobuf::from_wire(field));
        const auto day_source=admitted.create().day_partition_source();
        const auto partition=day_source ? day_source : admitted.create().identity_partition_source();
        const auto fields = create_partition_fields(admitted.create());
        const auto ctx=create_context(t,client.operation,schema,true,partition,day_source != 0,fields);
        if(action!="list" && (request.create().namespace_identity()!=admitted.create().namespace_identity() ||
           ((action=="commit" || action=="recover" || action=="ack") && request.table_id()!=ctx.table_id)))
            throw MetadataError(MetadataErrorCode::Conflict,"SQL create projection identity changed");
        if(action=="commit" && request.principal()!=admitted.principal())
            throw MetadataError(MetadataErrorCode::Conflict,"SQL create principal changed");
        auto s=store(t,ctx);
        auto saved=take(s->receipt(ctx));
        auto state=take(s->write_state(ctx));
        if(action=="commit") {
            if(state=="aborted")throw MetadataError(MetadataErrorCode::Conflict,"SQL create was aborted");
            *item->mutable_result()=protobuf::to_wire(create_table(t,client.operation,schema,true,partition,day_source != 0,fields));
            state="committed";
        } else if(action=="recover") {
            if(saved) {
                auto head=take(s->GetTableMetadataLocation(t.ns,t.name));
                if(!head || take(s->table_identity(t.ns,t.name))!=ctx.table_id)
                    item->set_create_superseded(true);
                else {
                    auto original=committed_result(t,ctx,s);
                    if(*head!=original.metadata && describe(t,*head,"",s).schema!=original.schema)
                        throw MetadataError(MetadataErrorCode::Conflict,"created table Schema changed before PG recovery");
                    *item->mutable_result()=protobuf::to_wire(original);
                }
                state="committed";
            } else if(state!="aborted") {
                // The service lock excludes a live creator. Reconcile an
                // interrupted publication before fencing a late commit.
                take(s->reconcile_unpublished(ctx));
                take(s->abort_write(ctx));
                state="aborted";
            }
        } else if(action=="ack") {
            require(state=="committed" || state=="aborted","cannot acknowledge unresolved SQL create");
            take(s->acknowledge_schema_client(request.origin(),client.operation));
        }
        item->set_state(state=="committed" || state=="aborted"?state:"prepared");
        item->set_create_namespace_identity(admitted.create().namespace_identity());
        if(action=="recover" && state=="committed") {
            item->set_create_owner_identity(admitted.create().owner_identity());
            item->set_create_owner(admitted.principal());
        }
        *item->mutable_base()->mutable_table()=admitted.table();
        item->mutable_base()->set_table_id(ctx.table_id);
    }

    wire::SchemaControlResponse schema_control(const wire::SchemaControlRequest &request) {
        require(request.ByteSizeLong()<=1024*1024,"Schema control request too large");identifier(request.origin());
        const auto &action=request.action();require(action=="prepare" || action=="prepare-day" || action=="prepare-partition-spec" || action=="commit" || action=="recover" || action=="list" || action=="ack","invalid Schema control action");
        if(action!="list"){identifier(request.operation());identifier(request.mapping());}
        std::shared_lock catalog_guard(catalog_changes);
        struct Saved {MetadataTable table;SqliteStore::SchemaClient client;};std::vector<Saved> saved;
        {
            if(action=="prepare" || action=="prepare-day" || action=="prepare-partition-spec") {
                const bool by_day = action=="prepare-day";
                const bool multi = action=="prepare-partition-spec";
                require(multi ? request.has_create() && request.create().partition_fields_size()>0 &&
                                  request.create().partition_fields_size() <= request.create().columns_size() &&
                                  !request.create().identity_partition_source() && !request.create().day_partition_source()
                              : request.create().partition_fields_size()==0,
                    "invalid multi-field partition CREATE request");
                require(by_day == bool(request.create().day_partition_source()) &&
                        (!by_day || (request.has_create() && !request.create().identity_partition_source())),
                        "invalid day partition CREATE request");
                auto t=protobuf::from_wire(request.table());table_identifier(t);
                auto table_mutex = table_lock(t);
                std::lock_guard table_guard(*table_mutex);
                if(request.source().rfind("managed:",0)!=0)identifier(request.source());
                else require(request.source().size()<=256,"managed source too large");
                if(!request.drop_table() && !request.has_create())identifier(request.column_name());
                require(!request.has_create() || !request.drop_table(),"ambiguous SQL DDL kind");
                if(router->external(t.catalog) || !manager->get(t.catalog).managed)throw MetadataError(MetadataErrorCode::Unsupported,"DDL requires managed internal table");
                auto store_=store(t);auto old=take(store_->schema_clients(request.origin(),request.operation()));
                if(!old.empty()) {
                    if(old.front().request!=request.SerializeAsString())throw MetadataError(MetadataErrorCode::Conflict,"SQL Schema request changed");
                    saved.push_back({t,std::move(old.front())});
                } else {
                    if(request.has_create()) {
                        require(request.create().namespace_identity() && request.create().owner_identity() && request.create().columns_size()>0 &&
                                request.create().columns_size()<=1000,"invalid SQL create projection");
                        require(request.table_id().empty() && request.column_name().empty(),"invalid SQL create identity");
                        const auto names=take(store_->ListNamespaceNames());
                        require(std::find(names.begin(),names.end(),t.ns)!=names.end(),"SQL CREATE requires an existing namespace");
                        if(take(store_->GetTableMetadataLocation(t.ns,t.name)))
                            throw MetadataError(MetadataErrorCode::Conflict,"SQL CREATE target already exists");
                        Schema schema;
                        for(const auto &field:request.create().columns())schema.push_back(protobuf::from_wire(field));
                        const auto partition=by_day ? request.create().day_partition_source()
                                                    : request.create().identity_partition_source();
                        const auto fields = create_partition_fields(request.create());
                        (void)create_partition_spec(schema,partition,by_day,fields);
                        const auto ctx=create_context(t,request.operation(),schema,true,partition,by_day,fields);
                        for(const auto &field:schema)(void)ice_type(field.type);
                        SqliteStore::SchemaClient client{request.operation(),request.origin(),request.mapping(),request.source(),request.SerializeAsString(),"create",""};
                        take(store_->prepare_schema_client(&ctx,client));
                        saved.push_back({t,std::move(client)});
                    } else {
                        if(take(store_->table_identity(t.ns,t.name))!=request.table_id())throw MetadataError(MetadataErrorCode::Conflict,"DDL mapping identity changed");
                        auto head=take(store_->GetTableMetadataLocation(t.ns,t.name));require(head.has_value(),"DDL table removed");
                        if(request.drop_table()) {
                            require(request.column_name().empty(),"DROP cannot carry a column");
                            wire::MetadataDropRequest canonical;
                            *canonical.mutable_table()=request.table();
                            canonical.set_operation(request.operation());
                            canonical.set_expected_table_id(request.table_id());
                            canonical.set_expected_metadata(*head);
                            canonical.set_mode("purge");
                            SqliteStore::SchemaClient client{request.operation(),request.origin(),request.mapping(),request.source(),request.SerializeAsString(),"",canonical.SerializeAsString()};
                            take(store_->prepare_schema_client(nullptr,client));
                            saved.push_back({t,std::move(client)});
                        } else {
                            auto native=fixed(t,*head,store_);
                            require(native->metadata()->format_version==2 && take(native->spec())->fields().empty(),"SQL DDL requires unpartitioned Iceberg v2");
                            auto base=describe(t,*head,"",store_,native);require(base.schema.size()<1000,"Schema width limit");(void)ice_type(protobuf::from_wire(request.column_type()));
                            std::string folded=request.column_name();for(auto &c:folded)if(c>='A' && c<='Z')c=char(c-'A'+'a');
                            require(folded!="file_row_number","column collides with range reader role");
                            for(const auto &field:base.schema){std::string name=field.name;for(auto &c:name)if(c>='A' && c<='Z')c=char(c-'A'+'a');require(name!=folded,"column name already exists");}
                            validate_schema({{1,request.column_name(),protobuf::from_wire(request.column_type()),true}});
                            wire::MetadataAddColumnRequest canonical;*canonical.mutable_table()=request.table();canonical.set_operation(request.operation());
                            canonical.set_expected_table_id(base.table_id);canonical.set_expected_metadata(base.metadata);canonical.set_expected_schema_id(base.schema_id);
                            canonical.set_column_name(request.column_name());*canonical.mutable_column_type()=request.column_type();
                            auto ctx=schema_context(canonical);auto owner=store(t,ctx);std::ostringstream encoded;metadata_read(encoded,base);
                            SqliteStore::SchemaClient client{request.operation(),request.origin(),request.mapping(),request.source(),request.SerializeAsString(),encoded.str(),canonical.SerializeAsString()};
                            take(owner->prepare_schema_client(&ctx,client));saved.push_back({t,std::move(client)});
                        }
                    }
                }
            } else {
                for(const auto &catalog_:manager->list()) {
                    MetadataTable t{catalog_.name,"default","schema_control"};auto st=store(t);
                    for(auto &client:take(st->schema_clients(request.origin(),action=="list"?"":request.operation()))) {
                        const bool drop=client.base.empty();
                        wire::MetadataTable target;
                        const bool create=client.base=="create";
                        if(create) {
                            wire::SchemaControlRequest canonical;require(canonical.ParseFromString(client.request),"corrupt SQL create operation");
                            target=canonical.table();
                        } else if(drop) {
                            wire::MetadataDropRequest canonical;require(canonical.ParseFromString(client.payload),"corrupt SQL drop operation");
                            target=canonical.table();
                        } else {
                            wire::MetadataAddColumnRequest canonical;require(canonical.ParseFromString(client.payload),"corrupt SQL Schema operation");
                            target=canonical.table();
                        }
                        auto original=protobuf::from_wire(target);
                        if(action!="list" && (drop!=request.drop_table() || create!=request.has_create() || client.mapping!=request.mapping() ||
                            client.source!=request.source() || ((!drop || action=="commit") &&
                            target.SerializeAsString()!=request.table().SerializeAsString())))
                            throw MetadataError(MetadataErrorCode::Conflict,"SQL DDL mapping changed");
                        saved.push_back({std::move(original),std::move(client)});
                    }
                }
                require(saved.size()<=1000,"too many pending DDL operations");
                if(action!="list" && saved.empty())throw MetadataError(MetadataErrorCode::NotFound,"SQL Schema operation not found");
            }
        }
        wire::SchemaControlResponse response;
        for(const auto &entry:saved) {
            const auto &client=entry.client;
            auto *item=response.add_items();item->set_operation(client.operation);item->set_mapping(client.mapping);item->set_source(client.source);
            if(client.base=="create") {
                sql_create_control(request,entry.table,client,item);
                continue;
            }
            if(client.base.empty()) {
                sql_drop_control(request,entry.table,client,item);
                continue;
            }
            wire::MetadataAddColumnRequest canonical;require(canonical.ParseFromString(client.payload),"invalid SQL Schema payload");
            std::istringstream base(client.base);*item->mutable_base()=protobuf::to_wire(metadata_read(base));std::string state;
            if(action=="prepare") {
                (void)schema_change(canonical,1,state);item->set_state(state=="preparing"?"prepared":state);
                if(state=="committed")*item->mutable_result()=protobuf::to_wire(schema_change(canonical,0,state));
            }
            else {
                (void)schema_change(canonical,1,state);
                if(action=="recover" && state!="committed" && state!="aborted") {
                    // Acquiring the PG relation lock precedes recovery. Abort is
                    // serialized with a late original commit by the table lock.
                    (void)schema_change(canonical,2,state);
                }
                if(action=="commit" || state=="committed") {
                    *item->mutable_result()=protobuf::to_wire(schema_change(canonical,0,state));
                }
                item->set_state(state);
                if(action=="ack") {
                    require(state=="committed" || state=="aborted","cannot acknowledge unresolved DDL");
                    take(store(entry.table)->acknowledge_schema_client(request.origin(),client.operation));
                }
            }
        }
        require(response.ByteSizeLong()<=1024*1024,"Schema control response too large");
        return response;
    }
    grpc::ServerUnaryReactor *SchemaControl(grpc::CallbackServerContext *context,const wire::SchemaControlRequest *request,wire::SchemaControlResponse *response) override {
        return rpc_server->dispatch(context,[this,request,response]{checked([&]{*response=schema_control(*request);});},RpcDispatch::Control);
    }
    MetadataRead schema_change(const wire::MetadataAddColumnRequest &request,int action,std::string &state) {
        require(request.ByteSizeLong()<=1024*1024,"Schema request too large");
        const auto t=protobuf::from_wire(request.table());table_identifier(t);identifier(request.operation());identifier(request.column_name());
        auto type=protobuf::from_wire(request.column_type());validate_schema({{1,request.column_name(),type,true}});auto native_type=ice_type(type);
        std::string folded=request.column_name();for(auto &c:folded)if(c>='A' && c<='Z')c=char(c-'A'+'a');
        require(folded!="file_row_number","column collides with range reader role");
        require(!request.expected_table_id().empty() && !request.expected_metadata().empty() && request.expected_schema_id()>=0,"Schema update requires fixed identity/version");
        auto table_mutex = table_lock(t);
        std::lock_guard table_guard(*table_mutex);
        if(router->external(t.catalog))throw MetadataError(MetadataErrorCode::Unsupported,"external Schema mutation unsupported");
        require(manager->get(t.catalog).managed,"Schema update requires managed table");
        auto ctx=schema_context(request);
        auto s=store(t,ctx);
        if(take(s->receipt(ctx))) {if(action==2)throw MetadataError(MetadataErrorCode::Validation,"cannot abort committed Schema change");state="committed";return action==0?committed_result(t,ctx,s):MetadataRead{};}
        if(action!=0) {
            take(s->reconcile_unpublished(ctx));
            if(action==2)take(s->abort_write(ctx));state=take(s->write_state(ctx));return {};
        }
        take(s->begin_write(ctx,ctx.schema_base));take(s->reconcile_unpublished(ctx));state=take(s->write_state(ctx));
        require(state!="aborted","Schema operation aborted");
        auto head=take(s->GetTableMetadataLocation(t.ns,t.name));
        if(!head || *head!=ctx.schema_base || take(s->table_identity(t.ns,t.name))!=ctx.table_id)
            throw MetadataError(MetadataErrorCode::Conflict,"Schema update target changed");
        auto io=std::make_shared<OwnedIO>(root,warehouse->independent_reader(),s,ctx);auto cat=catalog(t,s,io);auto table=take(cat->LoadTable(table_identifier(t)));
        require(table->metadata()->format_version==2 && take(table->spec())->fields().empty(),"Schema update requires unpartitioned v2");
        if(table->metadata()->current_schema_id!=request.expected_schema_id())throw MetadataError(MetadataErrorCode::Conflict,"Schema id changed");
        const auto schema=take(table->schema());require(schema->fields().size()<1000,"Schema width limit");
        for(const auto &field:schema->fields()) {
            std::string name(field.name());for(auto &c:name)if(c>='A' && c<='Z')c=char(c-'A'+'a');
            require(name!=folded,"column name already exists");
        }
        if(state=="preparing")take(s->seal_write(ctx,"schema-add"));take(s->mark_committing(ctx));
        auto transaction=take(table->NewTransaction());
        auto update=take(transaction->NewUpdateSchema());update->AddColumn(request.column_name(),std::move(native_type));
        take(update->Commit());auto committed=transaction->Commit();
        if(!committed) {
            if(take(s->receipt(ctx))) {state="committed";return committed_result(t,ctx,s);}
            throw convert(committed.error());
        }
        state="committed";return committed_result(t,ctx,s,*committed);
    }
    grpc::ServerUnaryReactor *AddNullableColumn(grpc::CallbackServerContext *context,const wire::MetadataAddColumnRequest *request,wire::MetadataRead *response) override {
        return rpc_server->dispatch(context,[this,request,response]{checked([&]{
            std::shared_lock catalog_guard(catalog_changes);
            std::string state;*response=protobuf::to_wire(schema_change(*request,0,state));});},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *SchemaChangeStatus(grpc::CallbackServerContext *context,const wire::MetadataAddColumnRequest *request,wire::Ack *response) override {
        return rpc_server->dispatch(context,[this,request,response]{checked([&]{
            std::shared_lock catalog_guard(catalog_changes);
            std::string state;(void)schema_change(*request,1,state);response->set_state(state);});},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *AbortSchemaChange(grpc::CallbackServerContext *context,const wire::MetadataAddColumnRequest *request,wire::Ack *response) override {
        return rpc_server->dispatch(context,[this,request,response]{checked([&]{
            std::shared_lock catalog_guard(catalog_changes);
            std::string state;(void)schema_change(*request,2,state);response->set_state(state);});},RpcDispatch::Control);
    }
    void drop_response(const SqliteStore::Drop &job,wire::MetadataDropResult *response) {
        response->set_operation(job.operation);response->set_table_id(job.table_id);response->set_metadata(job.metadata);
        response->set_mode(job.mode);response->set_state(job.state);response->set_error(job.error);
    }
    SqliteStore::Drop publish_drop(const MetadataTable &t,const wire::MetadataDropRequest &request,
                                   const std::shared_ptr<SqliteStore> &s,bool sql) {
        std::ostringstream payload;payload<<"LEMO_DROP 1 ";metadata_table(payload,t);
        payload<<std::quoted(request.expected_table_id())<<' '<<std::quoted(request.expected_metadata())<<' '<<std::quoted(request.mode());
        if(auto old=take(s->drop_job(request.operation()))) {
            if(old->payload!=payload.str())throw MetadataError(MetadataErrorCode::Conflict,"drop operation parameters changed");
            return *old;
        }
        SqliteStore::Drop job{request.operation(),manager->get(t.catalog).id,t.ns,t.name,
            request.expected_table_id(),request.expected_metadata(),payload.str(),request.mode(),"",""};
        s->drop_context=job;
        s->sql_drop_context=sql;
        take(catalog(t,s,std::make_shared<OwnedIO>(root,warehouse,s))->DropTable(table_identifier(t),false));
        maintenance_wake.notify_one();
        try {
            if(publication_observer)publication_observer(true);
            auto receipt=take(s->drop_job(job.operation));
            require(receipt.has_value(),"missing committed drop receipt");
            return *receipt;
        }catch(const std::exception &e){throw MetadataError(MetadataErrorCode::Unknown,std::string("drop committed; confirm original operation: ")+e.what());}
    }

    void sql_drop_control(const wire::SchemaControlRequest &request,const MetadataTable &t,
                          const SqliteStore::SchemaClient &client,wire::SchemaControlItem *item) {
        wire::MetadataDropRequest canonical;
        require(canonical.ParseFromString(client.payload),"invalid SQL drop payload");
        const auto &action=request.action();
        if(action!="list" && request.table_id()!=canonical.expected_table_id())
            throw MetadataError(MetadataErrorCode::Conflict,"SQL drop table identity changed");
        if(action=="commit") {
            wire::SchemaControlRequest original;
            require(original.ParseFromString(client.request),"invalid SQL drop admission");
            if(request.principal()!=original.principal())
                throw MetadataError(MetadataErrorCode::Conflict,"SQL drop principal changed");
        }
        auto table_mutex = table_lock(t);
        std::lock_guard table_guard(*table_mutex);
        auto s=store(t);
        const bool aborted=take(s->sql_drop_aborted(client.operation,action=="recover"));
        auto receipt=take(s->drop_job(client.operation));
        if(action=="commit") {
            if(aborted)throw MetadataError(MetadataErrorCode::Conflict,"SQL drop operation was aborted");
            receipt=publish_drop(t,canonical,s,true);
        }
        item->set_state(receipt?"committed":aborted?"aborted":"prepared");
        *item->mutable_base()->mutable_table()=canonical.table();
        if(receipt)drop_response(*receipt,item->mutable_drop());
        else {
            item->mutable_drop()->set_operation(client.operation);
            item->mutable_drop()->set_table_id(canonical.expected_table_id());
        }
        if(action=="ack") {
            require(receipt || aborted,"cannot acknowledge unresolved SQL drop");
            take(s->acknowledge_schema_client(request.origin(),client.operation));
        }
    }
    grpc::ServerUnaryReactor *DropTable(grpc::CallbackServerContext *context,const wire::MetadataDropRequest *request,wire::MetadataDropResult *response) override {
        return rpc_server->dispatch(context,[this,request,response]{checked([&] {
            std::shared_lock catalog_guard(catalog_changes);
            require(request->ByteSizeLong()<=1024*1024,"drop request too large");
            const auto t=protobuf::from_wire(request->table());table_identifier(t);identifier(request->operation());
            require(!request->expected_table_id().empty() && !request->expected_metadata().empty(),"drop requires exact identity and metadata");
            require(request->mode()=="retain" || request->mode()=="purge","drop requires retain or purge mode");
            auto table_mutex = table_lock(t);
            std::lock_guard table_guard(*table_mutex);
            if(router->external(t.catalog))throw MetadataError(MetadataErrorCode::Unsupported,"external table drop is not supported");
            require(manager->get(t.catalog).managed,"drop requires managed internal table");
            drop_response(publish_drop(t,*request,store(t),false),response);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DropTableStatus(grpc::CallbackServerContext *context,const wire::MetadataDropStatusRequest *request,wire::MetadataDropResult *response) override {
        return rpc_server->dispatch(context,[this,request,response]{checked([&] {
            require(request->ByteSizeLong()<=16384,"drop status request too large");identifier(request->operation());
            auto s=std::make_shared<SqliteStore>(database,"drop-status");take(s->Initialize());
            auto job=take(s->drop_job(request->operation()));
            if(!job)throw MetadataError(MetadataErrorCode::NotFound,"drop operation not found");drop_response(*job,response);
        });},RpcDispatch::Control);
    }
    void rewrite_operation(const wire::MetadataRewriteOperationRequest &request, wire::MetadataRewriteOperation &response,
        bool resume) {
        std::shared_lock catalog_guard(catalog_changes);
        require(request.ByteSizeLong() <= 16384, "rewrite operation request too large");
        const auto t = protobuf::from_wire(request.table());
        table_identifier(t);
        identifier(request.operation());
        if (router->external(t.catalog) || !manager->get(t.catalog).managed)
            throw MetadataError(MetadataErrorCode::Unsupported, "rewrite operation requires a managed internal table");
        auto mutex = table_lock(t);
        std::unique_lock<std::shared_mutex> write_lock(*mutex,std::defer_lock);
        std::shared_lock<std::shared_mutex> read_lock(*mutex,std::defer_lock);
        if (resume) write_lock.lock();
        else read_lock.lock();
        auto s = store(t);
        auto row = take(s->lookup_rewrite(t.ns,t.name,request.operation()));
        if (!row) { response.set_state("unknown"); return; }
        if (resume && (row->state == "ready" || row->state == "committing")) {
            std::istringstream payload(row->payload);
            const auto w = metadata_write(payload);
            end(payload);
            const auto ctx = context(w);
            try {
                (void)publish_write(w,store(t,ctx),ctx,warehouse->independent_reader());
            } catch (const MetadataError &error) {
                if (error.code != MetadataErrorCode::Conflict) throw;
            }
            row = take(s->lookup_rewrite(t.ns,t.name,request.operation()));
            require(row.has_value(), "rewrite operation disappeared");
        }
        if (!row->conflict.empty()) {
            response.set_state("conflict");
            response.set_conflict(row->conflict);
            return;
        }
        response.set_state(row->state);
        if (row->state != "committed") return;
        std::istringstream payload(row->payload);
        const auto w = metadata_write(payload);
        end(payload);
        const auto ctx = context(w);
        const auto receipt = take(s->receipt(ctx));
        require(receipt.has_value(), "missing durable rewrite receipt");
        const auto record = take(s->seal_record(ctx));
        require(record.has_value(), "missing durable rewrite selection");
        const auto summary = seal_summary(*record);
        uint64_t rows = 0;
        if (summary) rows = summary->rows;
        else {
            const auto files = decode_seal(*record);
            require(files.size() == 1, "invalid durable rewrite selection");
            rows = files.front().rows;
        }
        auto *result = response.mutable_receipt();
        result->set_operation(request.operation());
        result->set_table_id(w.table_id);
        result->set_metadata(receipt->metadata_location);
        result->set_revision(take(s->revision_by_id(w.table_id,receipt->metadata_location)));
        result->set_rows(rows);
    }
    grpc::ServerUnaryReactor *GetRewriteOperation(grpc::CallbackServerContext *context,
        const wire::MetadataRewriteOperationRequest *request, wire::MetadataRewriteOperation *response) override {
        return rpc_server->dispatch(context,[this,request,response] { checked([&] {
            rewrite_operation(*request,*response,false);
        }); },RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *ResumeRewriteOperation(grpc::CallbackServerContext *context,
        const wire::MetadataRewriteOperationRequest *request, wire::MetadataRewriteOperation *response) override {
        return rpc_server->dispatch(context,[this,request,response] { checked([&] {
            rewrite_operation(*request,*response,true);
        }); },RpcDispatch::Control);
    }
    std::mutex auto_rewrite_preview_mutex;
    grpc::ServerUnaryReactor *PreviewRewrite(grpc::CallbackServerContext *context,
        const wire::MetadataRewritePreviewRequest *request, wire::MetadataRewritePreview *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            std::unique_lock auto_scan(auto_rewrite_preview_mutex,std::defer_lock);
            if (!request->has_partition() && !auto_scan.try_lock())
                throw MetadataError(MetadataErrorCode::Conflict,"automatic rewrite preview already running");
            std::shared_lock catalog_guard(catalog_changes);
            const auto minimum = request->minimum_files();
            const auto target = request->target_bytes();
            require(request->ByteSizeLong() <= 16384 &&
                ((request->has_partition() && !minimum && !target) ||
                 (!request->has_partition() && minimum >= 2 && minimum <= metadata_rewrite_file_limit &&
                  target >= 4 && target <= metadata_rewrite_byte_limit)), "invalid rewrite preview policy");
            const auto t = protobuf::from_wire(request->table());
            table_identifier(t);
            if (router->external(t.catalog) || !manager->get(t.catalog).managed)
                throw MetadataError(MetadataErrorCode::Unsupported, "rewrite preview requires a managed internal table");
            const auto mutex = table_lock(t);
            std::shared_lock table_guard(*mutex);
            auto s = store(t);
            const auto head = take(s->GetTableMetadataLocation(t.ns,t.name));
            if (!head) throw MetadataError(MetadataErrorCode::NotFound, "table not found");
            auto table = fixed(t,*head,s);
            auto base = describe(t,*head,"",s,table);
            const auto spec = take(table->spec());
            const auto source = partition_source(*spec,base.schema);
            if (request->has_partition() && (spec->fields().size() != 1 || !bigint_partition(source,base.schema)))
                throw MetadataError(MetadataErrorCode::Unsupported, "numeric rewrite selector requires BIGINT identity");
            require(!request->has_partition() || source, "explicit rewrite partition requires a partitioned table");
            *response->mutable_base() = protobuf::to_wire(base);
            if (request->has_partition()) response->set_partition(request->partition());
            if (base.snapshot <= 0) return;
            if (target) {
                // Preview is speculative. Begin rechecks the exact snapshot and
                // inputs; a concurrent expiry can make this preview retry.
                table_guard.unlock();
                catalog_guard.unlock();
            }

            auto builder = take(table->NewScan());
            builder->UseSnapshot(base.snapshot).Project(take(table->schema()));
            if (request->has_partition()) {
                const auto field = std::find_if(base.schema.begin(),base.schema.end(),
                    [source](const auto &column) { return column.id == source; });
                builder->Filter(ice::Expressions::Equal(field->name, ice::Literal::Long(request->partition())));
            }
            using Candidates = std::vector<const ice::DataFile *>;
            const auto tasks = take(take(builder->Build())->PlanFiles());
            using PartitionKey = std::pair<int32_t, RewritePartitionValues>;
            std::map<PartitionKey, Candidates> groups;
            const auto limit = target ? target : metadata_rewrite_byte_limit;
            const auto small_file_limit = target ? target * 3 / 4 : limit / 2;
            for (const auto &task : tasks) {
                const auto &file = *task->data_file();
                if (!task->delete_files().empty() || file.file_format != ice::FileFormatType::kParquet ||
                    file.partition_spec_id != spec->spec_id() || file.record_count <= 0 ||
                    file.file_size_in_bytes <= 0 || uint64_t(file.file_size_in_bytes) > small_file_limit ||
                    file.file_path.size() > 4096)
                    continue;
                if (request->has_partition() && file_partition_value(file) != request->partition()) continue;
                groups[{spec->spec_id(), rewrite_partition_values(file.partition)}].push_back(&file);
            }
            Candidates selected;
            uint64_t selected_bytes = 0;
            auto consider = [&](Candidates &group, uint64_t bytes) {
                if (group.size() < 2 || (target && group.size() < minimum && bytes < small_file_limit)) return;
                if (group.size() < selected.size()) return;
                if (group.size() == selected.size() &&
                    (bytes < selected_bytes || (bytes == selected_bytes && group.front()->file_path >= selected.front()->file_path))) return;
                selected = std::move(group);
                selected_bytes = bytes;
            };
            for (auto &entry : groups) {
                auto &files = entry.second;
                std::sort(files.begin(),files.end(),[](const auto *left, const auto *right) {
                    return std::tie(left->file_size_in_bytes,left->file_path) <
                           std::tie(right->file_size_in_bytes,right->file_path);
                });
                if (!target) {
                    uint64_t bytes = 0;
                    Candidates group;
                    for (const auto *file : files) {
                        const auto size = uint64_t(file->file_size_in_bytes);
                        if (size > limit - bytes || group.size() == metadata_rewrite_file_limit) break;
                        bytes += size;
                        group.push_back(file);
                    }
                    consider(group,bytes);
                    continue;
                }
                // Pack larger candidates first. Index open groups by remaining
                // space so a smaller file can fill an earlier group.
                std::vector<Candidates> bins;
                std::multimap<uint64_t,size_t> remaining;
                for (auto it = files.rbegin(); it != files.rend(); ++it) {
                    const auto *file = *it;
                    const auto size = uint64_t(file->file_size_in_bytes);
                    auto space = remaining.lower_bound(size);
                    uint64_t free = limit;
                    size_t bin = bins.size();
                    if (space == remaining.end()) {
                        bins.emplace_back();
                    } else {
                        free = space->first;
                        bin = space->second;
                        remaining.erase(space);
                    }
                    auto &group = bins[bin];
                    group.push_back(file);
                    if (group.size() == metadata_rewrite_file_limit || free == size)
                        consider(group,limit - (free - size));
                    else
                        remaining.emplace(free - size,bin);
                }
                for (const auto &[free, bin] : remaining)
                    consider(bins[bin],limit - free);
            }
            if (!selected.empty() && spec->fields().size() == 1 && bigint_partition(source,base.schema)) {
                // The existing managed writer carries the selected identity value.
                const auto values = selected.front()->partition.values();
                const auto *value = values.size() == 1 ? std::get_if<int64_t>(&values.front().value()) : nullptr;
                require(value || (values.size() == 1 && values.front().IsNull()),
                    "rewrite group cannot be represented by the managed writer");
                if (value) response->set_partition(*value);
            }
            for (const auto &file : selected) {
                auto *output = response->add_files();
                output->set_path(file->file_path);
                output->set_bytes(file->file_size_in_bytes);
                output->set_rows(file->record_count);
            }
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *CountDataRewriteChecks(grpc::CallbackServerContext *context,
        const wire::MetadataDataRewriteCountRequest *request, wire::MetadataDataRewriteCount *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong() <= 65536 && request->scopes_size() <= 512,
                    "invalid data rewrite count scope");
            std::shared_lock catalog_guard(catalog_changes);
            std::map<std::string,std::unique_ptr<SqliteStore>> stores;
            uint64_t total = 0;
            for (const auto &scope : request->scopes()) {
                identifier(scope.catalog());
                identifier(scope.ns());
                if (!scope.name().empty()) identifier(scope.name());
                auto &checks = stores[scope.catalog()];
                if (!checks) {
                    require(!router->external(scope.catalog()),"data rewrite counts require a managed internal catalog");
                    const auto catalog = manager->get(scope.catalog());
                    require(catalog.managed,"data rewrite counts require a managed internal catalog");
                    checks = std::make_unique<SqliteStore>(database,catalog.id);
                    take(checks->Initialize());
                }
                total += take(checks->count_data_rewrite_checks(scope.ns(),scope.name()));
            }
            response->set_tables(total);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *ListDataRewriteChecks(grpc::CallbackServerContext *context,
        const wire::MetadataDataRewriteChecksRequest *request, wire::MetadataDataRewriteChecks *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong() <= 16384 && request->limit() >= 1 && request->limit() <= 128,
                    "invalid data rewrite check page");
            identifier(request->catalog());
            identifier(request->ns());
            if (!request->after().empty()) identifier(request->after());
            std::shared_lock catalog_guard(catalog_changes);
            require(!router->external(request->catalog()),
                    "data rewrite checks require a managed internal catalog");
            const auto catalog = manager->get(request->catalog());
            require(catalog.managed,"data rewrite checks require a managed internal catalog");
            SqliteStore checks(database,catalog.id);
            take(checks.Initialize());
            for (const auto &check : take(checks.data_rewrite_checks(request->ns(),request->after(),request->limit()))) {
                auto *item = response->add_checks();
                *item->mutable_table() = protobuf::to_wire(MetadataTable{request->catalog(),check.ns,check.table});
                item->set_table_id(check.table_id);
                item->set_metadata(check.base);
            }
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *FinishDataRewriteCheck(grpc::CallbackServerContext *context,
        const wire::MetadataDataRewriteCheck *request, wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong() <= 16384 && !request->table_id().empty() && !request->metadata().empty(),
                    "invalid data rewrite check acknowledgement");
            const auto table = protobuf::from_wire(request->table());
            table_identifier(table);
            std::shared_lock catalog_guard(catalog_changes);
            require(!router->external(table.catalog) && manager->get(table.catalog).managed,
                    "data rewrite checks require a managed internal catalog");
            take(store(table)->finish_data_rewrite_check({request->table_id(),table.ns,table.name,request->metadata()}));
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *PreviewExpiration(grpc::CallbackServerContext *context,const wire::MetadataExpirationRequest *request,wire::MetadataExpirationPreview *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            std::shared_lock catalog_guard(catalog_changes);
            require(request->ByteSizeLong()<=1024*1024 && request->older_than_ms()>0 && request->retain_last()>0,"invalid expiration preview");
            auto t=protobuf::from_wire(request->table());table_identifier(t);
            if(router->external(t.catalog))throw MetadataError(MetadataErrorCode::Unsupported,"external table expiration is not supported");
            require(manager->get(t.catalog).managed,"expiration requires an internal managed table");
            auto s=store(t);auto head=take(s->GetTableMetadataLocation(t.ns,t.name));require(head.has_value(),"table not found");
            auto table=fixed(t,*head,s);auto expiration=take(table->NewExpireSnapshots());
            expiration->ExpireOlderThan(request->older_than_ms()).RetainLast(request->retain_last());
            auto preview=take(expiration->Apply());response->set_metadata(*head);
            for(auto id:preview.snapshot_ids_to_remove)response->add_expired_snapshots(id);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *ExpireSnapshots(grpc::CallbackServerContext *context,const wire::MetadataExpirationRequest *request,wire::MetadataMaintenanceResult *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            std::shared_lock catalog_guard(catalog_changes);
            require(request->ByteSizeLong()<=1024*1024,"expiration request too large");
            auto t=protobuf::from_wire(request->table());table_identifier(t);identifier(request->operation());
            require(request->older_than_ms()>0 && request->retain_last()>0 && request->retain_metadata()>=2,"invalid expiration policy");
            if(router->external(t.catalog))throw MetadataError(MetadataErrorCode::Unsupported,"external table expiration is not supported");
            require(manager->get(t.catalog).managed,"expiration requires an internal managed table");
            auto s=store(t);auto table_id=take(s->table_identity(t.ns,t.name));
            std::ostringstream payload;payload<<"LEMO_EXPIRE "<<request->older_than_ms()<<' '<<request->retain_last()<<' '<<request->retain_metadata();
            take(s->enqueue_maintenance({request->operation(),payload.str(),table_id,t.ns,t.name},request->expected_metadata()));
            maintenance_wake.notify_one();auto result=maintenance_status(t,request->operation());
            response->set_state(result.state);response->set_metadata(result.metadata);response->set_error(result.error);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *MaintenanceStatus(grpc::CallbackServerContext *context,const wire::MetadataMaintenanceRequest *request,wire::MetadataMaintenanceResult *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            std::shared_lock catalog_guard(catalog_changes);
            require(request->ByteSizeLong()<=1024*1024,"maintenance request too large");auto t=protobuf::from_wire(request->table());table_identifier(t);identifier(request->operation());
            auto result=maintenance_status(t,request->operation());response->set_state(result.state);response->set_metadata(result.metadata);response->set_error(result.error);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DescribeLayout(grpc::CallbackServerContext *context,const wire::MetadataLayoutRequest *request,wire::MetadataTableDescription *response) override {
        return rpc_server->dispatch(context,[this,context,request,response]{checked([&]{
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            Command call;call.action="table-layout";call.table=protobuf::from_wire(request->table());call.root=request->metadata_uri();
            *response=protobuf::to_wire(execute(call, observation_check(context)).table);
        });});
    }
    static std::function<void()> observation_check(grpc::CallbackServerContext *context) {
        return [context] {
            if (context->IsCancelled())
                throw RpcStatusError({grpc::StatusCode::CANCELLED, "metadata observation cancelled"});
        };
    }
    static RpcStatusError rpc_error(const MetadataError &error) {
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

    grpc::ServerUnaryReactor *ListCatalogs(grpc::CallbackServerContext *context,const wire::Empty *request,wire::CatalogsResponse *response) override {
        return rpc_server->dispatch(context,[this,context,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="catalogs";
            const auto value=execute(call, observation_check(context));for(const auto &item:value.catalogs)*response->add_catalogs()=protobuf::to_wire(item);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DescribeCatalog(grpc::CallbackServerContext *context,const wire::MetadataName *request,wire::MetadataCatalogDescription *response) override {
        return rpc_server->dispatch(context,[this,context,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="catalog-describe";call.name=request->name();
            const auto value=execute(call, observation_check(context));*response=protobuf::to_wire(value.catalog);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *ListNamespaces(grpc::CallbackServerContext *context,const wire::MetadataName *request,wire::NamespacesResponse *response) override {
        return rpc_server->dispatch(context,[this,context,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="namespaces";call.name=request->name();
            const auto value=execute(call, observation_check(context));for(const auto &item:value.namespaces)*response->add_namespaces()=protobuf::to_wire(item);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DescribeNamespace(grpc::CallbackServerContext *context,const wire::MetadataNamespaceRequest *request,wire::MetadataNamespace *response) override {
        return rpc_server->dispatch(context,[this,context,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="namespace-describe";call.name=request->catalog();call.ns=request->ns();
            const auto value=execute(call, observation_check(context));*response=protobuf::to_wire(value.database);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *ListTables(grpc::CallbackServerContext *context,const wire::MetadataNamespaceRequest *request,wire::TablesResponse *response) override {
        return rpc_server->dispatch(context,[this,context,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="tables";call.name=request->catalog();call.ns=request->ns();
            const auto value=execute(call, observation_check(context));for(const auto &item:value.tables)*response->add_tables()=protobuf::to_wire(item);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DescribeTable(grpc::CallbackServerContext *context,const wire::MetadataTable *request,wire::MetadataTableDescription *response) override {
        return rpc_server->dispatch(context,[this,context,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="table-describe";call.table=protobuf::from_wire(*request);
            const auto value=execute(call, observation_check(context));*response=protobuf::to_wire(value.table);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DescribeTableVersion(grpc::CallbackServerContext *context,const wire::MetadataDescribeVersionRequest *request,wire::MetadataTableDescription *response) override {
        return rpc_server->dispatch(context,[this,context,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            require(!request->metadata_uri().empty(),"missing description metadata URI");
            Command call;call.action="table-describe";call.table=protobuf::from_wire(request->table());call.root=request->metadata_uri();
            *response=protobuf::to_wire(execute(call, observation_check(context)).table);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *TableExists(grpc::CallbackServerContext *context,const wire::MetadataTable *request,wire::BoolResponse *response) override {
        return rpc_server->dispatch(context,[this,context,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="table-exists";call.table=protobuf::from_wire(*request);
            const auto value=execute(call, observation_check(context));response->set_value(value.exists);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *CreateCatalog(grpc::CallbackServerContext *context,const wire::MetadataCatalogOperation *request,wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            Command call;call.action="manage";call.operation=request->operation();call.management_action="catalog-create";call.name=request->catalog();
            execute(call);
        });});
    }
    grpc::ServerUnaryReactor *RenameCatalog(grpc::CallbackServerContext *context,const wire::MetadataRenameRequest *request,wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            Command call;call.action="manage";call.operation=request->operation();call.management_action="catalog-rename";call.name=request->catalog();call.ns=request->replacement();
            execute(call);
        });});
    }
    grpc::ServerUnaryReactor *DropCatalog(grpc::CallbackServerContext *context,const wire::MetadataCatalogOperation *request,wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            Command call;call.action="manage";call.operation=request->operation();call.management_action="catalog-drop";call.name=request->catalog();
            execute(call);
        });});
    }
    grpc::ServerUnaryReactor *CreateNamespace(grpc::CallbackServerContext *context,const wire::MetadataNamespaceProperties *request,wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            Command call;call.action="manage";call.operation=request->operation();call.management_action="namespace-create";call.name=request->catalog();call.ns=request->ns();for(const auto &item:request->properties())call.properties.emplace(item.first,item.second);
            execute(call);
        });});
    }
    grpc::ServerUnaryReactor *ReplaceNamespaceProperties(grpc::CallbackServerContext *context,const wire::MetadataNamespaceProperties *request,wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            Command call;call.action="manage";call.operation=request->operation();call.management_action="namespace-replace";call.name=request->catalog();call.ns=request->ns();for(const auto &item:request->properties())call.properties.emplace(item.first,item.second);
            execute(call);
        });});
    }
    grpc::ServerUnaryReactor *DropNamespace(grpc::CallbackServerContext *context,const wire::MetadataNamespaceOperation *request,wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            Command call;call.action="manage";call.operation=request->operation();call.management_action="namespace-drop";call.name=request->catalog();call.ns=request->ns();
            execute(call);
        });});
    }
    grpc::ServerUnaryReactor *AttachCatalog(grpc::CallbackServerContext *context,const wire::MetadataAttachmentRequest *request,wire::Empty *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="catalog-attach";call.operation=request->operation();call.name=request->name();call.connector=request->connector();call.root=request->root();
            const auto value=execute(call);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DetachCatalog(grpc::CallbackServerContext *context,const wire::MetadataDetachRequest *request,wire::Empty *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="catalog-detach";call.operation=request->operation();call.name=request->name();
            const auto value=execute(call);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *RefreshCatalog(grpc::CallbackServerContext *context,const wire::MetadataName *request,wire::Empty *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="catalog-refresh";call.name=request->name();
            const auto value=execute(call);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *CreateTable(grpc::CallbackServerContext *context,const wire::MetadataCreateRequest *request,wire::MetadataRead *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="create";call.table=protobuf::from_wire(request->table());call.operation=request->operation();for(const auto &field:request->schema())call.schema.push_back(protobuf::from_wire(field));
            const auto value=execute(call);*response=protobuf::to_wire(value.read);
        });},RpcDispatch::Control);
    }
    ViewMetadata read_view_definition(const SqliteStore::ViewHead &head,
            const std::shared_ptr<SqliteStore> &catalog_store) {
        OwnedIO io(root, warehouse->independent_reader(), catalog_store);
        auto metadata = take(ViewMetadata::Read(io, head.metadata_location));
        if (metadata.uuid() != head.view_id)
            throw MetadataError(MetadataErrorCode::IO, "view metadata identity differs from catalog head");
        return metadata;
    }

    void write_view_response(wire::MetadataViewSnapshot &response, const std::string &location,
            const ViewMetadata &metadata, bool typed = false) {
        response.set_view_id(metadata.uuid());
        response.set_metadata(location);
        if (typed) write_current_view_version(*response.mutable_current(), metadata);
        else response.set_document(take(metadata.Serialize()));
        require(response.ByteSizeLong() <= 8 * 1024 * 1024, "view response exceeds metadata limit");
    }

    void write_current_view_version(wire::MetadataViewCurrentVersion &current, const ViewMetadata &metadata) {
        const auto &document = metadata.document();
        const auto version_id = document.at("current-version-id").get<int32_t>();
        const auto &versions = document.at("versions");
        const auto version = std::find_if(versions.begin(), versions.end(), [&](const auto &candidate) {
            return candidate.at("version-id") == version_id;
        });
        require(version != versions.end(), "view current version missing");
        const auto &schemas = document.at("schemas");
        const auto schema_json = std::find_if(schemas.begin(), schemas.end(), [&](const auto &candidate) {
            return candidate.at("schema-id") == version->at("schema-id");
        });
        require(schema_json != schemas.end(), "view current schema missing");
        current.set_version_id(version_id);
        current.set_timestamp_ms(version->at("timestamp-ms").get<int64_t>());
        for (const auto &field : iceberg_public_schema(*take(ice::SchemaFromJson(*schema_json))))
            *current.add_schema() = protobuf::to_wire(field);
        if (document.contains("properties")) {
            const auto &properties = document.at("properties");
            for (auto property = properties.begin(); property != properties.end(); ++property)
                (*current.mutable_properties())[property.key()] = property->get<std::string>();
        }
        if (version->contains("default-catalog"))
            current.set_default_catalog(version->at("default-catalog").get<std::string>());
        for (const auto &part : version->at("default-namespace"))
            current.add_default_namespace(part.get<std::string>());
        for (const auto &sql : version->at("representations")) {
            auto &representation = *current.add_representations();
            representation.set_dialect(sql.at("dialect").get<std::string>());
            representation.set_sql(sql.at("sql").get<std::string>());
        }
    }

    grpc::ServerUnaryReactor *load_view_response(grpc::CallbackServerContext *context, const wire::MetadataTable *request,
            wire::MetadataViewSnapshot *response, bool typed) {
        return rpc_server->dispatch(context, [this, request, response, typed] { checked([&] {
            require(request->ByteSizeLong() <= 8 * 1024 * 1024, "metadata request too large");
            const auto view = protobuf::from_wire(*request);
            std::shared_lock catalog_guard(catalog_changes);
            if (router->external(view.catalog))
                throw MetadataError(MetadataErrorCode::Unsupported, "attached catalogs do not expose view operations");
            const auto catalog_store = store(view);
            const auto head = take(catalog_store->LoadViewHead(view.ns, view.name));
            if (!head) throw MetadataError(MetadataErrorCode::NotFound, "view not found");
            write_view_response(*response, head->metadata_location, read_view_definition(*head, catalog_store), typed);
        }); }, RpcDispatch::Control);
    }

    grpc::ServerUnaryReactor *LoadView(grpc::CallbackServerContext *context, const wire::MetadataTable *request,
            wire::MetadataViewSnapshot *response) override {
        return load_view_response(context, request, response, false);
    }

    grpc::ServerUnaryReactor *LoadCurrentView(grpc::CallbackServerContext *context, const wire::MetadataTable *request,
            wire::MetadataViewSnapshot *response) override {
        return load_view_response(context, request, response, true);
    }

    grpc::ServerUnaryReactor *CommitViewDefinition(grpc::CallbackServerContext *context, const wire::MetadataViewCommit *request,
            wire::MetadataViewSnapshot *response) override {
        return rpc_server->dispatch(context, [this, request, response] { checked([&] {
            require(request->has_view() && request->ByteSizeLong() <= 8 * 1024 * 1024, "invalid view request size or target");
            require(request->has_expected_view_id() == request->has_expected_metadata() &&
                (!request->has_expected_view_id() || (!request->expected_view_id().empty() && !request->expected_metadata().empty())),
                "view replacement requires the expected identity and metadata");
            const auto view = protobuf::from_wire(request->view());
            std::shared_lock catalog_guard(catalog_changes);
            if (router->external(view.catalog) || !manager->get(view.catalog).managed)
                throw MetadataError(MetadataErrorCode::Unsupported, "view publication requires a managed catalog");
            const auto catalog_store = store(view);
            const auto mutex = table_lock(view);
            std::unique_lock view_guard(*mutex);
            Schema schema;
            for (const auto &field : request->schema()) {
                const auto column = protobuf::from_wire(field);
                require(column.id <= static_cast<uint32_t>(std::numeric_limits<int32_t>::max()),
                    "view field ID exceeds the Iceberg integer range");
                schema.push_back(column);
            }
            validate_schema(schema);
            ViewMetadata::Definition definition{request->dialect(), request->sql(), {},
                {request->default_namespace().begin(), request->default_namespace().end()}, {},
                static_cast<int64_t>(durable_metadata::now_ms())};
            if (request->has_default_catalog()) definition.default_catalog = request->default_catalog();
            MetadataProperties properties;
            for (const auto &[key, value] : request->properties()) properties.emplace(key, value);
            auto update = ViewMetadata::PropertyUpdate::Merge;
            switch (request->property_update()) {
            case wire::MetadataViewCommit::MERGE: break;
            case wire::MetadataViewCommit::REPLACE: update = ViewMetadata::PropertyUpdate::Replace; break;
            case wire::MetadataViewCommit::REFRESH_DEFINITION: update = ViewMetadata::PropertyUpdate::RefreshDefinition; break;
            default: throw MetadataError(MetadataErrorCode::Validation, "unknown view property update mode");
            }
            const auto head = take(catalog_store->LoadViewHead(view.ns, view.name));
            const auto new_definition = [&]() -> ViewMetadata {
                if (request->has_expected_metadata()) {
                    if (!head || head->view_id != request->expected_view_id() ||
                            head->metadata_location != request->expected_metadata())
                        throw MetadataError(MetadataErrorCode::Conflict, "view metadata base changed");
                    return take(read_view_definition(*head, catalog_store).Replace(*ice_schema(schema), definition, properties, update));
                }
                if (head || take(catalog_store->TableExists(view.ns, view.name)))
                    throw MetadataError(MetadataErrorCode::Conflict, "catalog name already exists");
                if (take(catalog_store->GetNamespaceProperties(view.ns)).empty())
                    throw MetadataError(MetadataErrorCode::NotFound, "view namespace does not exist");
                const auto uuid = ice::Uuid::GenerateV4().ToString();
                const auto location = warehouse->location() + "/" + manager->get(view.catalog).id + "/.views/" + uuid;
                return take(ViewMetadata::Create(uuid, location, *ice_schema(schema), definition, properties));
            }();
            const auto location = warehouse->location() + "/" + manager->get(view.catalog).id + "/.views/" +
                new_definition.uuid();
            if (new_definition.document().at("location") != location)
                throw MetadataError(MetadataErrorCode::IO, "view metadata location differs from the managed view root");
            const auto file = location + "/metadata/" + ice::Uuid::GenerateV4().ToString() + ".metadata.json";
            warehouse->check(file);
            write_view_response(*response, file, new_definition);
            if (!warehouse->remote()) durable_directories(fs::path(file).parent_path(), root);
            const auto expected = request->has_expected_metadata()
                ? std::optional<std::string_view>{request->expected_metadata()} : std::nullopt;
            take(lemo::metadata::CommitViewDefinition(*warehouse, *catalog_store, view.ns, view.name, file, new_definition, expected));
        }); }, RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *BeginReadTransaction(grpc::CallbackServerContext *context,const wire::MetadataBeginReadTransactionRequest *request,wire::MetadataRead *response) override {
        return rpc_server->dispatch(context,[this,context,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="begin-read";call.table=protobuf::from_wire(request->table());call.transaction_id=request->transaction_id();call.revision=request->revision();call.expected_id=request->expected_table_id();
            if (request->has_integer_equality())
                call.equality = MetadataIntegerEquality{request->integer_equality().field_id(), request->integer_equality().value()};
            call.snapshot_only = request->snapshot_only();
            const auto value=execute(call,[context] {
                if(context->IsCancelled())
                    throw RpcStatusError({grpc::StatusCode::CANCELLED,"metadata read acquisition cancelled before start"});
            });*response=protobuf::to_wire(value.read);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *CommitReadTransaction(grpc::CallbackServerContext *context,const wire::MetadataReadTransactionRequest *request,wire::Empty *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="commit-read";call.table=protobuf::from_wire(request->table());call.transaction_id=request->transaction_id();
            (void)execute(call);
        });},RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *AbortReadTransaction(grpc::CallbackServerContext *context,const wire::MetadataReadTransactionRequest *request,wire::Empty *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="abort-read";call.table=protobuf::from_wire(request->table());call.transaction_id=request->transaction_id();
            (void)execute(call);
        });},RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *CancelReadAcquisition(grpc::CallbackServerContext *context,const wire::MetadataReadTransactionRequest *request,wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            Command call;call.action="cancel-read";call.table=protobuf::from_wire(request->table());
            call.transaction_id=request->transaction_id();(void)execute(call);
        });},RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *BindAttemptUploadInode(grpc::CallbackServerContext *context,
        const wire::MetadataUploadInode *request, wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=16384 && !request->worker().empty() &&
                    request->file_id()>16384 && request->file_id()<=9007199254740991ULL,
                    "invalid managed upload inode binding");
            const auto &root=request->root();
            require(warehouse->remote() && root.ends_with(".parquet") &&
                    (root.ends_with("-file-0.parquet") || request->path() == root),
                    "invalid upload Attempt root or file");
            warehouse->check(root);
            warehouse->check(request->path());
            const auto inode=std::to_string(request->file_id());
            require(warehouse->identity(request->path()).ends_with(":"+inode),
                    "HDFS CREATE inode differs from warehouse identity");
            std::shared_lock guard(catalog_changes);
            for(const auto &catalog:manager->list()) {
                if(!catalog.managed || !root.starts_with(warehouse->location()+"/"+catalog.id+"/.tables/"))continue;
                SqliteStore owner(database,catalog.id);
                take(owner.Initialize());
                if(take(owner.bind_partition_upload_inode(root,request->worker(),request->path(),
                                                           inode)))return;
                break;
            }
            throw MetadataError(MetadataErrorCode::NotFound,"upload has no registered intent");
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *RegisterAttemptUploads(grpc::CallbackServerContext *context,
        const wire::MetadataUploadIntent *request, wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024 && request->files_size()>0 &&
                    request->files_size()<=10000 && !request->worker().empty() &&
                    request->worker().size()<=1024 && request->worker().find('\0')==std::string::npos,
                    "invalid managed upload inventory");
            const auto &root_uri=request->root();
            const bool partitioned = root_uri.ends_with("-file-0.parquet");
            require(warehouse->remote() && root_uri.ends_with(".parquet") &&
                    (partitioned || request->files_size() == 1), "invalid upload Attempt root or inventory");
            warehouse->check(root_uri);
            const auto prefix = partitioned ?
                root_uri.substr(0, root_uri.size() - std::string_view("0.parquet").size()) : std::string{};
            const auto &first=request->files(0);
            std::vector<SqliteStore::Object> files;
            for(int index=0;index<request->files_size();++index) {
                const auto &file=request->files(index);
                require(!file.has_position_delete(), "upload intent does not carry a position delete role");
                const auto expected_path = partitioned ? prefix + std::to_string(index) + ".parquet" : root_uri;
                require(file.path() == expected_path &&
                        file.query()==first.query() && file.stage()==first.stage() && file.task()==first.task() &&
                        file.attempt()==first.attempt() && file.bytes()>0 && file.bytes()<=INT64_MAX &&
                        file.sha256().size()==64 && file.sha256().find_first_not_of("0123456789abcdef")==std::string::npos,
                        "invalid registered upload file");
                files.push_back({file.path(),static_cast<int64_t>(file.bytes()),file.sha256()});
            }
            std::shared_lock guard(catalog_changes);
            for(const auto &catalog:manager->list()) {
                if(!catalog.managed || !root_uri.starts_with(warehouse->location()+"/"+catalog.id+"/.tables/"))continue;
                SqliteStore owner(database,catalog.id);
                take(owner.Initialize());
                if(take(owner.reserve_partition_uploads(root_uri,request->worker(),files)))return;
                break;
            }
            throw MetadataError(MetadataErrorCode::NotFound,"upload Attempt has no dispatch registration");
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *RecordWriteAttempt(grpc::CallbackServerContext *context,
        const wire::MetadataWriteAttempt *request, wire::Empty *) override {
        return rpc_server->dispatch(context,[this,request] {checked([&] {
            require(request->ByteSizeLong()<=(request->partitioned()?8*1024*1024:1024*1024) &&
                    request->has_write() && request->has_file(),
                    "invalid write Attempt request");
            Command call;
            call.action="write-attempt";
            call.write=protobuf::from_wire(request->write());
            call.files.push_back(protobuf::from_wire(request->file()));
            call.worker=request->worker();
            call.previous_worker=request->previous_worker();
            call.attempt_closed=request->closed();
            call.partition_attempt=request->partitioned();
            for(const auto &file:request->closed_files())call.files.push_back(protobuf::from_wire(file));
            (void)execute(call);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *SealWrite(grpc::CallbackServerContext *context,const wire::MetadataSealRequest *request,wire::Empty *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong() <= metadata_seal_request_limit, "SealWrite request too large (limit 8 MiB)");
            Command call;
            call.action = "seal";
            call.write = protobuf::from_wire(request->write());
            for (const auto &file : request->files()) call.files.push_back(protobuf::from_wire(file));
            const auto value=execute(call);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *BeginWrite(grpc::CallbackServerContext *context,const wire::MetadataWrite *request,wire::Empty *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="begin";call.write=protobuf::from_wire(*request);
            const auto value=execute(call);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *CommitWrite(grpc::CallbackServerContext *context,const wire::MetadataWrite *request,wire::MetadataRead *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="commit";call.write=protobuf::from_wire(*request);
            const auto value=execute(call);*response=protobuf::to_wire(value.read);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *LookupWriteReceipt(grpc::CallbackServerContext *context,
        const wire::WriteReceiptRequest *request, wire::WriteReceiptResponse *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            const auto &operation = request->operation();
            require(request->ByteSizeLong() <= 1024 && request->principal().empty() &&
                valid_pg_receipt_operation(operation),
                "invalid scoped write operation");
            const auto record = take(receipt_reader->lookup_write_receipt(operation));
            if (!record) { response->set_state("unknown"); return; }
            response->set_state(record->state);
            if (record->state != "committed") return;
            require(!record->metadata.empty() && record->revision > 0, "missing durable write receipt");
            const auto summary = seal_summary(record->selected);
            const auto rows = summary ? summary->rows : selected_row_count(decode_seal(record->selected));
            auto *receipt = response->mutable_receipt();
            receipt->set_operation(operation);
            receipt->set_table_id(record->table_id);
            receipt->set_metadata(record->metadata);
            receipt->set_revision(record->revision);
            receipt->set_rows(record->deleted_rows.value_or(rows));
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *WriteStatus(grpc::CallbackServerContext *context,const wire::MetadataWrite *request,wire::Ack *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="status";call.write=protobuf::from_wire(*request);
            const auto value=execute(call);response->set_state(value.state);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *AbortUnsealedRewrite(grpc::CallbackServerContext *context,
        const wire::MetadataWrite *request, wire::Ack *response) override {
        return rpc_server->dispatch(context,[this,request,response] { checked([&] {
            require(request->ByteSizeLong() <= 1024*1024, "rewrite request too large");
            Command call;
            call.action = "abort-unsealed-rewrite";
            call.write = protobuf::from_wire(*request);
            response->set_state(execute(call).state);
        }); },RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *AbortWrite(grpc::CallbackServerContext *context,const wire::MetadataWrite *request,wire::Ack *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="abort";call.write=protobuf::from_wire(*request);
            const auto value=execute(call);response->set_state(value.state);
        });},RpcDispatch::Lifecycle);
    }
    grpc::ServerUnaryReactor *ReclaimWrite(grpc::CallbackServerContext *context,const wire::MetadataWrite *request,wire::Ack *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="reclaim";call.write=protobuf::from_wire(*request);
            const auto value=execute(call);response->set_state(value.state);
        });},RpcDispatch::Control);
    }

};
Service::Service(fs::path root, std::function<void(bool)> observer,
                 std::function<void(const std::string &)> read_observer, std::string hudi_bridge)
    : impl_(std::make_unique<Impl>(std::move(root), std::move(observer), std::move(read_observer),std::move(hudi_bridge))) {}
Service::~Service() = default;
void Service::install_rpc(NetworkServer &server) {
    if(impl_->rpc_server)throw std::invalid_argument("metadata RPC already installed");
    impl_->rpc_server=&server;server.add_service(impl_.get());
}
} // namespace lemo::metadata
