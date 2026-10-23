#include "service.hpp"
#include "../../catalog/iceberg/sqlite_store.hpp"
#include "../../catalog/iceberg/catalog_manager.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <iceberg/arrow/arrow_io_internal.h>
#include <iceberg/avro/avro_register.h>
#include <iceberg/catalog/sql/sql_catalog.h>
#include <iceberg/data_table_scan.h>
#include <iceberg/expression/expressions.h>
#include <iceberg/manifest/manifest_entry.h>
#include <iceberg/partition_spec.h>
#include <iceberg/schema.h>
#include <iceberg/sort_order.h>
#include <iceberg/table.h>
#include <iceberg/table_identifier.h>
#include <iceberg/table_metadata.h>
#include <iceberg/transaction.h>
#include <iceberg/transform.h>
#include <iceberg/type.h>
#include <iceberg/update/fast_append.h>
#include <iceberg/update/merge_append.h>
#include <iceberg/update/overwrite_files.h>
#include <iceberg/util/macros.h>
#include <parquet/file_reader.h>
#include <parquet/arrow/reader.h>
#include <parquet/statistics.h>
#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>
#include <iomanip>
#include <sstream>
#include <mutex>
#include <set>
#include <fstream>

namespace cspark::metadata {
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
std::string read_text(std::istream &in) {
    std::string s;
    require(bool(in >> std::quoted(s)) && s.size() <= 16384 && s.find('\0') == s.npos, "invalid text");
    return s;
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
ice::TableIdentifier table_identifier(const MetadataTable &t) {
    identifier(t.catalog);
    identifier(t.ns);
    identifier(t.name);
    return {{{t.ns}}, t.name};
}
std::shared_ptr<ice::Type> ice_type(const DataType &t) {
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
    default:
        throw std::runtime_error("DECIMAL and nested types not supported by this SQL bridge");
    }
}
std::shared_ptr<ice::Schema> ice_schema(const Schema &schema) {
    std::vector<ice::SchemaField> fields;
    for (const auto &f : schema)
        fields.emplace_back(f.id, f.name, ice_type(f.type), f.nullable);
    return std::make_shared<ice::Schema>(std::move(fields), 0);
}
Schema public_schema(const ice::Schema &schema) {
    Schema result;
    for (const auto &f : schema.fields()) {
        DataType t;
        switch (f.type()->type_id()) {
        case ice::TypeId::kLong:
            t.kind = TypeKind::BigInt;
            break;
        case ice::TypeId::kInt:
            t.kind = TypeKind::Integer;
            break;
        case ice::TypeId::kBoolean:
            t.kind = TypeKind::Boolean;
            break;
        case ice::TypeId::kString:
            t.kind = TypeKind::Varchar;
            break;
        case ice::TypeId::kDate:
            t.kind = TypeKind::Date;
            break;
        default:
            throw std::runtime_error("unsupported Iceberg type");
        }
        result.push_back({static_cast<uint32_t>(f.field_id()), std::string(f.name()), t, f.optional()});
    }
    validate_schema(result);
    return result;
}
// All Iceberg-created objects pass through this gate. Automatic deletion is
// denied; explicit reclaim below requires a durable abort and matching receipt.
class OwnedIO final : public ice::FileIO {
  public:
    OwnedIO(fs::path root, std::shared_ptr<SqliteStore> store, std::optional<CommitContext> ctx = {})
        : root_(std::move(root)), store_(std::move(store)), ctx_(std::move(ctx)),
          base_(ice::arrow::ArrowFileSystemFileIO::MakeLocalFileIO()) {}
    fs::path checked(const std::string &name) {
        fs::path p(name);
        require(p.is_absolute() && p.lexically_normal() == p, "noncanonical local object");
        const auto parent = fs::weakly_canonical(p.parent_path());
        const auto rel = parent.lexically_relative(root_);
        require(!rel.empty() && *rel.begin() != ".." && !fs::is_symlink(p), "object outside managed root");
        return p;
    }
    ice::Result<std::unique_ptr<ice::InputFile>> NewInputFile(std::string name) override {
        try {
            checked(name);
            return base_->NewInputFile(std::move(name));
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
                sync_file(path_);
                sync_dir(fs::path(path_).parent_path());
                auto f = fingerprint_local_file(path_);
                take(io_.store_->acknowledge_object(*io_.ctx_, path_, f.bytes, f.sha256));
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
                require(!fs::exists(path_), "immutable object already exists");
                take(io_.store_->reserve_object(*io_.ctx_, path_));
                durable_directories(fs::path(path_).parent_path(), io_.root_);
                auto output = take(io_.base_->NewOutputFile(path_));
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
    std::shared_ptr<SqliteStore> store_;
    std::optional<CommitContext> ctx_;
    std::unique_ptr<ice::FileIO> base_;
};
std::shared_ptr<ice::DataFile> validate_parquet(const fs::path &path, const MetadataFile &f,
                                                const Schema &schema) {
    auto fingerprint = fingerprint_local_file(path);
    require(fingerprint.bytes == f.bytes && fingerprint.sha256 == f.sha256,
            "selected output content changed");
    ::parquet::arrow::FileReaderBuilder reader;
    auto opened = reader.OpenFile(path.string(), false);
    require(opened.ok(), "invalid Parquet footer: " + opened.ToString());
    auto md = reader.raw_reader()->metadata();
    auto ps = md->schema();
    require(md->num_rows() >= 0 && static_cast<uint64_t>(md->num_rows()) == f.rows &&
                ps->num_columns() == static_cast<int>(schema.size()) &&
                ps->group_node()->field_count() == static_cast<int>(schema.size()),
            "Parquet row count or flat schema mismatch");
    auto file = std::make_shared<ice::DataFile>();
    file->file_path = path.string();
    file->partition_spec_id = 0;
    file->record_count = f.rows;
    file->file_size_in_bytes = f.bytes;
    for (size_t i = 0; i < schema.size(); ++i) {
        const auto &field = schema[i];
        auto col = ps->Column(i);
        auto node = col->schema_node();
        require(node->field_id() == static_cast<int>(field.id) && node->name() == field.name &&
                    col->max_repetition_level() == 0,
                "Parquet field ID/name mismatch");
        auto expected = ice_type(field.type);
        (void)expected;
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
        default:
            break;
        }
        require(type, "Parquet physical/logical type mismatch");
        int64_t nulls = 0, values = 0, size = 0;
        bool known = true;
        for (int g = 0; g < md->num_row_groups(); ++g) {
            auto chunk = md->RowGroup(g)->ColumnChunk(i);
            values += chunk->num_values();
            size += chunk->total_compressed_size();
            auto stats = chunk->statistics();
            if (!stats || !stats->HasNullCount())
                known = false;
            else
                nulls += stats->null_count();
        }
        require(field.nullable || (known && nulls == 0),
                "required target contains NULL or lacks null evidence");
        file->value_counts[field.id] = values;
        file->column_sizes[field.id] = size;
        if (known)
            file->null_value_counts[field.id] = nulls;
    }
    return file;
}
} // namespace
struct Service::Impl {
    fs::path root, database;
    int lock = -1;
    std::mutex mutex;
    std::unique_ptr<CatalogManager> manager;
    std::function<void(bool)> publication_observer;
    explicit Impl(fs::path p, std::function<void(bool)> observer)
        : root(fs::absolute(p).lexically_normal()), database(root / "catalog.db"),
          publication_observer(std::move(observer)) {
        fs::create_directories(root);
        root = fs::canonical(root);
        database = root / "catalog.db";
        lock = open((root / "service.lock").c_str(), O_CREAT | O_RDWR | O_NOFOLLOW | O_CLOEXEC, 0600);
        require(lock >= 0 && flock(lock, LOCK_EX | LOCK_NB) == 0, "metadata service already active");
        // Refuse legacy authority before any execution or cleanup.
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
        manager = std::make_unique<CatalogManager>(database);
        auto initialized = std::make_shared<SqliteStore>(database, manager->list().front().id);
        take(initialized->Initialize());
        sync_dir(root);
        sync_dir(root.parent_path());
        ice::avro::RegisterAll();
    }
    ~Impl() {
        if (lock >= 0)
            close(lock);
    }
    std::shared_ptr<SqliteStore> store(const MetadataTable &t, std::optional<CommitContext> ctx = {}) {
        table_identifier(t);
        auto s = std::make_shared<SqliteStore>(database, manager->get(t.catalog).id, std::move(ctx));
        take(s->Initialize());
        s->publication_observer = publication_observer;
        return s;
    }
    std::shared_ptr<ice::sql::SqlCatalog> catalog(const MetadataTable &t, std::shared_ptr<SqliteStore> s,
                                                  std::shared_ptr<ice::FileIO> io) {
        return take(ice::sql::SqlCatalog::Make(
            {.name = t.catalog, .uri = database.string(), .warehouse_location = (root / manager->get(t.catalog).id).string()},
            std::move(io), std::move(s)));
    }
    std::shared_ptr<ice::Table> fixed(const MetadataTable &t, const std::string &location,
                                      std::shared_ptr<SqliteStore> s) {
        auto io = std::make_shared<OwnedIO>(root, s);
        auto md = take(ice::TableMetadataUtil::Read(*io, location));
        return take(ice::Table::Make(table_identifier(t), std::move(md), location, io, catalog(t, s, io)));
    }
    MetadataRead describe(const MetadataTable &t, const std::string &location, const std::string &read_id,
                          std::shared_ptr<SqliteStore> s) {
        auto table = fixed(t, location, s);
        auto md = table->metadata();
        require(md->format_version == 2 && md->default_spec_id == 0 && take(table->spec())->fields().empty(),
                "only unpartitioned Iceberg v2 supported");
        MetadataRead r;
        r.table = t;
        r.read_id = read_id;
        r.table_id = take(s->table_identity(t.ns, t.name));
        r.metadata = location;
        r.revision = take(s->revision_of(t.ns, t.name, location));
        r.snapshot = md->current_snapshot_id;
        r.schema_id = md->current_schema_id;
        r.schema = public_schema(*take(table->schema()));
        if (r.snapshot != -1 && r.snapshot != 0) {
            auto builder = take(table->NewScan());
            builder->UseSnapshot(r.snapshot);
            auto scan = take(builder->Build());
            for (auto &task : take(scan->PlanFiles())) {
                require(task->delete_files().empty(),
                        "delete files require a scan implementation; refusing direct Parquet read");
                require(task->data_file()->file_format == ice::FileFormatType::kParquet,
                        "only Parquet data supported");
                r.files.push_back(task->data_file()->file_path);
            }
        } else
            r.snapshot = 0;
        return r;
    }
    CommitContext context(const MetadataWrite &w) {
        std::ostringstream payload;
        metadata_write(payload, w);
        return {w.operation, payload.str(), w.table_id, w.table.ns, w.table.name};
    }
    fs::path data_path(const MetadataWrite &w, size_t i) {
        identifier(w.operation);
        return root / manager->get(w.table.catalog).id / w.table.ns / w.table.name / "data" / w.operation /
               (std::to_string(i) + ".parquet");
    }
    void validate_target(const MetadataWrite &w, std::shared_ptr<SqliteStore> s) {
        require(manager->get(w.table.catalog).managed, "catalog has no write ownership");
        require(take(s->table_identity(w.table.ns, w.table.name)) == w.table_id,
                "target table identity changed");
        auto base = fixed(w.table, w.base_metadata, s);
        require(base->metadata()->current_schema_id == w.schema_id &&
                    public_schema(*take(base->schema())) == w.schema,
                "target schema contract changed");
        auto head = take(s->GetTableMetadataLocation(w.table.ns, w.table.name));
        require(head.has_value(), "target removed");
        auto current = fixed(w.table, *head, s);
        require(current->metadata()->current_schema_id == w.schema_id &&
                    public_schema(*take(current->schema())) == w.schema,
                "concurrent schema change");
        if (w.overwrite && *head != w.base_metadata)
            throw MetadataError(MetadataErrorCode::Conflict, "overwrite conflict: base head changed");
    }
    MetadataRead commit(const MetadataWrite &w, std::shared_ptr<SqliteStore> s, const CommitContext &ctx) {
        if (auto old = take(s->receipt(ctx)))
            return describe(w.table, old->metadata_location, "", s);
        // Exclusive process ownership + serialized handler means a missing SQLite
        // receipt after prior execution/restart proves no pointer publication.
        take(s->reconcile_unpublished(ctx));
        require(take(s->write_state(ctx)) == "ready", "write is not sealed and ready");
        validate_target(w, s);
        std::istringstream sealed(take(s->selected_files(ctx)));
        auto files = metadata_files(sealed);
        end(sealed);
        std::vector<std::shared_ptr<ice::DataFile>> data;
        for (size_t i = 0; i < files.size(); ++i)
            data.push_back(validate_parquet(data_path(w, i), files[i], w.schema));
        take(s->mark_committing(ctx));
        auto io = std::make_shared<OwnedIO>(root, s, ctx);
        auto cat = catalog(w.table, s, io);
        auto table = take(cat->LoadTable(table_identifier(w.table)));
        auto transaction = take(table->NewTransaction());
        if (w.overwrite) {
            auto update = take(transaction->NewOverwrite());
            update->OverwriteByRowFilter(ice::Expressions::AlwaysTrue());
            if (table->metadata()->current_snapshot_id > 0)
                update->ValidateFromSnapshot(table->metadata()->current_snapshot_id);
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
        auto result = transaction->Commit();
        if (!result) {
            if (auto receipt = take(s->receipt(ctx)))
                return describe(w.table, receipt->metadata_location, "", s);
            throw convert(result.error());
        }
        auto receipt = take(s->receipt(ctx));
        if (!receipt)
            throw MetadataError(MetadataErrorCode::Unknown, "commit returned without atomic receipt");
        return describe(w.table, receipt->metadata_location, "", s);
    }
    std::string request(const std::string &wire) {
        std::lock_guard guard(mutex);
        require(wire.size() <= 16 * 1024 * 1024, "metadata request too large");
        std::istringstream in(wire);
        std::string magic, version, verb;
        in >> magic >> version >> verb;
        require(magic == "CSPARK_METADATA" && version == "1", "unsupported metadata protocol");
        std::ostringstream out;
        auto catalog_info = [&](const CatalogObject &c) {
            return MetadataCatalog{c.id, c.name, "sqlite-iceberg", (root / c.id).string(),
                                   c.configuration_version, c.managed};
        };
        if (verb == "manage") {
            auto op = read_text(in), action = read_text(in), name = read_text(in), ns = read_text(in);
            auto props = metadata_properties(in);
            end(in); identifier(op); identifier(name);
            require(action == "catalog-create" || action == "catalog-rename" || action == "catalog-drop" ||
                    action == "namespace-create" || action == "namespace-replace" || action == "namespace-drop",
                    "unknown management action");
            bool namespace_action = action.rfind("namespace-", 0) == 0;
            if (namespace_action || action == "catalog-rename") identifier(ns);
            else require(ns.empty(), "unexpected namespace");
            require((namespace_action && action != "namespace-drop") || props.empty(), "unexpected properties");
            std::ostringstream canonical;
            canonical << std::quoted(action) << ' ' << std::quoted(name) << ' ' << std::quoted(ns) << ' ';
            metadata_properties(canonical, props);
            try {
                if (!manager->manage(op, canonical.str(), action, name, ns, props))
                    throw MetadataError(MetadataErrorCode::Conflict, "management operation content changed");
            } catch (const ManagementUnknown &e) {
                throw MetadataError(MetadataErrorCode::Unknown, e.what());
            } catch (const std::out_of_range &e) {
                throw MetadataError(MetadataErrorCode::NotFound, e.what());
            } catch (const std::invalid_argument &e) {
                throw MetadataError(MetadataErrorCode::Validation, e.what());
            } catch (const std::logic_error &e) {
                throw MetadataError(MetadataErrorCode::Conflict, e.what());
            }
            return "ok";
        }
        if (verb == "catalogs") {
            end(in);
            auto entries = manager->list(); out << entries.size() << ' ';
            for (const auto &c : entries) metadata_catalog(out, catalog_info(c));
            return out.str();
        }
        if (verb == "catalog-describe") {
            auto name = read_text(in); identifier(name); end(in);
            metadata_catalog(out, catalog_info(manager->get(name)));
            return out.str();
        }
        if (verb == "namespaces" || verb == "namespace-describe" || verb == "tables") {
            auto name = read_text(in); identifier(name);
            if (verb == "namespaces") {
                end(in);
                auto entries = manager->namespaces(name); out << entries.size() << ' ';
                for (const auto &n : entries) metadata_namespace(out, {name, n.name, n.properties});
            } else {
                auto ns = read_text(in); identifier(ns); end(in);
                auto n = manager->describe_namespace(name, ns);
                if (verb == "namespace-describe") metadata_namespace(out, {name, ns, n.properties});
                else {
                    auto s = store({name, ns, "_"});
                    auto entries = take(s->ListTableNames(ns)); out << entries.size() << ' ';
                    for (const auto &table : entries) metadata_table(out, {name, ns, table});
                }
            }
            return out.str();
        }
        if (verb == "table-layout") {
            auto t=metadata_table(in);table_identifier(t);auto location=read_text(in);end(in);
            auto s=store(t);const auto revision=take(s->revision_of(t.ns,t.name,location));
            auto table=fixed(t,location,s);auto md=table->metadata();
            out << "CSPARK_TABLE_LAYOUT 2 " << std::quoted(take(s->table_identity(t.ns,t.name)))
                << ' ' << revision << ' ' << std::max<int64_t>(0,md->current_snapshot_id) << ' ' << md->default_spec_id
                << ' ' << md->partition_specs.size();
            for(const auto &spec:md->partition_specs) {
                out << ' ' << spec->spec_id() << ' ' << spec->fields().size();
                for(const auto &f:spec->fields())out << ' ' << f.source_id() << ' ' << f.field_id()
                    << ' ' << std::quoted(std::string(f.name())) << ' ' << std::quoted(f.transform()->ToString());
            }
            return out.str();
        }
        if (verb == "table-describe" || verb == "table-exists") {
            auto t = metadata_table(in); table_identifier(t); end(in);
            auto s = store(t);
            auto location = take(s->GetTableMetadataLocation(t.ns, t.name));
            if (verb == "table-exists") return location ? "1" : "0";
            if (!location) throw MetadataError(MetadataErrorCode::NotFound, "table not found");
            auto table = fixed(t, *location, s);
            auto md = table->metadata();
            MetadataTableInfo info;
            info.table = t; info.table_id = take(s->table_identity(t.ns, t.name));
            info.format = "iceberg"; info.ownership = manager->get(t.catalog).managed ? "managed" : "external";
            info.metadata = *location; info.location = md->location;
            info.revision = take(s->revision_of(t.ns, t.name, *location));
            info.snapshot = md->current_snapshot_id > 0 ? md->current_snapshot_id : 0;
            info.schema_id = md->current_schema_id; info.schema = public_schema(*take(table->schema()));
            metadata_table_info(out, info);
            return out.str();
        }
        if (verb == "catalog-list") {
            end(in);
            for (const auto &c : manager->list())
                out << std::quoted(c.id) << ' ' << std::quoted(c.name) << ' ' << c.configuration_version
                    << ' ' << c.managed << '\n';
            return out.str();
        }
        if (verb == "catalog-create" || verb == "catalog-rename" || verb == "catalog-drop") {
            auto name = read_text(in);
            if (verb == "catalog-create") {
                end(in);
                manager->create(name);
            } else if (verb == "catalog-rename") {
                auto next = read_text(in);
                end(in);
                manager->rename(name, next);
            } else {
                end(in);
                manager->drop(name);
            }
            return "ok";
        }
        if (verb == "create") {
            auto t = metadata_table(in);
            auto op = read_text(in);
            identifier(op);
            auto schema = metadata_schema(in);
            end(in);
            auto id = table_identifier(t);
            require(manager->get(t.catalog).managed, "catalog has no write ownership");
            std::ostringstream payload;
            metadata_table(payload, t);
            metadata_schema(payload, schema);
            CommitContext ctx{op, payload.str(), manager->get(t.catalog).id + "-" + op, t.ns, t.name};
            auto s = store(t, ctx);
            take(s->begin_write(ctx));
            if (auto old = take(s->receipt(ctx))) {
                metadata_read(out, describe(t, old->metadata_location, "", s));
                return out.str();
            }
            take(s->reconcile_unpublished(ctx));
            auto io = std::make_shared<OwnedIO>(root, s, ctx);
            auto cat = catalog(t, s, io);
            if (!take(cat->NamespaceExists(id.ns)))
                take(cat->CreateNamespace(id.ns, {}));
            take(s->seal_write(ctx, "create"));
            take(s->mark_committing(ctx));
            auto location = root / manager->get(t.catalog).id / t.ns / t.name;
            durable_directories(location / "metadata", root);
            auto table = take(cat->CreateTable(id, ice_schema(schema), ice::PartitionSpec::Unpartitioned(),
                                               ice::SortOrder::Unsorted(), location.string(),
                                               {{"write.metadata.delete-after-commit.enabled", "false"}}));
            metadata_read(out, describe(t, std::string(table->metadata_file_location()), "", s));
            return out.str();
        }
        if (verb == "acquire" || verb == "release") {
            auto t = metadata_table(in);
            auto id = read_text(in);
            int64_t revision = 0;
            if (verb == "acquire")
                require(bool(in >> revision) && revision >= 0, "invalid revision");
            end(in);
            auto s = store(t);
            if (verb == "release") {
                take(s->release_read(id));
                return "ok";
            }
            auto location = take(s->acquire_read(id, t.ns, t.name, revision));
            metadata_read(out, describe(t, location, id, s));
            return out.str();
        }
        auto w = metadata_write(in);
        table_identifier(w.table);
        identifier(w.operation);
        require(!w.query.empty(), "query identity required");
        auto ctx = context(w);
        auto s = store(w.table, ctx);
        if (verb == "begin") {
            end(in);
            take(s->begin_write(ctx));
            if (!take(s->receipt(ctx)))
                validate_target(w, s);
            return "ok";
        }
        if (verb == "seal") {
            auto files = metadata_files(in);
            end(in);
            auto state = take(s->write_state(ctx));
            require(state != "aborted", "write aborted");
            require(!files.empty(), "selected set must include the terminal Task, even for zero-row output");
            std::set<std::pair<uint32_t, uint32_t>> tasks;
            std::set<std::string> paths;
            for (const auto &f : files) {
                require(f.query == w.query && tasks.emplace(f.stage, f.task).second &&
                            paths.insert(f.path).second,
                        "mixed/duplicate selected Attempt");
                require(f.bytes > 0 && f.bytes <= INT64_MAX && f.rows <= INT64_MAX && f.sha256.size() == 64,
                        "invalid selected descriptor");
            }
            std::ostringstream selected;
            metadata_files(selected, files);
            if (state != "preparing") {
                require(take(s->selected_files(ctx)) == selected.str(), "sealed selection changed");
                return "ok";
            }
            validate_target(w, s);
            for (size_t i = 0; i < files.size(); ++i) {
                auto destination = data_path(w, i);
                take(s->reserve_object(ctx, destination.string()));
                durable_directories(destination.parent_path(), root);
                // Exact replay can use a previously copied output after its master copy disappears.
                if (fs::exists(destination))
                    validate_parquet(destination, files[i], w.schema);
                else {
                    validate_parquet(files[i].path, files[i], w.schema);
                    publish_local_file(files[i].path, destination);
                    validate_parquet(destination, files[i], w.schema);
                }
                take(s->acknowledge_object(ctx, destination.string(), files[i].bytes, files[i].sha256));
            }
            take(s->seal_write(ctx, selected.str()));
            return "ok";
        }
        end(in);
        if (verb == "status") {
            if (take(s->receipt(ctx)))
                return "committed";
            take(s->reconcile_unpublished(ctx));
            return take(s->write_state(ctx));
        }
        if (verb == "commit") {
            metadata_read(out, commit(w, s, ctx));
            return out.str();
        }
        if (verb == "abort" || verb == "reclaim") {
            take(s->reconcile_unpublished(ctx));
            take(s->abort_write(ctx));
            if (verb == "reclaim") {
                for (const auto &object : take(s->objects(ctx))) {
                    require(!take(s->is_pinned(object.path)), "object is pinned");
                    if (object.bytes < 0 || object.sha256.empty())
                        continue;
                    if (!fs::exists(object.path))
                        continue;
                    auto f = fingerprint_local_file(object.path);
                    require(f.bytes == static_cast<uint64_t>(object.bytes) && f.sha256 == object.sha256,
                            "reclaim object changed");
                    require(fs::remove(object.path), "reclaim removal failed");
                    sync_dir(fs::path(object.path).parent_path());
                }
            }
            return "aborted";
        }
        throw std::runtime_error("unknown metadata operation");
    }
};
Service::Service(fs::path root, std::function<void(bool)> observer)
    : impl_(std::make_unique<Impl>(std::move(root), std::move(observer))) {}
Service::~Service() = default;
std::string Service::request(const std::string &wire) {
    try {
        return impl_->request(wire);
    } catch (const MetadataError &e) {
        std::ostringstream out;
        out << "CSPARK_METADATA_ERROR " << static_cast<int>(e.code) << ' ' << std::quoted(e.what());
        return out.str();
    } catch (const CatalogStorageError &e) {
        std::ostringstream out;
        out << "CSPARK_METADATA_ERROR 4 " << std::quoted(e.what());
        return out.str();
    } catch (const std::out_of_range &e) {
        std::ostringstream out;
        out << "CSPARK_METADATA_ERROR 3 " << std::quoted(e.what());
        return out.str();
    } catch (const std::exception &e) {
        std::ostringstream out;
        out << "CSPARK_METADATA_ERROR 1 " << std::quoted(e.what());
        return out.str();
    }
}
} // namespace cspark::metadata
