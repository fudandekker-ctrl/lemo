#include "cspark/transport/server.hpp"
#include "cspark/transport/grpc.hpp"
#include "../../catalog/metadata_wire.hpp"
#include <transport.grpc.pb.h>
#include "service.hpp"
#include "../../catalog/iceberg/sqlite_store.hpp"
#include "../../catalog/catalog_manager.hpp"
#include "../../catalog/iceberg/provider.hpp"
#include "../../catalog/external_catalog.hpp"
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
struct Service::Impl : wire::Metadata::CallbackService {
    NetworkServer *rpc_server=nullptr;
    struct Command {
        std::string action, operation, name, ns, connector, root, transaction_id, management_action;
        MetadataTable table;
        MetadataProperties properties;
        int64_t revision=0;
        Schema schema;
        MetadataWrite write;
        std::vector<MetadataFile> files;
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
    std::mutex mutex;
    std::unique_ptr<CatalogManager> manager;
    std::unique_ptr<InternalIcebergProvider> provider;
    std::unique_ptr<CatalogRouter> router;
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
        provider = std::make_unique<InternalIcebergProvider>(*manager, root,
            [this](std::shared_ptr<SqliteStore> source) {
                return std::make_shared<OwnedIO>(root, std::move(source));
            });
        router = std::make_unique<CatalogRouter>(*provider, root, CSPARK_HUDI_BRIDGE);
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
    MetadataRead describe(const MetadataTable &t, const std::string &location, const std::string &transaction_id,
                          std::shared_ptr<SqliteStore> s) {
        auto table = fixed(t, location, s);
        auto md = table->metadata();
        require(md->format_version == 2 && md->default_spec_id == 0 && take(table->spec())->fields().empty(),
                "only unpartitioned Iceberg v2 supported");
        MetadataRead r;
        r.table = t;
        r.transaction_id = transaction_id;
        r.table_id = take(s->table_identity(t.ns, t.name));
        r.metadata = location;
        r.revision = take(s->revision_of(t.ns, t.name, location));
        r.snapshot = md->current_snapshot_id;
        r.schema_id = md->current_schema_id;
        r.schema = iceberg_public_schema(*take(table->schema()));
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
                    iceberg_public_schema(*take(base->schema())) == w.schema,
                "target schema contract changed");
        auto head = take(s->GetTableMetadataLocation(w.table.ns, w.table.name));
        require(head.has_value(), "target removed");
        auto current = fixed(w.table, *head, s);
        require(current->metadata()->current_schema_id == w.schema_id &&
                    iceberg_public_schema(*take(current->schema())) == w.schema,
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
    Response execute(const Command &call) {
        auto valid_text=[](const std::string &value,size_t maximum=1048576) {
            require(value.size()<=maximum && value.find('\0')==std::string::npos,"invalid metadata text");
        };
        for (const auto *value:{&call.operation,&call.name,&call.ns,&call.connector,&call.root,&call.transaction_id})
            valid_text(*value,16384);
        for (const auto *value:{&call.write.operation,&call.write.query,&call.write.table_id,&call.write.base_metadata})
            valid_text(*value);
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
        std::lock_guard guard(mutex);
        const auto &verb=call.action;
        Response response;
        if(verb=="catalogs"){response.catalogs=router->catalogs();return response;}
        if(verb=="catalog-describe"){identifier(call.name);response.catalog=router->catalog(call.name);return response;}
        if(verb=="namespaces"){identifier(call.name);response.namespaces=router->namespaces(call.name);return response;}
        if(verb=="namespace-describe"){identifier(call.name);identifier(call.ns);response.database=router->database(call.name,call.ns);return response;}
        if(verb=="tables"){identifier(call.name);identifier(call.ns);response.tables=router->tables(call.name,call.ns);return response;}
        if(verb=="table-describe" || verb=="table-exists") {
            table_identifier(call.table);
            if(verb=="table-describe")response.table=router->table(call.table,call.root);
            else response.exists=router->exists(call.table);return response;
        }
        if(verb=="table-layout"){table_identifier(call.table);require(!call.root.empty(),"missing layout metadata URI");response.table=router->table_layout(call.table,call.root);return response;}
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
        const auto &target=(verb=="create" || verb=="begin-read" || verb=="commit-read" || verb=="abort-read")?call.table:call.write.table;
        table_identifier(target);
        if(router->external(target.catalog))throw MetadataError(MetadataErrorCode::Unsupported,"external catalog is metadata-only; execution and writes unsupported");
        if (verb == "create") {
            auto t=call.table;auto op=call.operation;identifier(op);
            auto schema=call.schema;validate_schema(schema);
            auto id = table_identifier(t);
            require(manager->get(t.catalog).managed, "catalog has no write ownership");
            std::ostringstream payload;
            metadata_table(payload, t);
            metadata_schema(payload, schema);
            CommitContext ctx{op, payload.str(), manager->get(t.catalog).id + "-" + op, t.ns, t.name};
            auto s = store(t, ctx);
            take(s->begin_write(ctx));
            if (auto old = take(s->receipt(ctx))) {
                response.read=describe(t,old->metadata_location,"",s);return response;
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
            response.read=describe(t,std::string(table->metadata_file_location()),"",s);return response;
        }
        if (verb == "begin-read" || verb == "commit-read" || verb == "abort-read") {
            const auto &t=call.table;const auto &id=call.transaction_id;
            require(!id.empty() && id.size()<=16384 && id.find('\0')==std::string::npos,"invalid transaction identity");
            const auto revision=call.revision;require(revision>=0,"invalid revision");
            auto s = store(t);
            if (verb != "begin-read") {
                take(s->finish_read_transaction(id, t.ns, t.name, verb == "commit-read"));
                return response;
            }
            const auto location = take(s->begin_read_transaction(id, t.ns, t.name, revision));
            response.read=describe(t,location,id,s);return response;
        }
        auto w=call.write;validate_schema(w.schema);
        table_identifier(w.table);
        identifier(w.operation);
        require(!w.query.empty(), "query identity required");
        auto ctx = context(w);
        auto s = store(w.table, ctx);
        if (verb == "begin") {
            take(s->begin_write(ctx));
            if (!take(s->receipt(ctx)))
                validate_target(w, s);
            return response;
        }
        if (verb == "seal") {
            auto files=call.files;require(files.size()<=10000,"too many selected files");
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
                return response;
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
            return response;
        }
        if (verb == "status") {
            if (take(s->receipt(ctx)))
                {response.state="committed";return response;}
            take(s->reconcile_unpublished(ctx));
            response.state=take(s->write_state(ctx));return response;
        }
        if (verb == "commit") {
            response.read=commit(w,s,ctx);return response;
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
            response.state="aborted";return response;
        }
        throw std::runtime_error("unknown metadata operation");
    }
    grpc::ServerUnaryReactor *DescribeLayout(grpc::CallbackServerContext *context,const wire::MetadataLayoutRequest *request,wire::MetadataTableDescription *response) override {
        return rpc_server->dispatch(context,[this,request,response]{checked([&]{
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            Command call;call.action="table-layout";call.table=protobuf::from_wire(request->table());call.root=request->metadata_uri();
            *response=protobuf::to_wire(execute(call).table);
        });});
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
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="catalogs";
            const auto value=execute(call);for(const auto &item:value.catalogs)*response->add_catalogs()=protobuf::to_wire(item);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DescribeCatalog(grpc::CallbackServerContext *context,const wire::MetadataName *request,wire::MetadataCatalogDescription *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="catalog-describe";call.name=request->name();
            const auto value=execute(call);*response=protobuf::to_wire(value.catalog);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *ListNamespaces(grpc::CallbackServerContext *context,const wire::MetadataName *request,wire::NamespacesResponse *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="namespaces";call.name=request->name();
            const auto value=execute(call);for(const auto &item:value.namespaces)*response->add_namespaces()=protobuf::to_wire(item);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DescribeNamespace(grpc::CallbackServerContext *context,const wire::MetadataNamespaceRequest *request,wire::MetadataNamespace *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="namespace-describe";call.name=request->catalog();call.ns=request->ns();
            const auto value=execute(call);*response=protobuf::to_wire(value.database);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *ListTables(grpc::CallbackServerContext *context,const wire::MetadataNamespaceRequest *request,wire::TablesResponse *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="tables";call.name=request->catalog();call.ns=request->ns();
            const auto value=execute(call);for(const auto &item:value.tables)*response->add_tables()=protobuf::to_wire(item);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DescribeTable(grpc::CallbackServerContext *context,const wire::MetadataTable *request,wire::MetadataTableDescription *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="table-describe";call.table=protobuf::from_wire(*request);
            const auto value=execute(call);*response=protobuf::to_wire(value.table);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *DescribeTableVersion(grpc::CallbackServerContext *context,const wire::MetadataDescribeVersionRequest *request,wire::MetadataTableDescription *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");
            require(!request->metadata_uri().empty(),"missing description metadata URI");
            Command call;call.action="table-describe";call.table=protobuf::from_wire(request->table());call.root=request->metadata_uri();
            *response=protobuf::to_wire(execute(call).table);
        });},RpcDispatch::Control);
    }
    grpc::ServerUnaryReactor *TableExists(grpc::CallbackServerContext *context,const wire::MetadataTable *request,wire::BoolResponse *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="table-exists";call.table=protobuf::from_wire(*request);
            const auto value=execute(call);response->set_value(value.exists);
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
    grpc::ServerUnaryReactor *BeginReadTransaction(grpc::CallbackServerContext *context,const wire::MetadataBeginReadTransactionRequest *request,wire::MetadataRead *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="begin-read";call.table=protobuf::from_wire(request->table());call.transaction_id=request->transaction_id();call.revision=request->revision();
            const auto value=execute(call);*response=protobuf::to_wire(value.read);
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
    grpc::ServerUnaryReactor *SealWrite(grpc::CallbackServerContext *context,const wire::MetadataSealRequest *request,wire::Empty *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="seal";call.write=protobuf::from_wire(request->write());for(const auto &file:request->files())call.files.push_back(protobuf::from_wire(file));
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
    grpc::ServerUnaryReactor *WriteStatus(grpc::CallbackServerContext *context,const wire::MetadataWrite *request,wire::Ack *response) override {
        return rpc_server->dispatch(context,[this,request,response] {checked([&] {
            require(request->ByteSizeLong()<=8*1024*1024,"metadata request too large");Command call;call.action="status";call.write=protobuf::from_wire(*request);
            const auto value=execute(call);response->set_state(value.state);
        });},RpcDispatch::Control);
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
Service::Service(fs::path root, std::function<void(bool)> observer)
    : impl_(std::make_unique<Impl>(std::move(root), std::move(observer))) {}
Service::~Service() = default;
void Service::install_rpc(NetworkServer &server) {
    if(impl_->rpc_server)throw std::invalid_argument("metadata RPC already installed");
    impl_->rpc_server=&server;server.add_service(impl_.get());
}
} // namespace cspark::metadata
