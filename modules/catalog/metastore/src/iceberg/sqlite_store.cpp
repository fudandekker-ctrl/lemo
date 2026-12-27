#include "sqlite_store.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/catalog/metadata_seal_limits.hpp"
#include <stdexcept>
#include <iceberg/util/macros.h>

namespace lemo::metadata {
using namespace iceberg;
namespace {
struct SqlError : std::runtime_error {
    int code;
    SqlError(sqlite3 *db, int status) : std::runtime_error(sqlite3_errmsg(db)), code(status) {}
};
struct Statement {
    sqlite3 *db;
    sqlite3_stmt *stmt = nullptr;
    Statement(sqlite3 *database, const char *sql) : db(database) {
        int status = sqlite3_prepare_v2(db, sql, -1, &stmt, nullptr);
        if (status != SQLITE_OK)
            throw SqlError(db, status);
    }
    ~Statement() { sqlite3_finalize(stmt); }
    void bind(int i, std::string_view s) {
        // A default string_view has a null data pointer; this API binds text,
        // so every empty view must remain empty TEXT rather than SQL NULL.
        const char *data = s.empty() ? "" : s.data();
        int status = sqlite3_bind_text(stmt, i, data, static_cast<int>(s.size()), SQLITE_TRANSIENT);
        if (status != SQLITE_OK)
            throw SqlError(db, status);
    }
    void bind_sketch(int index, const std::string &registers) {
        const int status = sqlite3_bind_blob(stmt, index, registers.data(), int(registers.size()), SQLITE_TRANSIENT);
        if (status != SQLITE_OK) throw SqlError(db, status);
        bind(index + 1, fingerprint_bytes(registers).sha256);
    }
    void bind_number(int i, int64_t value) {
        int status = sqlite3_bind_int64(stmt, i, value);
        if (status != SQLITE_OK) throw SqlError(db, status);
    }
    bool next() {
        int status = sqlite3_step(stmt);
        if (status == SQLITE_ROW)
            return true;
        if (status != SQLITE_DONE)
            throw SqlError(db, status);
        return false;
    }
    int64_t integer(int i) {return sqlite3_column_int64(stmt,i);}
    std::string bytes(int i) {const auto *p=sqlite3_column_text(stmt,i);return p?std::string(reinterpret_cast<const char *>(p),sqlite3_column_bytes(stmt,i)):std::string{};}
    std::string text(int i) { return reinterpret_cast<const char *>(sqlite3_column_text(stmt, i)); }
};
auto error(const SqlError &e) {
    return unexpected<Error>(
        {e.code == SQLITE_CONSTRAINT ? ErrorKind::kAlreadyExists : ErrorKind::kIOError, e.what()});
}
bool valid(std::string_view s) { return !s.empty() && s.size() <= 16384 && s.find('\0') == s.npos; }
} // namespace
SqliteStore::SqliteStore(const std::filesystem::path &database, std::string catalog,
                         std::optional<CommitContext> context)
    : catalog_(std::move(catalog)), context_(std::move(context)) {
    if (!database.is_absolute() || !valid(catalog_))
        throw std::invalid_argument("absolute database and catalog required");
    int status = sqlite3_open_v2(database.c_str(), &db_,
                                 SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX, nullptr);
    if (status != SQLITE_OK) {
        std::string message = db_ ? sqlite3_errmsg(db_) : "SQLite allocation failed";
        sqlite3_close(db_);
        db_ = nullptr;
        throw std::runtime_error(message);
    }
    sqlite3_busy_timeout(db_, 5000);
}
SqliteStore::~SqliteStore() { sqlite3_close(db_); }
Status SqliteStore::exec(const char *sql) {
    int status = sqlite3_exec(db_, sql, nullptr, nullptr, nullptr);
    if (status != SQLITE_OK)
        return IOError(sqlite3_errmsg(db_));
    return {};
}
Status SqliteStore::Initialize() {
    std::lock_guard lock(mutex_);
    if (initialized_) return {};
    try {
        Statement mode(db_, "PRAGMA journal_mode");
        if (!mode.next() || mode.text(0) != "wal")
            return ValidationFailed("metadata database requires startup schema initialization");
        Statement schema(db_, "SELECT name FROM sqlite_schema WHERE type='table' AND name IN "
                              "('ice_tables','ice_read_identity','ice_schema_updates','ice_views','ice_ndv','ice_file_ndv')");
        size_t tables = 0;
        while (schema.next()) ++tables;
        if (tables != 6)
            return ValidationFailed("metadata database requires startup schema initialization");
    } catch (const SqlError &e) { return error(e); }
    // synchronous is a connection setting, unlike persistent journal_mode.
    ICEBERG_RETURN_UNEXPECTED(exec("PRAGMA synchronous=FULL"));
    initialized_ = true;
    return {};
}
Status SqliteStore::InitializeSchema() {
    std::lock_guard lock(mutex_);
    ICEBERG_RETURN_UNEXPECTED(exec("PRAGMA journal_mode=WAL"));
    ICEBERG_RETURN_UNEXPECTED(exec("PRAGMA synchronous=FULL"));
    auto status = RunInTransaction([&]() -> Status {
        // Prefix avoids interpreting legacy CatalogStore tables as Iceberg SQL rows.
        ICEBERG_RETURN_UNEXPECTED(
            exec("CREATE TABLE IF NOT EXISTS ice_namespaces(catalog TEXT NOT NULL,ns TEXT NOT NULL,key TEXT "
                 "NOT NULL,value TEXT,PRIMARY KEY(catalog,ns,key))"));
        ICEBERG_RETURN_UNEXPECTED(
            exec("CREATE TABLE IF NOT EXISTS ice_tables(catalog TEXT NOT NULL,ns TEXT NOT NULL,name TEXT NOT "
                 "NULL,table_id TEXT NOT NULL,metadata TEXT NOT NULL,previous TEXT,PRIMARY "
                 "KEY(catalog,ns,name),UNIQUE(catalog,table_id))"));
        // No file ownership or extra commit receipt. Invalidation rolls back
        // with the head change, including a failure while writing its receipt.
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_ndv("
            "catalog TEXT NOT NULL,table_id TEXT NOT NULL,metadata TEXT NOT NULL,"
            "snapshot INTEGER NOT NULL,schema_id INTEGER NOT NULL,field_id INTEGER NOT NULL,"
            "version TEXT NOT NULL,rows INTEGER NOT NULL,nulls INTEGER NOT NULL,ndv INTEGER NOT NULL,"
            "PRIMARY KEY(catalog,table_id,field_id,version),"
            "CHECK(rows>=0 AND nulls BETWEEN 0 AND rows AND ndv BETWEEN 0 AND rows-nulls "
            "AND (ndv=0)=(rows=nulls))) WITHOUT ROWID"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_file_ndv("
            "catalog TEXT NOT NULL,table_id TEXT NOT NULL,metadata TEXT NOT NULL,"
            "snapshot INTEGER NOT NULL,schema_id INTEGER NOT NULL,field_id INTEGER NOT NULL,"
            "version TEXT NOT NULL,rows INTEGER NOT NULL,nulls INTEGER NOT NULL,ndv INTEGER NOT NULL,"
            "file TEXT NOT NULL CHECK(length(file)>0),PRIMARY KEY(catalog,table_id,field_id,version,file),"
            "CHECK(rows>=0 AND nulls BETWEEN 0 AND rows AND ndv BETWEEN 0 AND rows-nulls "
            "AND (ndv=0)=(rows=nulls))) WITHOUT ROWID"));
        {
            Statement column(db_, "SELECT 1 FROM pragma_table_info('ice_file_ndv') WHERE name='hll_p10'");
            if (!column.next()) ICEBERG_RETURN_UNEXPECTED(exec("ALTER TABLE ice_file_ndv ADD COLUMN hll_p10 BLOB"));
        }
        {
            Statement column(db_, "SELECT 1 FROM pragma_table_info('ice_file_ndv') WHERE name='hll_digest'");
            if (!column.next()) ICEBERG_RETURN_UNEXPECTED(exec("ALTER TABLE ice_file_ndv ADD COLUMN hll_digest TEXT"));
        }
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TRIGGER IF NOT EXISTS ice_file_ndv_advance AFTER UPDATE OF metadata ON ice_tables "
            "WHEN OLD.metadata<>NEW.metadata BEGIN DELETE FROM ice_file_ndv "
            "WHERE catalog=OLD.catalog AND table_id=OLD.table_id; END"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TRIGGER IF NOT EXISTS ice_file_ndv_drop AFTER DELETE ON ice_tables BEGIN "
            "DELETE FROM ice_file_ndv WHERE catalog=OLD.catalog AND table_id=OLD.table_id; END"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TRIGGER IF NOT EXISTS ice_ndv_advance AFTER UPDATE OF metadata ON ice_tables "
            "WHEN OLD.metadata<>NEW.metadata BEGIN DELETE FROM ice_ndv "
            "WHERE catalog=OLD.catalog AND table_id=OLD.table_id; END"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TRIGGER IF NOT EXISTS ice_ndv_drop AFTER DELETE ON ice_tables BEGIN "
            "DELETE FROM ice_ndv WHERE catalog=OLD.catalog AND table_id=OLD.table_id; END"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_views(catalog TEXT NOT NULL,ns TEXT NOT NULL,name TEXT NOT NULL,"
            "view_id TEXT NOT NULL,metadata TEXT NOT NULL,previous TEXT,PRIMARY KEY(catalog,ns,name),"
            "UNIQUE(catalog,view_id))"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TRIGGER IF NOT EXISTS ice_table_name_not_view BEFORE INSERT ON ice_tables "
            "WHEN EXISTS(SELECT 1 FROM ice_views WHERE catalog=NEW.catalog AND ns=NEW.ns AND name=NEW.name) "
            "BEGIN SELECT RAISE(ABORT,'catalog name belongs to a view'); END"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TRIGGER IF NOT EXISTS ice_view_name_not_table BEFORE INSERT ON ice_views "
            "WHEN EXISTS(SELECT 1 FROM ice_tables WHERE catalog=NEW.catalog AND ns=NEW.ns AND name=NEW.name) "
            "BEGIN SELECT RAISE(ABORT,'catalog name belongs to a table'); END"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_operations(catalog TEXT NOT NULL,operation TEXT NOT NULL,payload "
            "TEXT NOT NULL,table_id TEXT NOT NULL,ns TEXT NOT NULL,name TEXT NOT NULL,state TEXT NOT NULL "
            "CHECK(state IN ('preparing','ready','committing','committed','aborted')),selected TEXT,PRIMARY "
            "KEY(catalog,operation))"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_handoff_receipts(operation TEXT PRIMARY KEY,catalog TEXT NOT NULL,"
            "digest TEXT NOT NULL) WITHOUT ROWID"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_rewrite_conflicts(catalog TEXT NOT NULL,operation TEXT NOT NULL,"
            "error TEXT NOT NULL,PRIMARY KEY(catalog,operation))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE UNIQUE INDEX IF NOT EXISTS ice_pg_write_operation "
            "ON ice_operations(operation) WHERE payload GLOB 'pg_receipt *'"));
        ICEBERG_RETURN_UNEXPECTED(
            exec("CREATE TABLE IF NOT EXISTS ice_reads(catalog TEXT NOT NULL,read_id TEXT NOT NULL,ns TEXT "
                 "NOT NULL,name TEXT NOT NULL,metadata TEXT NOT NULL,released INTEGER NOT NULL DEFAULT "
                 "0,PRIMARY KEY(catalog,read_id))"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_read_transactions(catalog TEXT NOT NULL,transaction_id TEXT NOT NULL,"
            "ns TEXT NOT NULL,name TEXT NOT NULL,pin_id TEXT NOT NULL,state TEXT NOT NULL "
            "CHECK(state IN ('active','committed','aborted')),PRIMARY KEY(catalog,transaction_id),UNIQUE(catalog,pin_id))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_objects(catalog TEXT NOT NULL,path "
                                       "TEXT NOT NULL,operation TEXT NOT NULL,bytes INTEGER NOT NULL DEFAULT "
                                       "-1,sha256 TEXT NOT NULL DEFAULT '',PRIMARY KEY(catalog,path))"));
        try {
            Statement column(db_, "SELECT 1 FROM pragma_table_info('ice_objects') WHERE name='gc_identity'");
            if (!column.next()) ICEBERG_RETURN_UNEXPECTED(exec("ALTER TABLE ice_objects ADD COLUMN gc_identity TEXT"));
        } catch (const SqlError &e) { return error(e); }
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_write_attempts(catalog TEXT NOT NULL,path TEXT NOT NULL,"
            "operation TEXT NOT NULL,worker TEXT NOT NULL,discarded INTEGER NOT NULL DEFAULT 0,closed INTEGER NOT NULL DEFAULT 0,"
            "PRIMARY KEY(catalog,path))"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_partition_attempt_sets(catalog TEXT NOT NULL,operation TEXT NOT NULL,"
            "root TEXT NOT NULL,files INTEGER NOT NULL,PRIMARY KEY(catalog,root))"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_partition_uploads(catalog TEXT NOT NULL,root TEXT NOT NULL,"
            "path TEXT NOT NULL,bytes INTEGER NOT NULL,sha256 TEXT NOT NULL,verified TEXT NOT NULL DEFAULT '',"
            "done INTEGER NOT NULL DEFAULT 0,tries INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(catalog,path))"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_partition_upload_inodes(catalog TEXT NOT NULL,"
            "path TEXT NOT NULL,inode TEXT NOT NULL,PRIMARY KEY(catalog,path))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_partition_upload_root "
            "ON ice_partition_uploads(catalog,root)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_partition_upload_pending "
            "ON ice_partition_uploads(catalog,tries) WHERE done=0"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE INDEX IF NOT EXISTS ice_write_attempt_operation ON ice_write_attempts(catalog,operation)"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_aborted_gc(catalog TEXT NOT NULL,path TEXT NOT NULL,"
            "attempts INTEGER NOT NULL DEFAULT 0,done INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(catalog,path))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_maintenance(catalog TEXT,operation TEXT,ns TEXT,name TEXT,payload TEXT,base TEXT,after TEXT NOT NULL DEFAULT '',state TEXT NOT NULL DEFAULT 'queued',error TEXT NOT NULL DEFAULT '',PRIMARY KEY(catalog,operation))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_maintenance_pending "
            "ON ice_maintenance(catalog,ns,name) WHERE state IN ('queued','published')"));
        try {
            Statement installed(db_,"SELECT 1 FROM sqlite_schema WHERE name='ice_rewrite_probes' AND type='table'");
            if (!installed.next()) {
                ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE ice_rewrite_probes("
                    "catalog TEXT,table_id TEXT,ns TEXT,name TEXT,base TEXT NOT NULL,PRIMARY KEY(catalog,table_id))"));
                ICEBERG_RETURN_UNEXPECTED(exec("INSERT INTO ice_rewrite_probes(catalog,table_id,ns,name,base) "
                    "SELECT catalog,table_id,ns,name,metadata FROM ice_tables"));
            }
        } catch (const SqlError &e) { return error(e); }
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_data_rewrite_checks("
            "catalog TEXT NOT NULL,table_id TEXT NOT NULL,ns TEXT NOT NULL,name TEXT NOT NULL,"
            "base TEXT NOT NULL,PRIMARY KEY(catalog,table_id))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_data_rewrite_checks_scope "
            "ON ice_data_rewrite_checks(catalog,ns,name)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_gc_plans(catalog TEXT,operation TEXT,metadata TEXT,PRIMARY KEY(catalog,operation,metadata))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_gc_items(catalog TEXT,operation TEXT,metadata TEXT,path TEXT,done INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(catalog,operation,metadata,path))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_gc_progress(catalog TEXT,operation TEXT,metadata TEXT NOT NULL,path TEXT NOT NULL,PRIMARY KEY(catalog,operation))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_gc_items_pending ON ice_gc_items(catalog,operation,metadata,path) WHERE done=0"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_gc_retire(catalog TEXT,operation TEXT,metadata TEXT,path TEXT,PRIMARY KEY(catalog,operation,metadata,path))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_retired_versions(catalog TEXT,metadata TEXT,PRIMARY KEY(catalog,metadata))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_gc_fences(catalog TEXT,path TEXT,PRIMARY KEY(catalog,path))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_schema_clients(catalog TEXT,operation TEXT,origin TEXT,mapping TEXT,source TEXT,request TEXT,base TEXT,payload TEXT,acknowledged INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(catalog,operation))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_schema_clients_origin ON ice_schema_clients(origin,acknowledged)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_schema_clients_operation ON ice_schema_clients(operation)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_sql_drop_aborts(operation TEXT PRIMARY KEY)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_commit_results(catalog TEXT,operation TEXT,result TEXT NOT NULL,PRIMARY KEY(catalog,operation))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_deleted_rows(catalog TEXT,operation TEXT,rows TEXT NOT NULL,PRIMARY KEY(catalog,operation))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_commits(catalog TEXT NOT NULL,operation TEXT NOT "
                    "NULL,payload TEXT NOT NULL,table_id TEXT NOT NULL,ns TEXT NOT NULL,name TEXT NOT "
                    "NULL,metadata TEXT NOT NULL,PRIMARY KEY(catalog,operation))"));
        // Within one table the implicit rowid suffix preserves commit order.
        // Metadata identity lookup must still detect ambiguous historical rows.
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_commits_table "
                                       "ON ice_commits(catalog,table_id)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_commits_metadata "
                                       "ON ice_commits(catalog,metadata,table_id)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_unchanged_writes("
            "catalog TEXT NOT NULL,operation TEXT NOT NULL,payload TEXT NOT NULL,table_id TEXT NOT NULL,"
            "ns TEXT NOT NULL,name TEXT NOT NULL,metadata TEXT NOT NULL,PRIMARY KEY(catalog,operation))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_read_identity(catalog TEXT,transaction_id TEXT,table_id TEXT NOT NULL,metadata TEXT NOT NULL,revision INTEGER NOT NULL,PRIMARY KEY(catalog,transaction_id))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_drops(operation TEXT PRIMARY KEY,catalog TEXT NOT NULL,ns TEXT NOT NULL,name TEXT NOT NULL,table_id TEXT NOT NULL,metadata TEXT NOT NULL,payload TEXT NOT NULL,mode TEXT NOT NULL,state TEXT NOT NULL,error TEXT NOT NULL DEFAULT '',UNIQUE(catalog,table_id))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_drop_plans(operation TEXT PRIMARY KEY)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_drop_items(operation TEXT,path TEXT,done INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(operation,path))"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_drop_progress(operation TEXT PRIMARY KEY,path TEXT NOT NULL)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE INDEX IF NOT EXISTS ice_reads_metadata ON ice_reads(catalog,metadata)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_management(operation TEXT PRIMARY KEY,payload TEXT NOT NULL)"));
        ICEBERG_RETURN_UNEXPECTED(exec("CREATE TABLE IF NOT EXISTS ice_schema_updates(catalog TEXT NOT NULL,operation TEXT NOT NULL,base TEXT NOT NULL,PRIMARY KEY(catalog,operation))"));
        // Backfill only identities uniquely proven by the original immutable metadata.
        return exec("INSERT OR IGNORE INTO ice_read_identity SELECT t.catalog,t.transaction_id,min(c.table_id),r.metadata,0 FROM ice_read_transactions t JOIN ice_reads r ON r.catalog=t.catalog AND r.read_id=t.pin_id JOIN ice_commits c ON c.catalog=t.catalog AND c.metadata=r.metadata AND c.ns=t.ns AND c.name=t.name WHERE t.state='active' AND r.released=0 GROUP BY t.catalog,t.transaction_id HAVING count(DISTINCT c.table_id)=1");
    });
    if (status) initialized_ = true;
    return status;
}
Status SqliteStore::RunInTransaction(const std::function<Status()> &body) {
    std::lock_guard lock(mutex_);
    if (transaction_)
        return InvalidArgument("nested catalog transaction");
    ICEBERG_RETURN_UNEXPECTED(exec("BEGIN IMMEDIATE"));
    transaction_ = true;
    try {
        auto status = body();
        if (status) {
            auto committed = exec("COMMIT");
            if (!committed)
                status = CommitStateUnknown(committed.error().message);
        }
        if (!status)
            sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
        transaction_ = false;
        return status;
    } catch (...) {
        sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
        transaction_ = false;
        throw;
    }
}
Result<std::vector<std::string>> SqliteStore::ListNamespaceNames() {
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "SELECT DISTINCT ns FROM ice_namespaces WHERE catalog=? ORDER BY ns");
        s.bind(1, catalog_);
        std::vector<std::string> result;
        while (s.next())
            result.push_back(s.text(0));
        return result;
    } catch (const SqlError &e) {
        return error(e);
    }
}
Result<std::vector<sql::NamespaceProperty>> SqliteStore::GetNamespaceProperties(std::string_view ns) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "SELECT key,value FROM ice_namespaces WHERE catalog=? AND ns=? ORDER BY key");
        s.bind(1, catalog_);
        s.bind(2, ns);
        std::vector<sql::NamespaceProperty> result;
        while (s.next())
            result.push_back({s.text(0), sqlite3_column_type(s.stmt, 1) == SQLITE_NULL
                                             ? std::nullopt
                                             : std::optional(s.text(1))});
        return result;
    } catch (const SqlError &e) {
        return error(e);
    }
}
Status SqliteStore::InsertNamespaceProperty(std::string_view ns, std::string_view key,
                                            std::optional<std::string_view> value) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "INSERT INTO ice_namespaces VALUES(?,?,?,?)");
        s.bind(1, catalog_);
        s.bind(2, ns);
        s.bind(3, key);
        if (value)
            s.bind(4, *value);
        s.next();
        return {};
    } catch (const SqlError &e) {
        return error(e);
    }
}
Status SqliteStore::DeleteNamespaceProperty(std::string_view ns, std::string_view key) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "DELETE FROM ice_namespaces WHERE catalog=? AND ns=? AND key=?");
        s.bind(1, catalog_);
        s.bind(2, ns);
        s.bind(3, key);
        s.next();
        return {};
    } catch (const SqlError &e) {
        return error(e);
    }
}
Result<int64_t> SqliteStore::DeleteNamespace(std::string_view ns) {
    int64_t deleted = 0;
    auto status = mutate([&]() -> Status {
        try {
            Statement views(db_, "SELECT 1 FROM ice_views WHERE catalog=? AND ns=? LIMIT 1");
            views.bind(1, catalog_);
            views.bind(2, ns);
            if (views.next()) return ValidationFailed("namespace contains views");
            Statement remove(db_, "DELETE FROM ice_namespaces WHERE catalog=? AND ns=?");
            remove.bind(1, catalog_);
            remove.bind(2, ns);
            remove.next();
            deleted = sqlite3_changes64(db_);
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
    if (!status) return unexpected(status.error());
    return deleted;
}
Result<std::vector<std::string>> SqliteStore::ListTableNames(std::string_view ns) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "SELECT name FROM ice_tables WHERE catalog=? AND ns=? ORDER BY name");
        s.bind(1, catalog_);
        s.bind(2, ns);
        std::vector<std::string> result;
        while (s.next())
            result.push_back(s.text(0));
        return result;
    } catch (const SqlError &e) {
        return error(e);
    }
}
Result<bool> SqliteStore::TableExists(std::string_view ns, std::string_view table) {
    ICEBERG_ASSIGN_OR_RAISE(auto location, GetTableMetadataLocation(ns, table));
    return location.has_value();
}
Result<std::optional<std::string>> SqliteStore::GetTableMetadataLocation(std::string_view ns,
                                                                         std::string_view table) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "SELECT metadata FROM ice_tables WHERE catalog=? AND ns=? AND name=?");
        s.bind(1, catalog_);
        s.bind(2, ns);
        s.bind(3, table);
        if (s.next())
            return std::optional(s.text(0));
        return std::optional<std::string>{};
    } catch (const SqlError &e) {
        return error(e);
    }
}
Result<std::optional<SqliteStore::ViewHead>> SqliteStore::LoadViewHead(
        std::string_view ns, std::string_view name) {
    std::lock_guard lock(mutex_);
    try {
        Statement head(db_, "SELECT view_id,metadata FROM ice_views WHERE catalog=? AND ns=? AND name=?");
        head.bind(1, catalog_);
        head.bind(2, ns);
        head.bind(3, name);
        if (!head.next()) return std::optional<ViewHead>{};
        return std::optional(ViewHead{head.text(0), head.text(1)});
    } catch (const SqlError &e) {
        return error(e);
    }
}

Status SqliteStore::PublishViewHead(std::string_view ns, std::string_view name,
        const ViewHead &head, std::optional<std::string_view> expected_metadata) {
    if (!valid(ns) || !valid(name) || !valid(head.view_id) || !valid(head.metadata_location) ||
        (expected_metadata && (!valid(*expected_metadata) || *expected_metadata == head.metadata_location)))
        return ValidationFailed("invalid view metadata publication");
    return mutate([&]() -> Status {
        try {
            if (expected_metadata) {
                Statement replace(db_, "UPDATE ice_views SET previous=metadata,metadata=? "
                    "WHERE catalog=? AND ns=? AND name=? AND view_id=? AND metadata=?");
                replace.bind(1, head.metadata_location);
                replace.bind(2, catalog_);
                replace.bind(3, ns);
                replace.bind(4, name);
                replace.bind(5, head.view_id);
                replace.bind(6, *expected_metadata);
                replace.next();
                if (sqlite3_changes64(db_) != 1)
                    return CommitFailed("view metadata base changed");
            } else {
                Statement scope(db_, "SELECT 1 FROM ice_namespaces WHERE catalog=? AND ns=? LIMIT 1");
                scope.bind(1, catalog_);
                scope.bind(2, ns);
                if (!scope.next()) return ValidationFailed("view namespace does not exist");
                Statement create(db_, "INSERT INTO ice_views(catalog,ns,name,view_id,metadata) VALUES(?,?,?,?,?)");
                create.bind(1, catalog_);
                create.bind(2, ns);
                create.bind(3, name);
                create.bind(4, head.view_id);
                create.bind(5, head.metadata_location);
                create.next();
            }
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}

Result<std::optional<CommitReceipt>> SqliteStore::receipt(const CommitContext &ctx) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(
            db_, "SELECT payload,table_id,ns,name,metadata FROM ice_commits WHERE catalog=?1 AND operation=?2 "
                 "UNION ALL SELECT payload,table_id,ns,name,metadata FROM ice_unchanged_writes WHERE catalog=?1 AND operation=?2");
        s.bind(1, catalog_);
        s.bind(2, ctx.operation_id);
        if (!s.next())
            return std::optional<CommitReceipt>{};
        if (s.text(0) != ctx.payload || s.text(1) != ctx.table_id || s.text(2) != ctx.ns ||
            s.text(3) != ctx.table)
            return ctx.schema_base.empty()?ValidationFailed("operation ID reused with different content"):CommitFailed("operation ID reused with different content");
        return std::optional(CommitReceipt{s.text(4), s.text(1)});
    } catch (const SqlError &e) {
        return error(e);
    }
}
Status SqliteStore::validate_context(std::string_view ns, std::string_view table) {
    if (!context_ || !valid(context_->operation_id) || context_->payload.empty() ||
        !valid(context_->table_id) || context_->ns != ns || context_->table != table)
        return ValidationFailed("explicit matching commit context required");
    ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(*context_));
    if (state != "committing")
        return ValidationFailed("write must be durably committing before publication");
    ICEBERG_ASSIGN_OR_RAISE(auto previous, receipt(*context_));
    if (previous)
        return ValidationFailed("operation already committed; resolve immutable receipt before retry");
    return {};
}
Status SqliteStore::finish_write() {
    try {
        Statement finish(db_, "UPDATE ice_operations SET state='committed' WHERE catalog=? AND operation=? "
                              "AND state='committing'");
        finish.bind(1, catalog_);
        finish.bind(2, context_->operation_id);
        finish.next();
        if (sqlite3_changes(db_) != 1)
            return ValidationFailed("write state changed during commit");
        if (context_->deleted_rows) {
            Statement count(db_, "INSERT INTO ice_deleted_rows VALUES(?,?,?)");
            count.bind(1, catalog_);
            count.bind(2, context_->operation_id);
            count.bind(3, std::to_string(*context_->deleted_rows));
            count.next();
        }
        for (const auto &path : context_->unused_write_files) {
            Statement discard(db_, "UPDATE ice_write_attempts SET discarded=1 WHERE catalog=? AND operation=? AND path=? AND closed=1");
            discard.bind(1, catalog_);
            discard.bind(2, context_->operation_id);
            discard.bind(3, path);
            discard.next();
            if (sqlite3_changes(db_) != 1) return ValidationFailed("unused file lacks closed Attempt");
            Statement queue(db_, "INSERT OR IGNORE INTO ice_aborted_gc(catalog,path) VALUES(?,?)");
            queue.bind(1, catalog_);
            queue.bind(2, path);
            queue.next();
        }
        return {};
    } catch (const SqlError &e) {
        return error(e);
    }
}
iceberg::Result<bool> SqliteStore::has_registered_write_attempt(const CommitContext &ctx) {
    try {
        Statement tracked(db_, "SELECT 1 FROM ice_write_attempts WHERE catalog=? AND operation=? LIMIT 1");
        tracked.bind(1, catalog_);
        tracked.bind(2, ctx.operation_id);
        return tracked.next();
    } catch (const SqlError &e) {
        return error(e);
    }
}
Status SqliteStore::record_unchanged_write(std::string_view head, std::string_view result) {
    auto status = RunInTransaction([&]() -> Status {
        if (!context_) return ValidationFailed("explicit commit context required");
        const auto &ctx = *context_;
        ICEBERG_RETURN_UNEXPECTED(validate_context(ctx.ns, ctx.table));
        ICEBERG_ASSIGN_OR_RAISE(auto identity, table_identity(ctx.ns, ctx.table));
        ICEBERG_ASSIGN_OR_RAISE(auto current, GetTableMetadataLocation(ctx.ns, ctx.table));
        if (identity != ctx.table_id || !current || *current != head)
            return CommitFailed("table head changed during no-op confirmation");
        try {
            Statement receipt(db_, "INSERT INTO ice_unchanged_writes VALUES(?,?,?,?,?,?,?)");
            receipt.bind(1, catalog_);
            receipt.bind(2, ctx.operation_id);
            receipt.bind(3, ctx.payload);
            receipt.bind(4, ctx.table_id);
            receipt.bind(5, ctx.ns);
            receipt.bind(6, ctx.table);
            receipt.bind(7, head);
            receipt.next();
            ICEBERG_RETURN_UNEXPECTED(save_commit_result(ctx, result));
            return finish_write();
        } catch (const SqlError &e) {
            return error(e);
        }
    });
    if (status && publication_observer) publication_observer(true);
    return status;
}
Status SqliteStore::record(std::string_view ns, std::string_view table, std::string_view location) {
    try {
        Statement s(db_, "INSERT INTO ice_commits VALUES(?,?,?,?,?,?,?)");
        s.bind(1, catalog_);
        s.bind(2, context_->operation_id);
        s.bind(3, context_->payload);
        s.bind(4, context_->table_id);
        s.bind(5, ns);
        s.bind(6, table);
        s.bind(7, location);
        s.next();
        ICEBERG_RETURN_UNEXPECTED(finish_write());
        // Coalesce notifications at the same durable boundary as the table head.
        Statement probe(db_, "INSERT INTO ice_rewrite_probes(catalog,table_id,ns,name,base) VALUES(?,?,?,?,?) "
            "ON CONFLICT(catalog,table_id) DO UPDATE SET base=excluded.base");
        probe.bind(1,catalog_);probe.bind(2,context_->table_id);probe.bind(3,ns);
        probe.bind(4,table);probe.bind(5,location);probe.next();
        Statement check(db_, "INSERT INTO ice_data_rewrite_checks(catalog,table_id,ns,name,base) VALUES(?,?,?,?,?) "
            "ON CONFLICT(catalog,table_id) DO UPDATE SET base=excluded.base");
        check.bind(1,catalog_);check.bind(2,context_->table_id);check.bind(3,ns);
        check.bind(4,table);check.bind(5,location);check.next();

        if (context_->payload == kManifestRewritePayload) {
            Statement done(db_, "UPDATE ice_maintenance SET after=?,state='done',error='' "
                "WHERE catalog=? AND operation=? AND state='queued'");
            done.bind(1,location);done.bind(2,catalog_);done.bind(3,context_->operation_id);done.next();
            if (sqlite3_changes(db_) != 1)
                return ValidationFailed("manifest rewrite requires a queued job");
            return {};
        }
        Statement pending(db_,"SELECT 1 FROM ice_maintenance WHERE catalog=? AND operation=?");
        pending.bind(1,catalog_);pending.bind(2,context_->operation_id);
        if(pending.next()) {
            Statement plan(db_,"SELECT 1 FROM ice_gc_plans WHERE catalog=? AND operation=? AND metadata=?");
            plan.bind(1,catalog_);plan.bind(2,context_->operation_id);plan.bind(3,location);
            if(!plan.next())return ValidationFailed("expiration publication requires a sealed GC generation");
        }
        Statement maintenance(db_, "UPDATE ice_maintenance SET after=?,state='published',error='' WHERE catalog=? AND operation=?");
        maintenance.bind(1,location);maintenance.bind(2,catalog_);maintenance.bind(3,context_->operation_id);maintenance.next();
        if(sqlite3_changes(db_)) {
            Statement retire(db_, "INSERT OR IGNORE INTO ice_retired_versions SELECT catalog,path FROM ice_gc_retire WHERE catalog=? AND operation=? AND metadata=?");
            retire.bind(1,catalog_);retire.bind(2,context_->operation_id);retire.bind(3,location);retire.next();
        }
        return {};
    } catch (const SqlError &e) {
        return error(e);
    }
}
Status SqliteStore::mutate(const std::function<Status()> &body) {
    std::lock_guard lock(mutex_);
    return transaction_ ? body() : RunInTransaction(body);
}
Status SqliteStore::InsertTable(std::string_view ns, std::string_view table, std::string_view location) {
    if (publication_observer)
        publication_observer(false);
    auto status = mutate([&]() -> Status {
        ICEBERG_RETURN_UNEXPECTED(validate_context(ns, table));
        try {
            Statement s(db_, "INSERT INTO ice_tables VALUES(?,?,?,?,?,NULL)");
            s.bind(1, catalog_);
            s.bind(2, ns);
            s.bind(3, table);
            s.bind(4, context_->table_id);
            s.bind(5, location);
            s.next();
        } catch (const SqlError &e) {
            return error(e);
        }
        return record(ns, table, location);
    });
    if (status && !transaction_ && publication_observer)
        publication_observer(true);
    return status;
}
Result<int64_t> SqliteStore::UpdateTableMetadataLocation(std::string_view ns, std::string_view table,
                                                         std::string_view location, std::string_view previous,
                                                         std::string_view expected) {
    int64_t changed = 0;
    if (publication_observer)
        publication_observer(false);
    auto status = mutate([&]() -> Status {
        ICEBERG_RETURN_UNEXPECTED(validate_context(ns, table));
        if (!context_->overwrite_base.empty() && context_->overwrite_base != expected)
            return CommitFailed("overwrite conflict: base head changed");
        try {
            Statement schema(db_,"SELECT base FROM ice_schema_updates WHERE catalog=? AND operation=?");schema.bind(1,catalog_);schema.bind(2,context_->operation_id);
            if(schema.next() && schema.text(0)!=expected)return CommitFailed("Schema update base changed");
            Statement maintenance(db_,"SELECT base FROM ice_maintenance WHERE catalog=? AND operation=?");
            maintenance.bind(1,catalog_);maintenance.bind(2,context_->operation_id);
            if(maintenance.next() && maintenance.text(0)!=expected)return CommitFailed("maintenance base head changed");
            Statement s(db_, "UPDATE ice_tables SET metadata=?,previous=? WHERE catalog=? AND ns=? AND "
                             "name=? AND table_id=? AND metadata=?");
            s.bind(1, location);
            s.bind(2, previous);
            s.bind(3, catalog_);
            s.bind(4, ns);
            s.bind(5, table);
            s.bind(6, context_->table_id);
            s.bind(7, expected);
            s.next();
            changed = sqlite3_changes64(db_);
        } catch (const SqlError &e) {
            return error(e);
        }
        if (changed)
            return record(ns, table, location);
        return {};
    });
    if (!status)
        return unexpected(status.error());
    if (changed && !transaction_ && publication_observer)
        publication_observer(true);
    return changed;
}
Result<int64_t> SqliteStore::DeleteTable(std::string_view ns, std::string_view table) {
    if (!drop_context) return NotSupported("explicit drop context required");
    const auto d=*drop_context;
    auto result=RunInTransaction([&]() -> Status {
        try {
            if(d.catalog!=catalog_ || d.ns!=ns || d.table!=table || !valid(d.operation) ||
               !valid(d.table_id) || !valid(d.metadata) || (d.mode!="retain" && d.mode!="purge"))
                return InvalidArgument("invalid drop context");
            Statement receipt(db_,"SELECT 1 FROM ice_management WHERE operation=?");receipt.bind(1,d.operation);
            if(receipt.next())return CommitFailed("management operation already used");
            // DROP admission owns this operation ID. The abort fence is checked
            // in the same transaction as the irreversible directory update.
            Statement admission(db_,"SELECT catalog FROM ice_schema_clients WHERE operation=? AND length(base)=0");
            admission.bind(1,d.operation);
            const bool registered=admission.next();
            if(registered!=sql_drop_context || (registered && admission.text(0)!=catalog_))
                return CommitFailed("drop operation has different admission");
            Statement aborted(db_,"SELECT 1 FROM ice_sql_drop_aborts WHERE operation=?");
            aborted.bind(1,d.operation);
            if(aborted.next())return CommitFailed("SQL drop operation was aborted");
            ICEBERG_ASSIGN_OR_RAISE(auto identity,table_identity(ns,table));
            ICEBERG_ASSIGN_OR_RAISE(auto head,GetTableMetadataLocation(ns,table));
            if(identity!=d.table_id || !head || *head!=d.metadata)return CommitFailed("drop target identity or head changed");
            Statement writes(db_,"SELECT 1 FROM ice_operations WHERE catalog=? AND table_id=? AND state IN ('preparing','ready','committing') LIMIT 1");
            writes.bind(1,catalog_);writes.bind(2,d.table_id);if(writes.next())return CommitFailed("table retains unresolved writes; resolve before drop");
            Statement maintenance(db_,"SELECT 1 FROM ice_maintenance m JOIN ice_operations w ON w.catalog=m.catalog AND w.operation=m.operation WHERE m.catalog=? AND w.table_id=? AND m.state IN ('queued','published') LIMIT 1");
            maintenance.bind(1,catalog_);maintenance.bind(2,d.table_id);if(maintenance.next())return CommitFailed("table maintenance pending");
            Statement ambiguous(db_,"SELECT 1 FROM ice_reads r LEFT JOIN ice_read_transactions t ON t.catalog=r.catalog AND t.pin_id=r.read_id LEFT JOIN ice_read_identity i ON i.catalog=t.catalog AND i.transaction_id=t.transaction_id WHERE r.catalog=? AND r.ns=? AND r.name=? AND r.released=0 AND (i.table_id IS NULL OR i.metadata!=r.metadata OR t.state!='active' OR NOT EXISTS(SELECT 1 FROM ice_commits c WHERE c.catalog=r.catalog AND c.metadata=r.metadata AND c.table_id=i.table_id AND c.ns=r.ns AND c.name=r.name)) LIMIT 1");
            ambiguous.bind(1,catalog_);ambiguous.bind(2,ns);ambiguous.bind(3,table);if(ambiguous.next())return CommitFailed("unresolved legacy read identity");
            if(publication_observer)publication_observer(false);
            Statement tombstone(db_,"INSERT INTO ice_drops VALUES(?,?,?,?,?,?,?,?,?,'')");
            int n=1;for(const auto *v:{&d.operation,&d.catalog,&d.ns,&d.table,&d.table_id,&d.metadata,&d.payload,&d.mode})tombstone.bind(n++,*v);
            tombstone.bind(n,d.mode=="retain"?"retained":"waiting_readers");tombstone.next();
            Statement remove(db_,"DELETE FROM ice_tables WHERE catalog=? AND ns=? AND name=? AND table_id=? AND metadata=?");
            remove.bind(1,catalog_);remove.bind(2,ns);remove.bind(3,table);remove.bind(4,d.table_id);remove.bind(5,d.metadata);remove.next();
            if(sqlite3_changes(db_)!=1)return CommitFailed("drop target changed");
            Statement probe(db_,"DELETE FROM ice_rewrite_probes WHERE catalog=? AND table_id=?");
            probe.bind(1,catalog_);probe.bind(2,d.table_id);probe.next();
            Statement check(db_,"DELETE FROM ice_data_rewrite_checks WHERE catalog=? AND table_id=?");
            check.bind(1,catalog_);check.bind(2,d.table_id);check.next();
            Statement save(db_,"INSERT INTO ice_management(operation,payload) VALUES(?,?)");save.bind(1,d.operation);save.bind(2,d.payload);save.next();
            return {};
        } catch(const SqlError &e) {return error(e);}
    });
    if(!result)return unexpected(result.error());return 1;
}
Result<int64_t> SqliteStore::RenameTable(std::string_view, std::string_view, std::string_view,
                                         std::string_view) {
    return NotSupported("rename requires service identity and recovery protocol");
}
} // namespace lemo::metadata

namespace lemo::metadata {
using namespace iceberg;
Status SqliteStore::enable_query_only() {
    return exec("PRAGMA query_only=ON");
}
Result<std::optional<SqliteStore::WriteReceiptRow>> SqliteStore::lookup_write_receipt(std::string_view operation) {
    std::lock_guard lock(mutex_);
    try {
        // One SQLite statement observes publication and its seal summary (or legacy selection).
        Statement row(db_,
            "SELECT w.state,w.table_id,coalesce(c.metadata,u.metadata,''),coalesce(w.selected,''),"
            "(SELECT count(*) FROM ice_commits h WHERE h.catalog=w.catalog AND h.table_id=w.table_id "
            "AND h.rowid<=(SELECT v.rowid FROM ice_commits v WHERE v.catalog=w.catalog "
            "AND v.table_id=w.table_id AND v.metadata=coalesce(c.metadata,u.metadata))) "
            ",coalesce(d.rows,'') FROM ice_operations w LEFT JOIN ice_commits c ON c.catalog=w.catalog AND c.operation=w.operation "
            "LEFT JOIN ice_unchanged_writes u ON u.catalog=w.catalog AND u.operation=w.operation "
            "LEFT JOIN ice_deleted_rows d ON d.catalog=w.catalog AND d.operation=w.operation "
            "WHERE w.payload GLOB 'pg_receipt *' AND w.operation=?");
        row.bind(1, operation);
        if (!row.next()) return std::optional<WriteReceiptRow>{};
        const auto count = row.text(5);
        return std::optional(WriteReceiptRow{row.text(0), row.text(1), row.text(2), row.bytes(3), row.integer(4),
            count.empty() ? std::nullopt : std::optional<uint64_t>(std::stoull(count))});
    } catch (const SqlError &e) {
        return error(e);
    }
}
Result<std::optional<uint64_t>> SqliteStore::deleted_rows(const CommitContext &ctx) {
    std::lock_guard lock(mutex_);
    try {
        Statement row(db_, "SELECT rows FROM ice_deleted_rows WHERE catalog=? AND operation=?");
        row.bind(1, catalog_);
        row.bind(2, ctx.operation_id);
        if (!row.next()) return std::optional<uint64_t>{};
        return std::optional<uint64_t>(std::stoull(row.text(0)));
    } catch (const SqlError &e) {
        return error(e);
    }
}
Result<std::optional<SqliteStore::RewriteOperation>> SqliteStore::lookup_rewrite(
    std::string_view ns, std::string_view table, std::string_view operation) {
    std::lock_guard lock(mutex_);
    try {
        Statement row(db_,
            "SELECT w.state,w.payload,coalesce(c.error,'') FROM ice_operations w "
            "LEFT JOIN ice_rewrite_conflicts c ON c.catalog=w.catalog AND c.operation=w.operation "
            "WHERE w.catalog=? AND w.ns=? AND w.name=? AND w.operation=? AND (w.payload GLOB 'rewrite_partition *' OR w.payload GLOB 'rewrite_files *')");
        row.bind(1,catalog_);
        row.bind(2,ns);
        row.bind(3,table);
        row.bind(4,operation);
        if (!row.next()) return std::optional<RewriteOperation>{};
        return std::optional(RewriteOperation{row.text(0),row.text(1),row.text(2)});
    } catch (const SqlError &e) {
        return error(e);
    }
}
Result<std::optional<SqliteStore::HandoffReceipt>> SqliteStore::handoff_receipt(std::string_view operation) {
    std::lock_guard lock(mutex_);
    try {
        Statement row(db_, "SELECT o.payload,h.digest,o.state FROM ice_handoff_receipts h LEFT JOIN ice_operations o "
                           "ON h.catalog=o.catalog AND h.operation=o.operation WHERE h.operation=?");
        row.bind(1, operation);
        if (!row.next()) return std::optional<HandoffReceipt>{};
        auto state = row.bytes(2);
        if (state != "committed" && state != "aborted")
            return ValidationFailed("missing terminal operation for compacted handoff");
        return std::optional(HandoffReceipt{row.bytes(0), row.text(1)});
    } catch (const SqlError &e) { return error(e); }
}

Result<bool> SqliteStore::compact_handoff(const CommitContext &ctx, std::string_view digest) {
    // The transaction already stores the request and idempotent outcome. Only
    // index its global handoff key and preserve the immutable selection digest.
    if (digest.size()!=64) return InvalidArgument("invalid handoff digest");
    std::lock_guard lock(mutex_);
    try {
        Statement save(db_, "INSERT INTO ice_handoff_receipts(operation,catalog,digest) "
            "SELECT operation,catalog,? FROM ice_operations WHERE catalog=? AND operation=? AND payload=? "
            "AND table_id=? AND ns=? AND name=? AND state IN ('committed','aborted') "
            "ON CONFLICT(operation) DO NOTHING");
        save.bind(1,digest); save.bind(2,catalog_); save.bind(3,ctx.operation_id);
        save.bind(4,ctx.payload); save.bind(5,ctx.table_id); save.bind(6,ctx.ns); save.bind(7,ctx.table);
        save.next();
        // A crash after SQLite commit and before unlink must be retryable.
        Statement check(db_, "SELECT 1 FROM ice_handoff_receipts h JOIN ice_operations o USING(catalog,operation) "
            "WHERE h.operation=? AND h.catalog=? AND h.digest=? AND o.payload=? AND o.state IN ('committed','aborted')");
        check.bind(1,ctx.operation_id); check.bind(2,catalog_); check.bind(3,digest); check.bind(4,ctx.payload);
        return check.next();
    } catch (const SqlError &e) { return error(e); }
}

Result<std::string> SqliteStore::write_state(const CommitContext &ctx) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(
            db_, "SELECT payload,table_id,ns,name,state FROM ice_operations WHERE catalog=? AND operation=?");
        s.bind(1, catalog_);
        s.bind(2, ctx.operation_id);
        if (!s.next())
            return NotFound("write operation not found");
        if (s.text(0) != ctx.payload || s.text(1) != ctx.table_id || s.text(2) != ctx.ns ||
            s.text(3) != ctx.table)
            return ctx.schema_base.empty()?ValidationFailed("operation ID reused with different content"):CommitFailed("operation ID reused with different content");
        return s.text(4);
    } catch (const SqlError &e) {
        return error(e);
    }
}
Result<std::string> SqliteStore::fence_unregistered_rewrite(const CommitContext &ctx) {
    if (!valid(ctx.operation_id) || !valid(ctx.table_id) || !valid(ctx.ns) || !valid(ctx.table) ||
        ctx.payload.empty() || ctx.payload.size() > 1048576)
        return InvalidArgument("invalid rewrite identity or payload");
    std::string result;
    auto status = RunInTransaction([&]() -> Status {
        try {
            Statement insert(db_, "INSERT OR IGNORE INTO ice_operations VALUES(?,?,?,?,?,?,'aborted',NULL)");
            insert.bind(1,catalog_);
            insert.bind(2,ctx.operation_id);
            insert.bind(3,ctx.payload);
            insert.bind(4,ctx.table_id);
            insert.bind(5,ctx.ns);
            insert.bind(6,ctx.table);
            insert.next();
            ICEBERG_ASSIGN_OR_RAISE(result,write_state(ctx));
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
    if (!status) return unexpected(status.error());
    return result;
}
Status SqliteStore::begin_write(const CommitContext &ctx,std::string_view base_metadata) {
    return RunInTransaction([&]() -> Status {return begin_write_locked(ctx,base_metadata);});
}
Status SqliteStore::validate_new_write(const CommitContext &ctx, std::string_view base_metadata) {
    std::lock_guard lock(mutex_);
    if (!valid(ctx.operation_id) || !valid(ctx.table_id) || !valid(ctx.ns) || !valid(ctx.table) ||
        ctx.payload.empty() || ctx.payload.size() > 1048576)
        return InvalidArgument("invalid write identity or payload");
    try {
        Statement dropped(db_, "SELECT 1 FROM ice_drops WHERE catalog=? AND table_id=?");
        dropped.bind(1, catalog_);
        dropped.bind(2, ctx.table_id);
        if (dropped.next()) return CommitFailed("table was dropped");
    } catch (const SqlError &e) {
        return error(e);
    }
    if (!base_metadata.empty()) {
        ICEBERG_ASSIGN_OR_RAISE(auto identity, table_identity(ctx.ns, ctx.table));
        if (identity != ctx.table_id) return CommitFailed("write target identity changed");
        if (!ctx.schema_base.empty()) {
            ICEBERG_ASSIGN_OR_RAISE(auto head, GetTableMetadataLocation(ctx.ns, ctx.table));
            if (!head || *head != ctx.schema_base || base_metadata != ctx.schema_base)
                return CommitFailed("Schema update base changed");
        }
        ICEBERG_ASSIGN_OR_RAISE(auto readable, version_readable(base_metadata));
        if (!readable) return NotFound("write base version expired");
    }
    return {};
}
Status SqliteStore::begin_write_locked(const CommitContext &ctx,std::string_view base_metadata) {
    auto state = write_state(ctx);
    if (state) return {};
    if (state.error().kind != ErrorKind::kNotFound)
        return unexpected(state.error());
    ICEBERG_RETURN_UNEXPECTED(validate_new_write(ctx, base_metadata));
    try {
        Statement s(db_, "INSERT INTO ice_operations VALUES(?,?,?,?,?,?,'preparing',NULL)");
        s.bind(1, catalog_);
        s.bind(2, ctx.operation_id);
        s.bind(3, ctx.payload);
        s.bind(4, ctx.table_id);
        s.bind(5, ctx.ns);
        s.bind(6, ctx.table);
        s.next();
        if(!ctx.schema_base.empty()) {
            Statement kind(db_,"INSERT INTO ice_schema_updates VALUES(?,?,?)");kind.bind(1,catalog_);kind.bind(2,ctx.operation_id);kind.bind(3,ctx.schema_base);kind.next();
        }
        return {};
    } catch (const SqlError &e) {
        return error(e);
    }
}
Status SqliteStore::seal_write(const CommitContext &ctx, std::string_view selected,
                               const std::vector<std::string> &winner_paths) {
    if (selected.size() > metadata_seal_selection_limit)
        return InvalidArgument("selected file record too large");
    return RunInTransaction([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        try {
            Statement existing(db_, "SELECT selected FROM ice_operations WHERE catalog=? AND operation=?");
            existing.bind(1, catalog_);
            existing.bind(2, ctx.operation_id);
            existing.next();
            if (sqlite3_column_type(existing.stmt, 0) != SQLITE_NULL) {
                if (existing.text(0) != selected)
                    return ValidationFailed("selected file set already sealed differently");
                if (state == "aborted")
                    return ValidationFailed("write is aborted");
                return {};
            }
            if (state != "preparing")
                return ValidationFailed("write is not preparing");
            Statement tracked(db_, "SELECT 1 FROM ice_write_attempts WHERE catalog=? AND operation=? LIMIT 1");
            tracked.bind(1,catalog_);
            tracked.bind(2,ctx.operation_id);
            if (tracked.next()) {
                if (winner_paths.empty()) return ValidationFailed("registered attempts require exact winners");
                Statement discard(db_, "UPDATE ice_write_attempts SET discarded=1 WHERE catalog=? AND operation=?");
                discard.bind(1,catalog_);
                discard.bind(2,ctx.operation_id);
                discard.next();
                for (const auto &path : winner_paths) {
                    Statement winner(db_,
                        "UPDATE ice_write_attempts SET discarded=0 WHERE catalog=? AND operation=? AND path=? "
                        "AND closed=1 AND EXISTS(SELECT 1 FROM ice_objects o WHERE o.catalog=ice_write_attempts.catalog "
                        "AND o.path=ice_write_attempts.path AND o.operation=ice_write_attempts.operation AND o.bytes>=0)");
                    winner.bind(1,catalog_);
                    winner.bind(2,ctx.operation_id);
                    winner.bind(3,path);
                    winner.next();
                    if (sqlite3_changes(db_) != 1) return ValidationFailed("winner attempt not registered and closed");
                }
                Statement queue(db_,
                    "INSERT OR IGNORE INTO ice_aborted_gc(catalog,path) SELECT a.catalog,a.path "
                    "FROM ice_write_attempts a JOIN ice_objects o ON o.catalog=a.catalog AND o.path=a.path "
                    "AND o.operation=a.operation WHERE a.catalog=? AND a.operation=? AND a.discarded=1 "
                    "AND a.closed=1 AND o.bytes>=0 AND length(o.sha256)=64");
                queue.bind(1,catalog_);
                queue.bind(2,ctx.operation_id);
                queue.next();
            }
            Statement s(db_,
                        "UPDATE ice_operations SET selected=?,state='ready' WHERE catalog=? AND operation=?");
            s.bind(1, selected);
            s.bind(2, catalog_);
            s.bind(3, ctx.operation_id);
            s.next();
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Status SqliteStore::mark_committing(const CommitContext &ctx) {
    return RunInTransaction([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        if (state == "committing" || state == "committed")
            return {};
        if (state != "ready")
            return ValidationFailed("write is not ready");
        try {
            Statement s(db_, "UPDATE ice_operations SET state='committing' WHERE catalog=? AND operation=?");
            s.bind(1, catalog_);
            s.bind(2, ctx.operation_id);
            s.next();
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Status SqliteStore::abort_write(const CommitContext &ctx, bool reclaim_objects, std::string_view conflict,
    std::string_view begin_base) {
    return RunInTransaction([&]() -> Status {
        if (!begin_base.empty()) {
            ICEBERG_RETURN_UNEXPECTED(begin_write_locked(ctx,begin_base));
        }
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        // A restart in committing is unresolved until receipt reconciliation.
        if (state == "committing")
            return CommitStateUnknown("resolve committing write before abort");
        if (state == "committed")
            return ValidationFailed("cannot abort a committed write");
        try {
            Statement s(db_, "UPDATE ice_operations SET state='aborted' WHERE catalog=? AND operation=?");
            s.bind(1, catalog_);
            s.bind(2, ctx.operation_id);
            s.next();
            if (!conflict.empty()) {
                Statement record(db_, "INSERT OR IGNORE INTO ice_rewrite_conflicts VALUES(?,?,?)");
                record.bind(1,catalog_);
                record.bind(2,ctx.operation_id);
                record.bind(3,conflict);
                record.next();
            }
            if (reclaim_objects) {
                Statement queue(db_,
                    "INSERT OR IGNORE INTO ice_aborted_gc(catalog,path) SELECT catalog,path FROM ice_objects "
                    "WHERE catalog=? AND operation=? AND bytes>=0 AND length(sha256)=64 AND NOT EXISTS("
                    "SELECT 1 FROM ice_write_attempts a WHERE a.catalog=ice_objects.catalog "
                    "AND a.path=ice_objects.path AND a.closed=0)");
                queue.bind(1,catalog_);
                queue.bind(2,ctx.operation_id);
                queue.next();
            }
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Result<std::string> SqliteStore::begin_read_transaction(std::string_view transaction_id,
    std::string_view ns, std::string_view table, int64_t revision, std::string_view expected_id) {
    if (!valid(transaction_id) || !valid(ns) || !valid(table) || revision < 0)
        return InvalidArgument("invalid read transaction");
    std::string location;
    auto status = RunInTransaction([&]() -> Status {
        try {
            Statement old(db_,
                "SELECT t.ns,t.name,t.state,r.metadata,r.released FROM ice_read_transactions t "
                "LEFT JOIN ice_reads r ON r.catalog=t.catalog AND r.read_id=t.pin_id "
                "WHERE t.catalog=? AND t.transaction_id=?");
            old.bind(1, catalog_); old.bind(2, transaction_id);
            if (old.next()) {
                if (old.text(0) != ns || old.text(1) != table || old.text(2) != "active" ||
                    sqlite3_column_type(old.stmt, 4)==SQLITE_NULL || sqlite3_column_int(old.stmt, 4))
                    return ValidationFailed("read transaction reused or already finished");
                location = old.text(3);
                // Acquisition already owns a write transaction. Recover only
                // this legacy identity, without migrating on ordinary reads.
                Statement repair(db_, "INSERT OR IGNORE INTO ice_read_identity "
                    "SELECT t.catalog,t.transaction_id,min(c.table_id),r.metadata,0 "
                    "FROM ice_read_transactions t JOIN ice_reads r ON r.catalog=t.catalog AND r.read_id=t.pin_id "
                    "JOIN ice_commits c ON c.catalog=t.catalog AND c.metadata=r.metadata AND c.ns=t.ns AND c.name=t.name "
                    "WHERE t.catalog=? AND t.transaction_id=? AND t.state='active' AND r.released=0 "
                    "AND NOT EXISTS(SELECT 1 FROM ice_read_identity i WHERE i.catalog=t.catalog AND i.transaction_id=t.transaction_id) "
                    "GROUP BY t.catalog,t.transaction_id HAVING count(DISTINCT c.table_id)=1");
                repair.bind(1, catalog_); repair.bind(2, transaction_id); repair.next();
                ICEBERG_ASSIGN_OR_RAISE(auto saved,read_identity(transaction_id));
                if(!expected_id.empty() && saved.table_id!=expected_id)return CommitFailed("read table identity changed");
                if (revision > 0) {
                    ICEBERG_ASSIGN_OR_RAISE(auto fixed_revision, revision_by_id(saved.table_id, location));
                    if (fixed_revision != revision)
                        return ValidationFailed("read transaction reused with another revision");
                }
                return {};
            }
            ICEBERG_ASSIGN_OR_RAISE(auto head, GetTableMetadataLocation(ns, table));
            if (!head) return NoSuchTable("table not found");
            location = *head;
            ICEBERG_ASSIGN_OR_RAISE(auto table_id,table_identity(ns,table));
            if(!expected_id.empty() && table_id!=expected_id)return CommitFailed("read table identity changed");
            if (revision > 0) {
                Statement historical(db_,
                    "SELECT metadata FROM ice_commits WHERE catalog=? AND table_id=? ORDER BY rowid LIMIT 1 OFFSET ?");
                historical.bind(1, catalog_);
                historical.bind(2, table_id);
                sqlite3_bind_int64(historical.stmt, 3, revision - 1);
                if (!historical.next()) return NotFound("catalog revision not found");
                location = historical.text(0);
            }
            ICEBERG_ASSIGN_OR_RAISE(auto readable, version_readable(location));
            if(!readable)return NotFound("table version expired");
            Statement identity(db_, "SELECT 'tm-pin-' || lower(hex(randomblob(32)))");
            if (!identity.next()) return IOError("cannot allocate read protection");
            const auto pin_id = identity.text(0);
            Statement pin(db_, "INSERT INTO ice_reads VALUES(?,?,?,?,?,0)");
            pin.bind(1, catalog_); pin.bind(2, pin_id); pin.bind(3, ns);
            pin.bind(4, table); pin.bind(5, location); pin.next();
            Statement transaction(db_, "INSERT INTO ice_read_transactions VALUES(?,?,?,?,?,'active')");
            transaction.bind(1, catalog_); transaction.bind(2, transaction_id);
            transaction.bind(3, ns); transaction.bind(4, table); transaction.bind(5, pin_id);
            transaction.next();
            ICEBERG_ASSIGN_OR_RAISE(auto fixed_revision,revision_by_id(table_id,location));
            Statement identity_row(db_,"INSERT INTO ice_read_identity VALUES(?,?,?,?,?)");identity_row.bind(1,catalog_);identity_row.bind(2,transaction_id);identity_row.bind(3,table_id);identity_row.bind(4,location);sqlite3_bind_int64(identity_row.stmt,5,fixed_revision);identity_row.next();
            return {};
        } catch (const SqlError &e) { return error(e); }
    });
    if (!status) return unexpected(status.error());
    return location;
}
Status SqliteStore::finish_read_transaction(std::string_view transaction_id,
    std::string_view ns, std::string_view table, bool commit, bool cancel_missing) {
    if (!valid(transaction_id) || !valid(ns) || !valid(table))
        return InvalidArgument("invalid read transaction");
    return RunInTransaction([&]() -> Status {
        try {
            Statement transaction(db_,
                "SELECT ns,name,pin_id,state FROM ice_read_transactions WHERE catalog=? AND transaction_id=?");
            transaction.bind(1, catalog_); transaction.bind(2, transaction_id);
            if (!transaction.next()) {
                if(!cancel_missing || commit)return NotFound("read transaction not found");
                // A durable cancellation fence must precede any late Begin RPC.
                Statement cancelled(db_,"INSERT INTO ice_read_transactions VALUES(?,?,?,?,?,'aborted')");
                cancelled.bind(1,catalog_);cancelled.bind(2,transaction_id);cancelled.bind(3,ns);
                cancelled.bind(4,table);cancelled.bind(5,"tm-cancelled-"+std::string(transaction_id));
                cancelled.next();return {};
            }
            if (transaction.text(0) != ns || transaction.text(1) != table)
                return ValidationFailed("read transaction table mismatch");
            const std::string terminal = commit ? "committed" : "aborted";
            const auto state = transaction.text(3);
            if (state == terminal) return {};
            if (state != "active") return ValidationFailed("read transaction already finished differently");
            const auto pin_id = transaction.text(2);
            Statement release(db_, "DELETE FROM ice_reads WHERE catalog=? AND read_id=?");
            release.bind(1, catalog_); release.bind(2, pin_id); release.next();
            Statement finish(db_,
                "UPDATE ice_read_transactions SET state=? WHERE catalog=? AND transaction_id=?");
            finish.bind(1, terminal); finish.bind(2, catalog_); finish.bind(3, transaction_id); finish.next();
            return {};
        } catch (const SqlError &e) { return error(e); }
    });
}
Status SqliteStore::compact_finished_read_pins() {
    return RunInTransaction([&]() -> Status {
        try {
            Statement clean(db_, "DELETE FROM ice_reads WHERE catalog=? AND released=1 AND read_id IN "
                "(SELECT pin_id FROM ice_read_transactions WHERE catalog=? AND state IN ('committed','aborted'))");
            clean.bind(1,catalog_);clean.bind(2,catalog_);clean.next();return {};
        } catch(const SqlError &e) {return error(e);}
    });
}
Status SqliteStore::visit_terminal_writes(const std::function<void(std::string,std::string)> &visit) {
    std::lock_guard lock(mutex_);
    try {
        Statement rows(db_, "SELECT payload,coalesce(selected,'') FROM ice_operations "
            "WHERE payload NOT LIKE 'LEMO_EXPIRE %' AND catalog=? AND state IN ('committed','aborted') "
            "AND (selected GLOB '[0-9]*' OR selected GLOB 'matched_rows *' OR selected GLOB 'seal_log_v1 *' "
            "OR (state='aborted' AND selected IS NULL))");
        rows.bind(1,catalog_);
        while(rows.next())visit(rows.text(0),rows.text(1));
        return {};
    } catch(const SqlError &e) {return error(e);}
}
Result<bool> SqliteStore::is_pinned(std::string_view metadata) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "SELECT 1 FROM ice_reads WHERE catalog=? AND metadata=? AND released=0 LIMIT 1");
        s.bind(1, catalog_);
        s.bind(2, metadata);
        return s.next();
    } catch (const SqlError &e) {
        return error(e);
    }
}
} // namespace lemo::metadata

namespace lemo::metadata {
using namespace iceberg;
Result<std::optional<std::string>> SqliteStore::seal_record(const CommitContext &ctx) {
    std::lock_guard lock(mutex_);
    ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
    try {
        Statement s(db_, "SELECT selected FROM ice_operations WHERE catalog=? AND operation=?");
        s.bind(1, catalog_);
        s.bind(2, ctx.operation_id);
        s.next();
        if (sqlite3_column_type(s.stmt, 0) == SQLITE_NULL)
            return std::optional<std::string>{};
        return std::optional(s.text(0));
    } catch (const SqlError &e) {
        return error(e);
    }
}
Status SqliteStore::compact_terminal_seal(const CommitContext &ctx, std::string_view previous,
                                          std::string_view summary) {
    return RunInTransaction([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        if (state != "committed" && state != "aborted")
            return ValidationFailed("seal compaction requires a terminal write");
        try {
            Statement update(db_, "UPDATE ice_operations SET selected=? WHERE catalog=? AND operation=? AND selected=?");
            update.bind(1, summary);
            update.bind(2, catalog_);
            update.bind(3, ctx.operation_id);
            update.bind(4, previous);
            update.next();
            if (sqlite3_changes(db_) != 1)
                return ValidationFailed("seal record changed during compaction");
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Status SqliteStore::reconcile_unpublished(const CommitContext &ctx) {
    // Caller must own the exclusive service/process lock and serialize operations.
    return RunInTransaction([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        ICEBERG_ASSIGN_OR_RAISE(auto result, receipt(ctx));
        if (result)
            return {};
        if (state != "committing")
            return {};
        try {
            Statement s(db_, "UPDATE ice_operations SET state='ready' WHERE catalog=? AND operation=?");
            s.bind(1, catalog_);
            s.bind(2, ctx.operation_id);
            s.next();
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Result<std::string> SqliteStore::table_identity(std::string_view ns, std::string_view table) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "SELECT table_id FROM ice_tables WHERE catalog=? AND ns=? AND name=?");
        s.bind(1, catalog_);
        s.bind(2, ns);
        s.bind(3, table);
        if (!s.next())
            return NoSuchTable("unknown table");
        return s.text(0);
    } catch (const SqlError &e) {
        return error(e);
    }
}
Status SqliteStore::reserve_object(const CommitContext &ctx, std::string_view path) {
    return mutate([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        if (state == "aborted" || state == "committed")
            return ValidationFailed("cannot reserve after termination");
        try {
            Statement fence(db_, "SELECT 1 FROM ice_gc_fences WHERE catalog=? AND path=?");
            fence.bind(1,catalog_);fence.bind(2,path);if(fence.next())return ValidationFailed("object is fenced for GC");
            Statement old(db_, "SELECT operation FROM ice_objects WHERE catalog=? AND path=?");
            old.bind(1, catalog_);
            old.bind(2, path);
            if (old.next()) {
                if (old.text(0) != ctx.operation_id)
                    return ValidationFailed("object belongs to another operation");
                return {};
            }
            Statement s(db_, "INSERT INTO ice_objects(catalog,path,operation) VALUES(?,?,?)");
            s.bind(1, catalog_);
            s.bind(2, path);
            s.bind(3, ctx.operation_id);
            s.next();
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Status SqliteStore::acknowledge_object(const CommitContext &ctx, std::string_view path, int64_t bytes,
                                       std::string_view sha, std::string_view gc_identity) {
    return RunInTransaction([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        if (state == "aborted" || state == "committed")
            return ValidationFailed("cannot acknowledge after termination");
        try {
            Statement attempt(db_, "SELECT closed FROM ice_write_attempts WHERE catalog=? AND path=?");
            attempt.bind(1,catalog_);
            attempt.bind(2,path);
            if (attempt.next() && !attempt.integer(0))
                return ValidationFailed("Attempt close must be confirmed before file acceptance");
            Statement fence(db_, "SELECT 1 FROM ice_gc_fences WHERE catalog=? AND path=?");
            fence.bind(1,catalog_);fence.bind(2,path);if(fence.next())return ValidationFailed("object is fenced for GC");
            Statement old(db_,
                          "SELECT bytes,sha256,coalesce(gc_identity,'') FROM ice_objects WHERE catalog=? AND path=? AND operation=?");
            old.bind(1, catalog_);
            old.bind(2, path);
            old.bind(3, ctx.operation_id);
            if (!old.next())
                return ValidationFailed("object not reserved");
            if (sqlite3_column_int64(old.stmt, 0) >= 0 &&
                (sqlite3_column_int64(old.stmt, 0) != bytes || old.text(1) != sha))
                return ValidationFailed("immutable object content changed");
            if (!gc_identity.empty()) {
                if (!old.text(2).empty() && old.text(2) != gc_identity)
                    return ValidationFailed("immutable HDFS object identity changed");
                Statement upload(db_, "SELECT inode FROM ice_partition_upload_inodes WHERE catalog=? AND path=?");
                upload.bind(1, catalog_);
                upload.bind(2, path);
                if (upload.next() && !gc_identity.ends_with(":" + upload.text(0)))
                    return ValidationFailed("sealed HDFS inode differs from the registered upload");
            }
            Statement s(db_,
                        "UPDATE ice_objects SET bytes=?,sha256=?,gc_identity=coalesce(gc_identity,nullif(?,'')) "
                        "WHERE catalog=? AND path=? AND operation=?");
            sqlite3_bind_int64(s.stmt, 1, bytes);
            s.bind(2, sha);
            s.bind(3, gc_identity);
            s.bind(4, catalog_);
            s.bind(5, path);
            s.bind(6, ctx.operation_id);
            s.next();
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Status SqliteStore::record_attempt(const CommitContext &ctx, std::string_view path,
                                   std::string_view worker, int64_t bytes, std::string_view sha,
                                   std::string_view previous_worker,std::string_view parent) {
    return mutate([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        try {
            Statement existing(db_,
                "SELECT operation,worker,discarded,closed FROM ice_write_attempts WHERE catalog=? AND path=?");
            existing.bind(1,catalog_);
            existing.bind(2,path);
            bool registered = existing.next();
            if (!registered && !parent.empty() && bytes>=0) {
                Statement owner(db_,"SELECT 1 FROM ice_write_attempts WHERE catalog=? AND path=? AND operation=? AND worker=?");
                owner.bind(1,catalog_);owner.bind(2,parent);owner.bind(3,ctx.operation_id);owner.bind(4,worker);
                if(!owner.next())return ValidationFailed("partition file does not match the registered Attempt");
                // The whole namespace is admitted before dispatch. Extend its
                // exact object ledger only with definitive close evidence.
                Statement reserve(db_,"INSERT INTO ice_objects(catalog,path,operation) "
                    "SELECT ?,?,? WHERE NOT EXISTS(SELECT 1 FROM ice_gc_fences WHERE catalog=? AND path=?)");
                reserve.bind(1,catalog_);reserve.bind(2,path);reserve.bind(3,ctx.operation_id);
                reserve.bind(4,catalog_);reserve.bind(5,path);reserve.next();
                if(sqlite3_changes(db_)!=1)return ValidationFailed("partition file is fenced");
                Statement child(db_,"INSERT INTO ice_write_attempts(catalog,path,operation,worker,discarded) VALUES(?,?,?,?,?)");
                child.bind(1,catalog_);child.bind(2,path);child.bind(3,ctx.operation_id);child.bind(4,worker);
                child.bind(5,state=="preparing"?"0":"1");child.next();
                ICEBERG_RETURN_UNEXPECTED(record_attempt(ctx,path,worker,bytes,sha));
                return {};
            }
            if (registered && existing.text(0)!=ctx.operation_id)
                return ValidationFailed("attempt operation changed");
            if (bytes < 0) {
                if (state!="preparing") return ValidationFailed("attempt dispatch after write selection");
                if (registered) {
                    if (existing.text(1)==worker) return {};
                    if (previous_worker.empty() || existing.text(1)!=previous_worker || existing.integer(3))
                        return ValidationFailed("attempt Worker changed without definitive busy rejection");
                    Statement started(db_,"SELECT 1 FROM ice_partition_uploads WHERE catalog=? AND root=?");
                    started.bind(1,catalog_);started.bind(2,path);
                    if(started.next())return ValidationFailed("cannot transfer an Attempt with registered uploads");
                    Statement move(db_, "UPDATE ice_write_attempts SET worker=? WHERE catalog=? AND path=?");
                    move.bind(1,worker);
                    move.bind(2,catalog_);
                    move.bind(3,path);
                    move.next();
                    return {};
                }
                if (!previous_worker.empty()) return ValidationFailed("busy Attempt registration missing");
                ICEBERG_RETURN_UNEXPECTED(reserve_object(ctx,path));
                Statement insert(db_,
                    "INSERT INTO ice_write_attempts(catalog,path,operation,worker) VALUES(?,?,?,?)");
                insert.bind(1,catalog_);
                insert.bind(2,path);
                insert.bind(3,ctx.operation_id);
                insert.bind(4,worker);
                insert.next();
                return {};
            }
            if (!registered || existing.text(1)!=worker)
                return ValidationFailed("closed Attempt does not match the registered Worker");
            const bool disposable = existing.integer(2) || state=="aborted";
            Statement object(db_,
                "SELECT bytes,sha256 FROM ice_objects WHERE catalog=? AND path=? AND operation=?");
            object.bind(1,catalog_);
            object.bind(2,path);
            object.bind(3,ctx.operation_id);
            if (!object.next()) return ValidationFailed("attempt object reservation missing");
            if (object.integer(0)>=0) {
                if (object.integer(0)!=bytes || object.text(1)!=sha)
                    return ValidationFailed("closed attempt content changed");
            } else {
                if (state!="preparing" && !disposable)
                    return ValidationFailed("selected attempt lacks prior close confirmation");
                Statement close(db_,
                    "UPDATE ice_objects SET bytes=?,sha256=? WHERE catalog=? AND path=? AND operation=?");
                sqlite3_bind_int64(close.stmt,1,bytes);
                close.bind(2,sha);
                close.bind(3,catalog_);
                close.bind(4,path);
                close.bind(5,ctx.operation_id);
                close.next();
            }
            Statement closed(db_, "UPDATE ice_write_attempts SET closed=1 WHERE catalog=? AND path=?");
            closed.bind(1,catalog_);
            closed.bind(2,path);
            closed.next();
            if (disposable) {
                Statement queue(db_, "INSERT OR IGNORE INTO ice_aborted_gc(catalog,path) VALUES(?,?)");
                queue.bind(1,catalog_);
                queue.bind(2,path);
                queue.next();
            }
            return {};
        } catch (const SqlError &e) { return error(e); }
    });
}
Result<bool> SqliteStore::reserve_partition_uploads(std::string_view root,std::string_view worker,
    const std::vector<Object> &files) {
    bool found=false;
    auto status=RunInTransaction([&]() -> Status {
        try {
            Statement owner(db_,"SELECT a.worker,w.state,a.discarded,a.closed FROM ice_write_attempts a "
                "JOIN ice_operations w ON w.catalog=a.catalog AND w.operation=a.operation WHERE a.catalog=? AND a.path=?");
            owner.bind(1,catalog_);owner.bind(2,root);
            if(!owner.next())return {};
            found=true;
            if(owner.text(0)!=worker || owner.text(1)!="preparing" || owner.integer(2) || owner.integer(3))
                return ValidationFailed("upload intent requires an active registered Attempt");
            Statement count(db_,"SELECT count(*) FROM ice_partition_uploads WHERE catalog=? AND root=?");
            count.bind(1,catalog_);count.bind(2,root);count.next();
            if(count.integer(0) && count.integer(0)!=static_cast<int64_t>(files.size()))
                return ValidationFailed("upload inventory size changed");
            for(const auto &file:files) {
                Statement old(db_,"SELECT root,bytes,sha256 FROM ice_partition_uploads WHERE catalog=? AND path=?");
                old.bind(1,catalog_);old.bind(2,file.path);
                if(old.next()) {
                    if(old.text(0)!=root || old.integer(1)!=file.bytes || old.text(2)!=file.sha256)
                        return ValidationFailed("upload inventory changed");
                    continue;
                }
                if(count.integer(0))return ValidationFailed("upload inventory file changed");
                Statement insert(db_,"INSERT INTO ice_partition_uploads(catalog,root,path,bytes,sha256) VALUES(?,?,?,?,?)");
                insert.bind(1,catalog_);insert.bind(2,root);insert.bind(3,file.path);
                insert.bind(4,std::to_string(file.bytes));insert.bind(5,file.sha256);insert.next();
            }
            return {};
        } catch(const SqlError &e) {return error(e);}
    });
    if(!status)return unexpected(status.error());
    return found;
}
Result<bool> SqliteStore::bind_partition_upload_inode(std::string_view root,std::string_view worker,
    std::string_view path,std::string_view inode) {
    bool found=false;
    auto status=RunInTransaction([&]() -> Status {
        try {
            Statement owner(db_,"SELECT a.worker,w.state,a.discarded,a.closed,u.done "
                "FROM ice_partition_uploads u JOIN ice_write_attempts a ON a.catalog=u.catalog AND a.path=u.root "
                "JOIN ice_operations w ON w.catalog=a.catalog AND w.operation=a.operation "
                "WHERE u.catalog=? AND u.root=? AND u.path=?");
            owner.bind(1,catalog_);owner.bind(2,root);owner.bind(3,path);
            if(!owner.next())return {};
            found=true;
            if(owner.text(0)!=worker || owner.text(1)!="preparing" || owner.integer(2) || owner.integer(3) || owner.integer(4))
                return ValidationFailed("inode binding requires an active registered Attempt");
            Statement old(db_,"SELECT inode FROM ice_partition_upload_inodes WHERE catalog=? AND path=?");
            old.bind(1,catalog_);old.bind(2,path);
            if(old.next()) {
                if(old.text(0)!=inode)return ValidationFailed("upload inode changed");
                return {};
            }
            Statement insert(db_,"INSERT INTO ice_partition_upload_inodes(catalog,path,inode) VALUES(?,?,?)");
            insert.bind(1,catalog_);insert.bind(2,path);insert.bind(3,inode);insert.next();
            return {};
        } catch(const SqlError &e) {return error(e);}
    });
    if(!status)return unexpected(status.error());
    return found;
}
Result<std::vector<SqliteStore::UploadCandidate>> SqliteStore::pending_partition_uploads() {
    std::lock_guard lock(mutex_);
    try {
        Statement rows(db_,"SELECT w.ns,w.name,u.path,u.bytes,u.sha256,u.verified,COALESCE(i.inode,'') FROM ice_partition_uploads u "
            "LEFT JOIN ice_partition_upload_inodes i ON i.catalog=u.catalog AND i.path=u.path "
            "JOIN ice_write_attempts a ON a.catalog=u.catalog AND a.path=u.root "
            "JOIN ice_operations w ON w.catalog=a.catalog AND w.operation=a.operation "
            "LEFT JOIN ice_objects o ON o.catalog=u.catalog AND o.path=u.path "
            "WHERE u.catalog=? AND u.done=0 AND (a.discarded=1 OR w.state='aborted') "
            "AND (o.bytes IS NULL OR o.bytes<0) ORDER BY u.tries,u.rowid LIMIT 32");
        rows.bind(1,catalog_);
        std::vector<UploadCandidate> result;
        while(rows.next())result.push_back({rows.text(0),rows.text(1),
            {rows.text(2),rows.integer(3),rows.text(4)},rows.text(5),rows.text(6)});
        return result;
    } catch(const SqlError &e) {return error(e);}
}
Status SqliteStore::progress_partition_upload(std::string_view path,std::string_view identity,bool done) {
    if(identity.empty())identity="";
    return RunInTransaction([&]() -> Status {
        try {
            Statement update(db_,"UPDATE ice_partition_uploads SET tries=tries+1, "
                "verified=CASE WHEN verified='' THEN ? ELSE verified END,done=? "
                "WHERE catalog=? AND path=? AND done=0 AND (verified='' OR ?='' OR verified=?)");
            update.bind(1,identity);update.bind(2,done?"1":"0");update.bind(3,catalog_);
            update.bind(4,path);update.bind(5,identity);update.bind(6,identity);update.next();
            if(sqlite3_changes(db_)!=1)return ValidationFailed("upload recovery identity changed");
            return {};
        } catch(const SqlError &e) {return error(e);}
    });
}
Status SqliteStore::close_single_file_attempt(const CommitContext &ctx, const Object &file,
                                             std::string_view worker) {
    return RunInTransaction([&]() -> Status {
        try {
            Statement planned(db_, "SELECT u.bytes,u.sha256,coalesce(i.inode,'') FROM ice_partition_uploads u "
                "LEFT JOIN ice_partition_upload_inodes i ON i.catalog=u.catalog AND i.path=u.path "
                "WHERE u.catalog=? AND u.root=? AND u.path=?");
            planned.bind(1, catalog_); planned.bind(2, file.path); planned.bind(3, file.path);
            const bool registered = planned.next();
            const bool s3 = file.path.starts_with("s3://");
            if (s3 && !registered) return ValidationFailed("S3 close requires a registered upload");
            if (registered && (planned.integer(0) != file.bytes || planned.text(1) != file.sha256 ||
                               (!s3 && planned.text(2).empty())))
                return ValidationFailed("closed file differs from the registered upload");
            ICEBERG_RETURN_UNEXPECTED(record_attempt(ctx, file.path, worker, file.bytes, file.sha256));
            if (registered) {
                Statement transferred(db_, "UPDATE ice_partition_uploads SET done=1 WHERE catalog=? AND path=?");
                transferred.bind(1, catalog_); transferred.bind(2, file.path); transferred.next();
            }
            return {};
        } catch (const SqlError &e) { return error(e); }
    });
}
Status SqliteStore::close_partition_attempt(const CommitContext &ctx,std::string_view root,std::string_view worker,
    const std::vector<Object> &files) {
    return RunInTransaction([&]() -> Status {
        try {
            Statement set(db_,"SELECT operation,files FROM ice_partition_attempt_sets WHERE catalog=? AND root=?");
            set.bind(1,catalog_);set.bind(2,root);
            if(set.next() && (set.text(0)!=ctx.operation_id || set.integer(1)!=static_cast<int64_t>(files.size())))
                return ValidationFailed("partition Attempt inventory changed");
            Statement planned(db_,"SELECT count(*) FROM ice_partition_uploads WHERE catalog=? AND root=?");
            planned.bind(1,catalog_);planned.bind(2,root);planned.next();
            if (!planned.integer(0) && root.starts_with("s3://"))
                return ValidationFailed("S3 close requires a registered upload");
            if(planned.integer(0)) {
                if(planned.integer(0)!=static_cast<int64_t>(files.size()))
                    return ValidationFailed("closed inventory does not match registered uploads");
                for(const auto &file:files) {
                    Statement expected(db_,"SELECT bytes,sha256 FROM ice_partition_uploads WHERE catalog=? AND root=? AND path=?");
                    expected.bind(1,catalog_);expected.bind(2,root);expected.bind(3,file.path);
                    if(!expected.next() || expected.integer(0)!=file.bytes || expected.text(1)!=file.sha256)
                        return ValidationFailed("closed file differs from upload intent");
                }
            }
            for(const auto &file:files)
                ICEBERG_RETURN_UNEXPECTED(record_attempt(ctx,file.path,worker,file.bytes,file.sha256,{},
                                                          file.path==root?std::string_view{}:root));
            Statement receipt(db_,"INSERT OR IGNORE INTO ice_partition_attempt_sets VALUES(?,?,?,?)");
            receipt.bind(1,catalog_);receipt.bind(2,ctx.operation_id);receipt.bind(3,root);
            receipt.bind(4,std::to_string(files.size()));receipt.next();
            // Every file now has a normal durable close receipt. The normal
            // winner/loser disposition owns it from this point on.
            Statement transferred(db_,"UPDATE ice_partition_uploads SET done=1 WHERE catalog=? AND root=?");
            transferred.bind(1,catalog_);transferred.bind(2,root);transferred.next();
            return {};
        } catch(const SqlError &e) {return error(e);}
    });
}
Status SqliteStore::validate_partition_attempt(const CommitContext &ctx,std::string_view root,size_t files) {
    std::lock_guard lock(mutex_);
    try {
        Statement set(db_,"SELECT files FROM ice_partition_attempt_sets WHERE catalog=? AND operation=? AND root=?");
        set.bind(1,catalog_);set.bind(2,ctx.operation_id);set.bind(3,root);
        if(!set.next() || set.integer(0)!=static_cast<int64_t>(files))
            return ValidationFailed("selection requires the complete closed partition Attempt");
        return {};
    } catch(const SqlError &e) {return error(e);}
}
Result<std::vector<SqliteStore::AbortedObject>> SqliteStore::pending_aborted_objects() {
    std::lock_guard lock(mutex_);
    try {
        Statement rows(db_,
            "SELECT w.ns,w.name,o.path,o.bytes,o.sha256 FROM ice_aborted_gc g "
            "JOIN ice_objects o ON o.catalog=g.catalog AND o.path=g.path "
            "JOIN ice_operations w ON w.catalog=o.catalog AND w.operation=o.operation "
            "WHERE g.catalog=? AND g.done=0 AND o.bytes>=0 AND length(o.sha256)=64 AND "
            "(w.state='aborted' OR EXISTS(SELECT 1 FROM ice_write_attempts a WHERE a.catalog=o.catalog "
            "AND a.path=o.path AND a.operation=o.operation AND a.discarded=1 AND a.closed=1) OR w.payload='LEMO_REWRITE_MANIFESTS') "
            "ORDER BY g.attempts,g.rowid LIMIT 32");
        rows.bind(1,catalog_);
        std::vector<AbortedObject> result;
        while (rows.next())
            result.push_back({rows.text(0), rows.text(1),
                {rows.text(2), sqlite3_column_int64(rows.stmt, 3), rows.text(4)}});
        return result;
    } catch (const SqlError &e) { return error(e); }
}
Status SqliteStore::record_aborted_object_cleanup(std::string_view path, bool done) {
    std::lock_guard lock(mutex_);
    try {
        Statement row(db_,
            "UPDATE ice_aborted_gc SET attempts=attempts+1,done=? WHERE catalog=? AND path=? AND done=0");
        row.bind(1,done ? "1" : "0");
        row.bind(2,catalog_);
        row.bind(3,path);
        row.next();
        return {};
    } catch (const SqlError &e) { return error(e); }
}
Result<std::vector<SqliteStore::Object>> SqliteStore::objects(const CommitContext &ctx) {
    std::lock_guard lock(mutex_);
    ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
    try {
        Statement s(
            db_, "SELECT path,bytes,sha256,coalesce(gc_identity,'') FROM ice_objects WHERE catalog=? AND operation=? ORDER BY path");
        s.bind(1, catalog_);
        s.bind(2, ctx.operation_id);
        std::vector<Object> result;
        while (s.next())
            result.push_back({s.text(0), s.integer(1), s.text(2), s.text(3)});
        return result;
    } catch (const SqlError &e) {
        return error(e);
    }
}
} // namespace lemo::metadata

namespace lemo::metadata {
iceberg::Result<int64_t> SqliteStore::revision_of(std::string_view ns, std::string_view table,
                                                  std::string_view location) {
    std::lock_guard lock(mutex_);
    try {
        auto id=table_identity(ns,table);
        if(!id && id.error().kind==ErrorKind::kNoSuchTable)return int64_t{0};
        if(!id)return unexpected(id.error());
        return revision_by_id(*id,location);
    } catch (const SqlError &e) {
        return error(e);
    }
}
} // namespace lemo::metadata

namespace lemo::metadata {
using namespace iceberg;
Status SqliteStore::enqueue_maintenance(const CommitContext &ctx,std::string_view base) {
    ICEBERG_RETURN_UNEXPECTED(begin_write(ctx));
    return RunInTransaction([&]() -> Status {
        try {
            Statement old(db_,"SELECT base FROM ice_maintenance WHERE catalog=? AND operation=?");
            old.bind(1,catalog_);old.bind(2,ctx.operation_id);
            if(old.next())return old.text(0)==base?Status{}:ValidationFailed("maintenance identity reused");
            Statement insert(db_,"INSERT INTO ice_maintenance(catalog,operation,ns,name,payload,base) VALUES(?,?,?,?,?,?)");
            insert.bind(1,catalog_);insert.bind(2,ctx.operation_id);insert.bind(3,ctx.ns);
            insert.bind(4,ctx.table);insert.bind(5,ctx.payload);insert.bind(6,base);insert.next();return {};
        } catch(const SqlError &e) {return error(e);}
    });
}
Result<std::vector<SqliteStore::RewriteProbe>> SqliteStore::rewrite_probes() {
    std::lock_guard lock(mutex_);
    try {
        Statement query(db_, "SELECT p.table_id,p.ns,p.name,p.base FROM ice_rewrite_probes p "
            "WHERE p.catalog=? AND NOT EXISTS(SELECT 1 FROM ice_maintenance m JOIN ice_operations w "
            "ON w.catalog=m.catalog AND w.operation=m.operation WHERE m.catalog=p.catalog "
            "AND m.ns=p.ns AND m.name=p.name AND w.table_id=p.table_id AND m.state IN ('queued','published')) ORDER BY p.rowid LIMIT 16");
        query.bind(1,catalog_);
        std::vector<RewriteProbe> result;
        while(query.next())result.push_back({query.text(0),query.text(1),query.text(2),query.text(3)});
        return result;
    } catch (const SqlError &e) { return error(e); }
}
Result<std::vector<SqliteStore::RewriteProbe>> SqliteStore::data_rewrite_checks(
    std::string_view ns, std::string_view after, int limit) {
    if (limit < 1 || limit > 128) return ValidationFailed("invalid data rewrite check page size");
    std::lock_guard lock(mutex_);
    try {
        Statement query(db_, "SELECT table_id,ns,name,base FROM ice_data_rewrite_checks "
            "WHERE catalog=? AND ns=? AND name>? ORDER BY name LIMIT ?");
        query.bind(1,catalog_);query.bind(2,ns);query.bind(3,after.empty() ? "" : after);
        query.bind(4,std::to_string(limit));
        std::vector<RewriteProbe> result;
        while (query.next()) result.push_back({query.text(0),query.text(1),query.text(2),query.text(3)});
        return result;
    } catch (const SqlError &e) { return error(e); }
}
Result<uint64_t> SqliteStore::count_data_rewrite_checks(std::string_view ns, std::string_view table) {
    std::lock_guard lock(mutex_);
    try {
        Statement query(db_, table.empty()
            ? "SELECT count(*) FROM ice_data_rewrite_checks WHERE catalog=? AND ns=? "
              "AND length(name) BETWEEN 1 AND 63 AND name NOT GLOB '*[^a-z0-9_]*'"
            : "SELECT count(*) FROM ice_data_rewrite_checks WHERE catalog=? AND ns=? AND name=?");
        query.bind(1,catalog_);
        query.bind(2,ns);
        if (!table.empty()) query.bind(3,table);
        if (!query.next()) return IOError("data rewrite check count unavailable");
        return static_cast<uint64_t>(sqlite3_column_int64(query.stmt,0));
    } catch (const SqlError &e) { return error(e); }
}
Status SqliteStore::finish_data_rewrite_check(const RewriteProbe &check) {
    std::lock_guard lock(mutex_);
    try {
        Statement consume(db_, "DELETE FROM ice_data_rewrite_checks "
            "WHERE catalog=? AND table_id=? AND ns=? AND name=? AND base=?");
        consume.bind(1,catalog_);consume.bind(2,check.table_id);consume.bind(3,check.ns);
        consume.bind(4,check.table);consume.bind(5,check.base);consume.next();
        return {};
    } catch (const SqlError &e) { return error(e); }
}
Status SqliteStore::retry_rewrite_probe(const RewriteProbe &probe) {
    std::lock_guard lock(mutex_);
    try {
        // Keep failed heads durable, but let every existing probe take its turn.
        // A newer head may have replaced this probe while its HDFS read ran.
        Statement retry(db_,"UPDATE ice_rewrite_probes SET rowid=(SELECT max(rowid)+1 FROM ice_rewrite_probes) "
            "WHERE catalog=? AND table_id=? AND base=?");
        retry.bind(1,catalog_);retry.bind(2,probe.table_id);retry.bind(3,probe.base);retry.next();
        return {};
    } catch (const SqlError &e) { return error(e); }
}
Status SqliteStore::finish_rewrite_probe(const RewriteProbe &probe, bool qualified) {
    return RunInTransaction([&]() -> Status {
        try {
            Statement consume(db_, "DELETE FROM ice_rewrite_probes WHERE catalog=? AND table_id=? AND base=?");
            consume.bind(1,catalog_);consume.bind(2,probe.table_id);consume.bind(3,probe.base);consume.next();
            if (!sqlite3_changes(db_) || !qualified) return {};
            Statement identity(db_,"SELECT 'rewrite-manifests-' || lower(hex(randomblob(32)))");
            if (!identity.next()) return IOError("cannot allocate manifest rewrite identity");
            CommitContext ctx{identity.text(0),std::string(kManifestRewritePayload),probe.table_id,probe.ns,probe.table};
            ICEBERG_RETURN_UNEXPECTED(begin_write_locked(ctx,probe.base));
            Statement insert(db_, "INSERT INTO ice_maintenance(catalog,operation,ns,name,payload,base) VALUES(?,?,?,?,?,?)");
            insert.bind(1,catalog_);insert.bind(2,ctx.operation_id);insert.bind(3,ctx.ns);
            insert.bind(4,ctx.table);insert.bind(5,ctx.payload);insert.bind(6,probe.base);insert.next();
            return {};
        } catch (const SqlError &e) { return error(e); }
    });
}
Result<std::optional<SqliteStore::Object>> SqliteStore::committed_object(
    std::string_view table_id, std::string_view path) {
    std::lock_guard lock(mutex_);
    try {
        Statement query(db_,"SELECT o.bytes,o.sha256 FROM ice_objects o JOIN ice_operations w "
            "ON w.catalog=o.catalog AND w.operation=o.operation "
            "WHERE o.catalog=? AND o.path=? AND w.table_id=? AND w.state='committed' "
            "AND o.bytes>=0 AND length(o.sha256)=64");
        query.bind(1,catalog_);query.bind(2,path);query.bind(3,table_id);
        if (!query.next()) return std::optional<Object>{};
        return std::optional(Object{std::string(path),sqlite3_column_int64(query.stmt,0),query.text(1)});
    } catch (const SqlError &e) { return error(e); }
}
Status SqliteStore::discard_rewrite_outputs(const CommitContext &ctx) {
    return RunInTransaction([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state,write_state(ctx));
        if (ctx.payload != kManifestRewritePayload || state == "committed")
            return ValidationFailed("cannot discard published rewrite outputs");
        try {
            Statement queue(db_, "INSERT OR IGNORE INTO ice_aborted_gc(catalog,path) "
                "SELECT catalog,path FROM ice_objects WHERE catalog=? AND operation=?");
            queue.bind(1,catalog_);queue.bind(2,ctx.operation_id);queue.next();
            return {};
        } catch (const SqlError &e) { return error(e); }
    });
}
Result<std::vector<SqliteStore::Maintenance>> SqliteStore::maintenance_jobs(bool pending_only) {
    std::lock_guard lock(mutex_);
    try {
        Statement query(db_,pending_only?"SELECT operation,ns,name,payload,base,after,state,error FROM ice_maintenance WHERE catalog=? AND state IN ('queued','published') ORDER BY rowid":"SELECT operation,ns,name,payload,base,after,state,error FROM ice_maintenance WHERE catalog=? ORDER BY rowid");
        query.bind(1,catalog_);std::vector<Maintenance> result;
        while(query.next())result.push_back({query.text(0),query.text(1),query.text(2),query.text(3),query.text(4),query.text(5),query.text(6),query.text(7)});
        return result;
    } catch(const SqlError &e) {return error(e);}
}
Status SqliteStore::maintenance_error(std::string_view op,std::string_view message,bool terminal) {
    return RunInTransaction([&]() -> Status {
        try {
            Statement q(db_,terminal?"UPDATE ice_maintenance SET error=?,state=CASE WHEN state='queued' THEN 'failed' ELSE state END WHERE catalog=? AND operation=?":"UPDATE ice_maintenance SET error=? WHERE catalog=? AND operation=?");
            q.bind(1,message);q.bind(2,catalog_);q.bind(3,op);q.next();
            if(terminal && sqlite3_changes(db_)) {
                Statement abort(db_,"UPDATE ice_operations SET state='aborted' WHERE catalog=? AND operation=? AND state!='committed' AND EXISTS(SELECT 1 FROM ice_maintenance m WHERE m.catalog=ice_operations.catalog AND m.operation=ice_operations.operation AND m.state='failed')");abort.bind(1,catalog_);abort.bind(2,op);abort.next();
            }
            return {};
        }catch(const SqlError &e){return error(e);}
    });
}
Status SqliteStore::seal_gc_generation(const CommitContext &ctx,std::string_view metadata,
    const std::vector<std::string> &paths,const std::vector<std::string> &retired) {
    return RunInTransaction([&]() -> Status {
        try {
            for(const auto &path:paths) {
                Statement q(db_,"INSERT OR IGNORE INTO ice_gc_items(catalog,operation,metadata,path) VALUES(?,?,?,?)");
                q.bind(1,catalog_);q.bind(2,ctx.operation_id);q.bind(3,metadata);q.bind(4,path);q.next();
            }
            for(const auto &path:retired) {
                Statement q(db_,"INSERT OR IGNORE INTO ice_gc_retire VALUES(?,?,?,?)");
                q.bind(1,catalog_);q.bind(2,ctx.operation_id);q.bind(3,metadata);q.bind(4,path);q.next();
            }
            Statement sealed(db_,"INSERT OR IGNORE INTO ice_gc_plans VALUES(?,?,?)");
            sealed.bind(1,catalog_);sealed.bind(2,ctx.operation_id);sealed.bind(3,metadata);sealed.next();
            return {};
        }catch(const SqlError &e){return error(e);}
    });
}
Result<std::vector<SqliteStore::Object>> SqliteStore::gc_objects(std::string_view op) {
    std::lock_guard lock(mutex_);
    try {
        const auto read_after = [&](std::string_view cursor) {
            Statement q(db_,"SELECT g.path,coalesce(o.bytes,-1),coalesce(o.sha256,''),coalesce(o.gc_identity,'') "
                "FROM ice_gc_items g JOIN ice_maintenance m ON m.catalog=g.catalog AND m.operation=g.operation AND m.after=g.metadata "
                "LEFT JOIN ice_objects o ON o.catalog=g.catalog AND o.path=g.path "
                "WHERE g.catalog=? AND g.operation=? AND g.path>? AND g.done=0 AND m.state='published' ORDER BY g.path LIMIT 32");
            q.bind(1,catalog_);q.bind(2,op);q.bind(3,cursor);
            std::vector<Object> result;
            while(q.next())result.push_back({q.text(0),q.integer(1),q.text(2),q.text(3)});
            return result;
        };
        Statement progress(db_,"SELECT p.path FROM ice_gc_progress p JOIN ice_maintenance m "
            "ON m.catalog=p.catalog AND m.operation=p.operation AND m.after=p.metadata "
            "WHERE p.catalog=? AND p.operation=? AND m.state='published'");
        progress.bind(1,catalog_);progress.bind(2,op);
        if (progress.next()) {
            auto batch=read_after(progress.text(0));
            if (!batch.empty()) return batch;
        }
        return read_after("");
    }catch(const SqlError &e){return error(e);}
}
Status SqliteStore::fence_gc(std::string_view op,std::string_view path) {
    return RunInTransaction([&]() -> Status {
        try {
            Statement q(db_,"SELECT 1 FROM ice_gc_items g JOIN ice_maintenance m ON m.catalog=g.catalog AND m.operation=g.operation AND m.after=g.metadata JOIN ice_objects o ON o.catalog=g.catalog AND o.path=g.path JOIN ice_operations w ON w.catalog=o.catalog AND w.operation=o.operation WHERE g.catalog=? AND g.operation=? AND g.path=? AND m.state='published' AND o.bytes>=0 AND length(o.sha256)=64 AND w.state='committed' AND w.ns=m.ns AND w.name=m.name AND w.table_id=(SELECT table_id FROM ice_operations WHERE catalog=m.catalog AND operation=m.operation)");
            q.bind(1,catalog_);q.bind(2,op);q.bind(3,path);if(!q.next())return ValidationFailed("GC requires published plan and confirmed committed ownership");
            Statement insert(db_,"INSERT OR IGNORE INTO ice_gc_fences VALUES(?,?)");insert.bind(1,catalog_);insert.bind(2,path);insert.next();return {};
        }catch(const SqlError &e){return error(e);}
    });
}
Status SqliteStore::finish_gc_object(std::string_view op,std::string_view path) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"UPDATE ice_gc_items SET done=1 WHERE catalog=? AND operation=? AND path=?");q.bind(1,catalog_);q.bind(2,op);q.bind(3,path);q.next();return {};}catch(const SqlError &e){return error(e);}
}
Status SqliteStore::checkpoint_gc(std::string_view op,std::string_view last_path) {
    return RunInTransaction([&]() -> Status {
        try {
            Statement done(db_,"UPDATE ice_maintenance SET state='done',error='' WHERE catalog=? AND operation=? "
                "AND state='published' AND NOT EXISTS(SELECT 1 FROM ice_gc_items g WHERE g.catalog=ice_maintenance.catalog "
                "AND g.operation=ice_maintenance.operation AND g.metadata=ice_maintenance.after AND g.done=0)");
            done.bind(1,catalog_);done.bind(2,op);done.next();
            if (sqlite3_changes(db_)) {
                Statement clear(db_,"DELETE FROM ice_gc_progress WHERE catalog=? AND operation=?");
                clear.bind(1,catalog_);clear.bind(2,op);clear.next();
            } else if (!last_path.empty()) {
                Statement cursor(db_,"INSERT INTO ice_gc_progress(catalog,operation,metadata,path) "
                    "SELECT catalog,operation,after,? FROM ice_maintenance WHERE catalog=? AND operation=? AND state='published' "
                    "ON CONFLICT(catalog,operation) DO UPDATE SET metadata=excluded.metadata,path=excluded.path");
                cursor.bind(1,last_path);cursor.bind(2,catalog_);cursor.bind(3,op);cursor.next();
            }
            return {};
        }catch(const SqlError &e){return error(e);}
    });
}
Result<std::vector<std::string>> SqliteStore::read_roots(std::string_view ns,std::string_view table) {
    std::lock_guard lock(mutex_);
    try {
        // Valid roots follow stable IDs. Unproven same-name roots remain protective;
        // parsing an unknown/corrupt source must fail closed, never omit the root.
        Statement q(db_,"SELECT DISTINCT r.metadata FROM ice_reads r LEFT JOIN ice_read_transactions t ON t.catalog=r.catalog AND t.pin_id=r.read_id LEFT JOIN ice_read_identity i ON i.catalog=t.catalog AND i.transaction_id=t.transaction_id WHERE r.catalog=? AND r.released=0 AND (i.table_id=(SELECT table_id FROM ice_tables WHERE catalog=r.catalog AND ns=? AND name=?) OR (r.ns=? AND r.name=? AND (i.table_id IS NULL OR i.metadata!=r.metadata OR t.state!='active' OR NOT EXISTS(SELECT 1 FROM ice_commits c WHERE c.catalog=r.catalog AND c.metadata=r.metadata AND c.table_id=i.table_id AND c.ns=r.ns AND c.name=r.name))))");
        q.bind(1,catalog_);q.bind(2,ns);q.bind(3,table);q.bind(4,ns);q.bind(5,table);
        std::vector<std::string> result;while(q.next())result.push_back(q.text(0));return result;
    }catch(const SqlError &e){return error(e);}
}
Result<std::vector<std::string>> SqliteStore::pending_write_payloads(std::string_view ns,std::string_view table) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"SELECT payload FROM ice_operations WHERE catalog=? AND ns=? AND name=? AND table_id=(SELECT table_id FROM ice_tables WHERE catalog=ice_operations.catalog AND ns=ice_operations.ns AND name=ice_operations.name) AND state IN ('preparing','ready','committing') AND NOT EXISTS(SELECT 1 FROM ice_maintenance m WHERE m.catalog=ice_operations.catalog AND m.operation=ice_operations.operation) AND NOT EXISTS(SELECT 1 FROM ice_schema_updates u WHERE u.catalog=ice_operations.catalog AND u.operation=ice_operations.operation)");q.bind(1,catalog_);q.bind(2,ns);q.bind(3,table);std::vector<std::string> result;while(q.next())result.push_back(q.text(0));return result;}catch(const SqlError &e){return error(e);}
}
Result<std::vector<std::string>> SqliteStore::table_versions(std::string_view ns,std::string_view table) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"SELECT metadata FROM ice_commits WHERE catalog=? AND table_id=(SELECT table_id FROM ice_tables WHERE catalog=ice_commits.catalog AND ns=? AND name=?) ORDER BY rowid");q.bind(1,catalog_);q.bind(2,ns);q.bind(3,table);std::vector<std::string> result;while(q.next())result.push_back(q.text(0));return result;}catch(const SqlError &e){return error(e);}
}
Result<bool> SqliteStore::version_readable(std::string_view metadata) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"SELECT 1 FROM ice_retired_versions WHERE catalog=? AND metadata=?");q.bind(1,catalog_);q.bind(2,metadata);return !q.next();}catch(const SqlError &e){return error(e);}
}
Status SqliteStore::save_commit_result(const CommitContext &ctx,std::string_view result) {
    std::lock_guard lock(mutex_);
    ICEBERG_ASSIGN_OR_RAISE(auto committed,receipt(ctx));if(!committed)return ValidationFailed("result without commit receipt");
    try {
        Statement old(db_,"SELECT result FROM ice_commit_results WHERE catalog=? AND operation=?");old.bind(1,catalog_);old.bind(2,ctx.operation_id);
        if(old.next())return old.text(0)==result?Status{}:ValidationFailed("commit result changed");
        Statement q(db_,"INSERT OR IGNORE INTO ice_commit_results VALUES(?,?,?)");q.bind(1,catalog_);q.bind(2,ctx.operation_id);q.bind(3,result);q.next();return {};}catch(const SqlError &e){return error(e);}
}
Result<std::optional<std::string>> SqliteStore::commit_result(const CommitContext &ctx) {
    std::lock_guard lock(mutex_);
    ICEBERG_ASSIGN_OR_RAISE(auto committed,receipt(ctx));if(!committed)return std::optional<std::string>{};
    try {Statement q(db_,"SELECT result FROM ice_commit_results WHERE catalog=? AND operation=?");q.bind(1,catalog_);q.bind(2,ctx.operation_id);if(q.next())return std::optional(q.text(0));return std::optional<std::string>{};}catch(const SqlError &e){return error(e);}
}
} // namespace lemo::metadata

namespace lemo::metadata {
iceberg::Result<std::vector<SqliteStore::SavedCommit>> SqliteStore::saved_commits(std::string_view ns,std::string_view table) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"SELECT operation,payload,table_id,metadata FROM ice_commits WHERE payload!='LEMO_REWRITE_MANIFESTS' AND catalog=? AND table_id=(SELECT table_id FROM ice_tables WHERE catalog=ice_commits.catalog AND ns=? AND name=?) ORDER BY rowid");q.bind(1,catalog_);q.bind(2,ns);q.bind(3,table);std::vector<SavedCommit> result;
        while(q.next())result.push_back({{q.text(0),q.text(1),q.text(2),std::string(ns),std::string(table)},q.text(3)});return result;
    }catch(const SqlError &e){return error(e);}
}
}

namespace lemo::metadata {
using namespace iceberg;
Result<std::string> SqliteStore::metadata_identity(std::string_view ns,std::string_view table,std::string_view metadata) {
    std::lock_guard lock(mutex_);
    try {
        Statement q(db_,"SELECT DISTINCT table_id FROM ice_commits WHERE catalog=? AND ns=? AND name=? AND metadata=?");
        q.bind(1,catalog_);q.bind(2,ns);q.bind(3,table);q.bind(4,metadata);
        if(!q.next())return NotFound("unregistered metadata identity");auto id=q.text(0);
        if(q.next())return ValidationFailed("ambiguous metadata identity");return id;
    }catch(const SqlError &e){return error(e);}
}
Result<int64_t> SqliteStore::revision_by_id(std::string_view id,std::string_view metadata) {
    std::lock_guard lock(mutex_);
    try {
        Statement q(db_,"SELECT count(*) FROM ice_commits WHERE catalog=? AND table_id=? AND rowid<=(SELECT rowid FROM ice_commits WHERE catalog=? AND table_id=? AND metadata=?)");
        q.bind(1,catalog_);q.bind(2,id);q.bind(3,catalog_);q.bind(4,id);q.bind(5,metadata);q.next();return sqlite3_column_int64(q.stmt,0);
    }catch(const SqlError &e){return error(e);}
}
namespace {
bool valid_ndv_key(const SqliteStore::NdvKey &key) {
    return (key.file.empty() || valid(key.file)) && valid(key.transaction_id) && valid(key.table_id) && valid(key.metadata) &&
        valid(key.version) && key.version.size() <= 128 && key.snapshot >= 0 && key.rows >= 0 &&
        (key.snapshot || !key.rows) && key.schema_id >= 0 && key.field_id > 0;
}
bool valid_registers(const std::string &registers, bool empty) {
    if (registers.size() != 1024) return false;
    bool any = false;
    for (unsigned char rank : registers) {
        if (rank > 55) return false;
        any |= rank != 0;
    }
    return any != empty;
}
bool valid_counts(int64_t rows, const SqliteStore::NdvCounts &counts) {
    return counts.nulls >= 0 && counts.nulls <= rows && counts.value >= 0 &&
        counts.value <= rows - counts.nulls && (counts.value == 0) == (rows == counts.nulls);
}
// A LEFT JOIN distinguishes a stale pin from a current head with no estimate.
// A stale publication cannot recreate the previous version after invalidation.
// Join by the publication key so an unusable row is not scheduled forever.
SqliteStore::NdvProbe lookup_current(sqlite3 *db, std::string_view catalog, const SqliteStore::NdvKey &key) {
    const std::string sql =
        "SELECT n.nulls,n.ndv,n.field_id,n.metadata=h.metadata AND n.snapshot=? AND n.schema_id=? AND n.rows=? " +
        std::string(key.file.empty() ? "" : ", n.hll_p10, n.hll_digest ") +
        "FROM ice_tables h "
        "JOIN ice_read_identity i ON i.catalog=h.catalog AND i.table_id=h.table_id AND i.metadata=h.metadata "
        "JOIN ice_read_transactions t ON t.catalog=i.catalog AND t.transaction_id=i.transaction_id "
        "AND t.ns=h.ns AND t.name=h.name AND t.state='active' "
        "JOIN ice_reads r ON r.catalog=t.catalog AND r.read_id=t.pin_id AND r.released=0 AND r.metadata=h.metadata "
        "LEFT JOIN " + std::string(key.file.empty() ? "ice_ndv" : "ice_file_ndv") +
        " n ON n.catalog=h.catalog AND n.table_id=h.table_id AND n.field_id=? AND n.version=? "
        "AND " + (key.file.empty() ? "1 " : "n.file=?10 ") +
        "WHERE h.catalog=?6 AND h.table_id=?7 AND h.metadata=?8 AND i.transaction_id=?9";
    // File identity belongs in the LEFT JOIN so a miss still validates the pin.
    Statement q(db, sql.c_str());
    q.bind_number(1, key.snapshot);
    q.bind_number(2, key.schema_id);
    q.bind_number(3, key.rows);
    q.bind_number(4, key.field_id);
    q.bind(5, key.version);
    q.bind(6, catalog);
    q.bind(7, key.table_id);
    q.bind(8, key.metadata);
    q.bind(9, key.transaction_id);
    if (!key.file.empty()) q.bind(10, key.file);
    if (!q.next()) return {};
    SqliteStore::NdvProbe result{true, sqlite3_column_type(q.stmt, 2) != SQLITE_NULL, {}};
    if (!result.occupied || !q.integer(3)) return result;
    if (sqlite3_column_type(q.stmt, 0) != SQLITE_INTEGER ||
        sqlite3_column_type(q.stmt, 1) != SQLITE_INTEGER) return result;
    const SqliteStore::NdvCounts counts{q.integer(0), q.integer(1)};
    if (valid_counts(key.rows, counts)) result.counts = counts;
    if (result.counts && !key.file.empty() && sqlite3_column_type(q.stmt, 4) == SQLITE_BLOB &&
        sqlite3_column_bytes(q.stmt, 4) == 1024 && sqlite3_column_type(q.stmt, 5) == SQLITE_TEXT &&
        sqlite3_column_bytes(q.stmt, 5) == 64) {
        const auto *bytes = static_cast<const char *>(sqlite3_column_blob(q.stmt, 4));
        if (bytes) {
            std::string registers(bytes, 1024);
            if (valid_registers(registers, !counts.value) && fingerprint_bytes(registers).sha256 == q.bytes(5))
                result.counts->hll_p10 = std::move(registers);
        }
    }
    return result;
}
} // namespace

bool SqliteStore::whole_table_ndv_absent(std::string_view table_id) {
    std::lock_guard lock(mutex_);
    if (transaction_ || !valid(table_id)) return false;
    try {
        // Probe the primary-key prefix. Any row, even from another engine
        // version, leaves validation to the normal per-column lookup.
        Statement q(db_, "SELECT 1 FROM ice_ndv WHERE catalog=? AND table_id=? LIMIT 1");
        q.bind(1, catalog_);
        q.bind(2, table_id);
        return !q.next();
    } catch (const SqlError &) {
        // A missing hint must not fail acquisition of an otherwise valid read.
        return false;
    }
}

Result<SqliteStore::NdvProbe> SqliteStore::probe_ndv(const NdvKey &key) {
    std::lock_guard lock(mutex_);
    if (transaction_) return InvalidArgument("NDV lookup requires committed state");
    if (!valid_ndv_key(key)) return NdvProbe{};
    try {
        return lookup_current(db_, catalog_, key);
    } catch (const SqlError &e) { return error(e); }
}

Result<std::optional<SqliteStore::NdvCounts>> SqliteStore::lookup_ndv(const NdvKey &key) {
    ICEBERG_ASSIGN_OR_RAISE(auto probe, probe_ndv(key));
    return probe.counts;
}

Status SqliteStore::publish_ndv(const NdvKey &key, NdvCounts counts) {
    if (!valid_ndv_key(key) || !valid_counts(key.rows, counts) ||
        (!counts.hll_p10.empty() && (key.file.empty() || !valid_registers(counts.hll_p10, !counts.value))))
        return InvalidArgument("invalid NDV evidence");
    return RunInTransaction([&]() -> Status {
        try {
            const auto existing = lookup_current(db_, catalog_, key);
            if (!existing.current) return CommitFailed("NDV requires an active read of the current head");
            if (existing.counts) {
                if (existing.counts->nulls != counts.nulls || existing.counts->value != counts.value)
                    return CommitFailed("conflicting NDV for the same input");
                if (!counts.hll_p10.empty() && !existing.counts->hll_p10.empty() &&
                    counts.hll_p10 != existing.counts->hll_p10)
                    return CommitFailed("conflicting NDV sketch for the same input");
            }
            if (existing.occupied && !existing.counts) return CommitFailed("unusable NDV evidence");
            if (!existing.occupied) {
                Statement insert(db_, !key.file.empty() ?
                    "INSERT INTO ice_file_ndv(catalog,table_id,metadata,snapshot,schema_id,field_id,"
                    "version,rows,nulls,ndv,file) VALUES(?,?,?,?,?,?,?,?,?,?,?)" :
                    "INSERT INTO ice_ndv(catalog,table_id,metadata,snapshot,schema_id,field_id,"
                    "version,rows,nulls,ndv) VALUES(?,?,?,?,?,?,?,?,?,?)");
                insert.bind(1, catalog_);
                insert.bind(2, key.table_id);
                insert.bind(3, key.metadata);
                insert.bind_number(4, key.snapshot);
                insert.bind_number(5, key.schema_id);
                insert.bind_number(6, key.field_id);
                insert.bind(7, key.version);
                insert.bind_number(8, key.rows);
                insert.bind_number(9, counts.nulls);
                insert.bind_number(10, counts.value);
                if (!key.file.empty()) insert.bind(11, key.file);
                insert.next();
                if (sqlite3_changes64(db_) != 1) return CommitFailed("NDV insert did not publish one row");
            }
            if (!counts.hll_p10.empty() && (!existing.counts || existing.counts->hll_p10.empty())) {
                Statement update(db_, "UPDATE ice_file_ndv SET hll_p10=?,hll_digest=? "
                    "WHERE catalog=? AND table_id=? AND field_id=? AND version=? AND file=?");
                update.bind_sketch(1, counts.hll_p10);
                update.bind(3, catalog_);
                update.bind(4, key.table_id);
                update.bind_number(5, key.field_id);
                update.bind(6, key.version);
                update.bind(7, key.file);
                update.next();
                if (sqlite3_changes64(db_) != 1) return CommitFailed("NDV sketch not published");
            }
            return {};
        } catch (const SqlError &e) { return error(e); }
    });
}

Result<SqliteStore::ReadIdentity> SqliteStore::read_identity(std::string_view transaction) {
    std::lock_guard lock(mutex_);
    try {
        Statement q(db_,"SELECT table_id,metadata,revision FROM ice_read_identity WHERE catalog=? AND transaction_id=?");q.bind(1,catalog_);q.bind(2,transaction);
        if(!q.next())return ValidationFailed("read identity unresolved");
        ReadIdentity result{q.text(0),q.text(1),sqlite3_column_int64(q.stmt,2)};
        if(!result.revision){ICEBERG_ASSIGN_OR_RAISE(result.revision,revision_by_id(result.table_id,result.metadata));}
        return result;
    }catch(const SqlError &e){return error(e);}
}
Result<std::optional<SqliteStore::Drop>> SqliteStore::drop_job(std::string_view op) {
    std::lock_guard lock(mutex_);
    try {
        Statement q(db_,"SELECT operation,catalog,ns,name,table_id,metadata,payload,mode,state,error FROM ice_drops WHERE operation=?");q.bind(1,op);
        if(!q.next())return std::optional<Drop>{};
        return std::optional<Drop>{{q.text(0),q.text(1),q.text(2),q.text(3),q.text(4),q.text(5),q.text(6),q.text(7),q.text(8),q.text(9)}};
    }catch(const SqlError &e){return error(e);}
}
Result<std::vector<SqliteStore::Drop>> SqliteStore::pending_drops() {
    std::lock_guard lock(mutex_);
    try {
        Statement q(db_,"SELECT operation FROM ice_drops WHERE catalog=? AND mode='purge' AND state!='done' ORDER BY rowid");q.bind(1,catalog_);std::vector<Drop> result;
        while(q.next()){ICEBERG_ASSIGN_OR_RAISE(auto job,drop_job(q.text(0)));result.push_back(*job);}return result;
    }catch(const SqlError &e){return error(e);}
}
Result<bool> SqliteStore::drop_readers(const Drop &d) {
    std::lock_guard lock(mutex_);
    try {
        // Missing/corrupt identity never authorizes deletion, even after migration.
        Statement q(db_,"SELECT 1 FROM ice_reads r LEFT JOIN ice_read_transactions t ON t.catalog=r.catalog AND t.pin_id=r.read_id LEFT JOIN ice_read_identity i ON i.catalog=t.catalog AND i.transaction_id=t.transaction_id WHERE r.catalog=? AND r.released=0 AND (i.table_id=? OR ((i.table_id IS NULL OR i.metadata!=r.metadata OR t.state!='active' OR NOT EXISTS(SELECT 1 FROM ice_commits c WHERE c.catalog=r.catalog AND c.metadata=r.metadata AND c.table_id=i.table_id AND c.ns=r.ns AND c.name=r.name)) AND r.ns=? AND r.name=?)) LIMIT 1");
        q.bind(1,d.catalog);q.bind(2,d.table_id);q.bind(3,d.ns);q.bind(4,d.table);return q.next();
    }catch(const SqlError &e){return error(e);}
}
Status SqliteStore::stage_drop_paths(const Drop &d,const std::vector<std::string> &paths) {
    return RunInTransaction([&]() -> Status {
        try {
            Statement sealed(db_,"SELECT 1 FROM ice_drop_plans WHERE operation=?");sealed.bind(1,d.operation);if(sealed.next())return {};
            for(const auto &path:paths) {
                Statement proof(db_,"SELECT 1 FROM ice_objects o JOIN ice_operations w ON w.catalog=o.catalog AND w.operation=o.operation WHERE o.catalog=? AND o.path=? AND w.table_id=? AND w.state='committed' AND o.bytes>=0 AND length(o.sha256)=64");
                proof.bind(1,d.catalog);proof.bind(2,path);proof.bind(3,d.table_id);if(!proof.next())return ValidationFailed("drop file lacks confirmed table ownership");
                Statement item(db_,"INSERT OR IGNORE INTO ice_drop_items VALUES(?,?,0)");item.bind(1,d.operation);item.bind(2,path);item.next();
            }
            return {};
        }catch(const SqlError &e){return error(e);}
    });
}
Status SqliteStore::seal_drop_plan(const Drop &d,const std::vector<std::string> &paths) {
    ICEBERG_RETURN_UNEXPECTED(stage_drop_paths(d,paths));
    return RunInTransaction([&]() -> Status {
        try {
            Statement sealed(db_,"SELECT 1 FROM ice_drop_plans WHERE operation=?");sealed.bind(1,d.operation);if(sealed.next())return {};
            // Include confirmed historical objects; no directory scan and no unknown creations.
            Statement owned(db_,"INSERT OR IGNORE INTO ice_drop_items SELECT ?,o.path,0 FROM ice_objects o JOIN ice_operations w ON w.catalog=o.catalog AND w.operation=o.operation WHERE o.catalog=? AND w.table_id=? AND w.state='committed' AND o.bytes>=0 AND length(o.sha256)=64");
            owned.bind(1,d.operation);owned.bind(2,d.catalog);owned.bind(3,d.table_id);owned.next();
            Statement fence(db_,"INSERT OR IGNORE INTO ice_gc_fences SELECT d.catalog,i.path FROM ice_drop_items i JOIN ice_drops d ON d.operation=i.operation WHERE i.operation=?");fence.bind(1,d.operation);fence.next();
            Statement seal(db_,"INSERT INTO ice_drop_plans VALUES(?)");seal.bind(1,d.operation);seal.next();
            Statement state(db_,"UPDATE ice_drops SET state='deleting',error='' WHERE operation=? AND mode='purge'");state.bind(1,d.operation);state.next();return {};
        }catch(const SqlError &e){return error(e);}
    });
}
Result<std::vector<SqliteStore::Object>> SqliteStore::drop_objects(const Drop &d) {
    std::lock_guard lock(mutex_);
    try {
        const auto read_after = [&](std::string_view cursor) {
            Statement q(db_,"SELECT i.path,o.bytes,o.sha256,coalesce(o.gc_identity,'') FROM ice_drop_items i JOIN ice_drop_plans p ON p.operation=i.operation JOIN ice_drops d ON d.operation=i.operation JOIN ice_objects o ON o.catalog=d.catalog AND o.path=i.path JOIN ice_operations w ON w.catalog=o.catalog AND w.operation=o.operation WHERE i.operation=? AND i.path>? AND i.done=0 AND d.state='deleting' AND w.table_id=d.table_id AND w.state='committed' ORDER BY i.path LIMIT 32");
            q.bind(1,d.operation);q.bind(2,cursor);
            std::vector<Object> result;
            while(q.next())result.push_back({q.text(0),q.integer(1),q.text(2),q.text(3)});
            return result;
        };
        Statement progress(db_,"SELECT path FROM ice_drop_progress WHERE operation=?");
        progress.bind(1,d.operation);
        if (progress.next()) {
            auto batch=read_after(progress.text(0));
            if (!batch.empty()) return batch;
        }
        return read_after("");
    }catch(const SqlError &e){return error(e);}
}
Status SqliteStore::advance_drop_progress(const Drop &d,std::string_view path) {
    try {
        Statement cursor(db_,"INSERT INTO ice_drop_progress VALUES(?,?) ON CONFLICT(operation) DO UPDATE SET path=excluded.path");
        cursor.bind(1,d.operation);cursor.bind(2,path);cursor.next();
        return {};
    } catch (const SqlError &e) { return error(e); }
}
Status SqliteStore::finish_drop_object(const Drop &d,std::string_view path) {
    return RunInTransaction([&]() -> Status {
        try {
            Statement q(db_,"UPDATE ice_drop_items SET done=1 WHERE operation=? AND path=? AND EXISTS(SELECT 1 FROM ice_drop_plans WHERE operation=?)");q.bind(1,d.operation);q.bind(2,path);q.bind(3,d.operation);q.next();return advance_drop_progress(d,path);
        }catch(const SqlError &e){return error(e);}
    });
}
Status SqliteStore::drop_error(const Drop &d,std::string_view message) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"UPDATE ice_drops SET error=? WHERE operation=? AND state!='done'");q.bind(1,message);q.bind(2,d.operation);q.next();return {};}catch(const SqlError &e){return error(e);}
}
Status SqliteStore::retry_drop_object(const Drop &d,std::string_view path,std::string_view message) {
    return RunInTransaction([&]() -> Status {
        ICEBERG_RETURN_UNEXPECTED(advance_drop_progress(d,path));
        return drop_error(d,message);
    });
}
Status SqliteStore::complete_drop(const Drop &d) {
    return RunInTransaction([&]() -> Status {
        try {
            Statement q(db_,"UPDATE ice_drops SET state='done',error='' WHERE operation=? AND state='deleting' AND NOT EXISTS(SELECT 1 FROM ice_drop_items WHERE operation=? AND done=0)");
            q.bind(1,d.operation);q.bind(2,d.operation);q.next();
            if (sqlite3_changes(db_)) {
                Statement cursor(db_,"DELETE FROM ice_drop_progress WHERE operation=?");
                cursor.bind(1,d.operation);cursor.next();
            }
            return {};
        }catch(const SqlError &e){return error(e);}
    });
}
} // namespace lemo::metadata

namespace lemo::metadata {
iceberg::Result<std::vector<SqliteStore::SavedCommit>> SqliteStore::saved_commits_by_id(std::string_view id) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"SELECT operation,payload,table_id,ns,name,metadata FROM ice_commits WHERE payload!='LEMO_REWRITE_MANIFESTS' AND catalog=? AND table_id=? ORDER BY rowid");q.bind(1,catalog_);q.bind(2,id);std::vector<SavedCommit> result;
        while(q.next())result.push_back({{q.text(0),q.text(1),q.text(2),q.text(3),q.text(4)},q.text(5)});return result;
    }catch(const SqlError &e){return error(e);}
}
}

namespace lemo::metadata {
iceberg::Result<std::vector<std::string>> SqliteStore::schema_roots(std::string_view ns,std::string_view table) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"SELECT s.base FROM ice_schema_updates s JOIN ice_operations w ON w.catalog=s.catalog AND w.operation=s.operation WHERE s.catalog=? AND w.table_id=(SELECT table_id FROM ice_tables WHERE catalog=w.catalog AND ns=? AND name=?) AND w.state IN ('preparing','ready','committing')");q.bind(1,catalog_);q.bind(2,ns);q.bind(3,table);std::vector<std::string> result;
        while(q.next())result.push_back(q.text(0));return result;
    }catch(const SqlError &e){return error(e);}
}
}

namespace lemo::metadata {
using namespace iceberg;
Status SqliteStore::prepare_schema_client(const CommitContext *ctx,const SchemaClient &c) {
    return RunInTransaction([&]() -> Status {
        if(ctx) { ICEBERG_RETURN_UNEXPECTED(begin_write_locked(*ctx,ctx->schema_base)); }
        try {
            Statement old(db_,"SELECT origin,mapping,source,request,payload FROM ice_schema_clients WHERE catalog=? AND operation=?");old.bind(1,catalog_);old.bind(2,c.operation);
            if(old.next()) {if(old.text(0)!=c.origin || old.text(1)!=c.mapping || old.text(2)!=c.source || old.bytes(3)!=c.request || old.bytes(4)!=c.payload)return CommitFailed("Schema client identity changed");return {};}
            if(!ctx) {
                Statement used(db_,"SELECT 1 FROM ice_schema_clients WHERE operation=? UNION ALL SELECT 1 FROM ice_management WHERE operation=? LIMIT 1");
                used.bind(1,c.operation);used.bind(2,c.operation);
                if(used.next())return CommitFailed("SQL drop operation already used");
            }
            Statement budget(db_,"SELECT coalesce(sum(2*length(CAST(base AS BLOB))+2*length(CAST(request AS BLOB))+2*length(CAST(payload AS BLOB))+4096),0) FROM ice_schema_clients WHERE origin=? AND acknowledged=0");budget.bind(1,c.origin);budget.next();
            const auto weight=2*c.base.size()+2*c.request.size()+2*c.payload.size()+4096;
            if(weight>512*1024 || budget.integer(0)>int64_t(512*1024-weight))return CommitFailed("pending SQL DDL budget exhausted; reconcile existing operations");
            Statement insert(db_,"INSERT INTO ice_schema_clients VALUES(?,?,?,?,?,?,?,?,0)");int i=1;
            for(const std::string *v:std::initializer_list<const std::string *>{&catalog_,&c.operation,&c.origin,&c.mapping,&c.source,&c.request,&c.base,&c.payload})insert.bind(i++,*v);
            insert.next();return {};
        }catch(const SqlError &e){return error(e);}
    });
}
Result<bool> SqliteStore::sql_drop_aborted(std::string_view operation,bool abort) {
    std::lock_guard lock(mutex_);
    try {
        if(abort) {
            // SQLite serializes this write with DeleteTable's fence check and
            // receipt publication. A committed drop cannot be marked aborted.
            Statement fence(db_,"INSERT OR IGNORE INTO ice_sql_drop_aborts SELECT ? WHERE NOT EXISTS(SELECT 1 FROM ice_drops WHERE operation=?)");
            fence.bind(1,operation);fence.bind(2,operation);fence.next();
        }
        Statement q(db_,"SELECT 1 FROM ice_sql_drop_aborts WHERE operation=?");
        q.bind(1,operation);return q.next();
    }catch(const SqlError &e){return error(e);}
}
Result<std::vector<SqliteStore::SchemaClient>> SqliteStore::schema_clients(std::string_view origin,std::string_view operation) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"SELECT operation,origin,mapping,source,request,base,payload FROM ice_schema_clients WHERE catalog=? AND origin=? AND ((?='' AND acknowledged=0) OR operation=?) ORDER BY rowid LIMIT 1001");q.bind(1,catalog_);q.bind(2,origin);q.bind(3,operation);q.bind(4,operation);
        std::vector<SchemaClient> result;while(q.next())result.push_back({q.text(0),q.text(1),q.text(2),q.text(3),q.bytes(4),q.bytes(5),q.bytes(6)});return result;
    }catch(const SqlError &e){return error(e);}
}
Status SqliteStore::acknowledge_schema_client(std::string_view origin,std::string_view operation) {
    std::lock_guard lock(mutex_);
    try {Statement q(db_,"UPDATE ice_schema_clients SET acknowledged=1 WHERE catalog=? AND origin=? AND operation=?");q.bind(1,catalog_);q.bind(2,origin);q.bind(3,operation);q.next();return {};}catch(const SqlError &e){return error(e);}
}
}
