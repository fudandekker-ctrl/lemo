#include "sqlite_store.hpp"
#include <stdexcept>
#include <iceberg/util/macros.h>

namespace cspark::metadata {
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
        int status = sqlite3_bind_text(stmt, i, s.data(), static_cast<int>(s.size()), SQLITE_TRANSIENT);
        if (status != SQLITE_OK)
            throw SqlError(db, status);
    }
    bool next() {
        int status = sqlite3_step(stmt);
        if (status == SQLITE_ROW)
            return true;
        if (status != SQLITE_DONE)
            throw SqlError(db, status);
        return false;
    }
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
    ICEBERG_RETURN_UNEXPECTED(exec("PRAGMA journal_mode=WAL"));
    ICEBERG_RETURN_UNEXPECTED(exec("PRAGMA synchronous=FULL"));
    return RunInTransaction([&]() -> Status {
        // Prefix avoids interpreting legacy CatalogStore tables as Iceberg SQL rows.
        ICEBERG_RETURN_UNEXPECTED(
            exec("CREATE TABLE IF NOT EXISTS ice_namespaces(catalog TEXT NOT NULL,ns TEXT NOT NULL,key TEXT "
                 "NOT NULL,value TEXT,PRIMARY KEY(catalog,ns,key))"));
        ICEBERG_RETURN_UNEXPECTED(
            exec("CREATE TABLE IF NOT EXISTS ice_tables(catalog TEXT NOT NULL,ns TEXT NOT NULL,name TEXT NOT "
                 "NULL,table_id TEXT NOT NULL,metadata TEXT NOT NULL,previous TEXT,PRIMARY "
                 "KEY(catalog,ns,name),UNIQUE(catalog,table_id))"));
        ICEBERG_RETURN_UNEXPECTED(exec(
            "CREATE TABLE IF NOT EXISTS ice_operations(catalog TEXT NOT NULL,operation TEXT NOT NULL,payload "
            "TEXT NOT NULL,table_id TEXT NOT NULL,ns TEXT NOT NULL,name TEXT NOT NULL,state TEXT NOT NULL "
            "CHECK(state IN ('preparing','ready','committing','committed','aborted')),selected TEXT,PRIMARY "
            "KEY(catalog,operation))"));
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
        return exec("CREATE TABLE IF NOT EXISTS ice_commits(catalog TEXT NOT NULL,operation TEXT NOT "
                    "NULL,payload TEXT NOT NULL,table_id TEXT NOT NULL,ns TEXT NOT NULL,name TEXT NOT "
                    "NULL,metadata TEXT NOT NULL,PRIMARY KEY(catalog,operation))");
    });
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
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "DELETE FROM ice_namespaces WHERE catalog=? AND ns=?");
        s.bind(1, catalog_);
        s.bind(2, ns);
        s.next();
        return sqlite3_changes64(db_);
    } catch (const SqlError &e) {
        return error(e);
    }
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
Result<std::optional<CommitReceipt>> SqliteStore::receipt(const CommitContext &ctx) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(
            db_, "SELECT payload,table_id,ns,name,metadata FROM ice_commits WHERE catalog=? AND operation=?");
        s.bind(1, catalog_);
        s.bind(2, ctx.operation_id);
        if (!s.next())
            return std::optional<CommitReceipt>{};
        if (s.text(0) != ctx.payload || s.text(1) != ctx.table_id || s.text(2) != ctx.ns ||
            s.text(3) != ctx.table)
            return ValidationFailed("operation ID reused with different content");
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
        Statement finish(db_, "UPDATE ice_operations SET state='committed' WHERE catalog=? AND operation=? "
                              "AND state='committing'");
        finish.bind(1, catalog_);
        finish.bind(2, context_->operation_id);
        finish.next();
        if (sqlite3_changes(db_) != 1)
            return ValidationFailed("write state changed during commit");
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
        try {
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
Result<int64_t> SqliteStore::DeleteTable(std::string_view, std::string_view) {
    return NotSupported("table drop requires service lifecycle and read protection");
}
Result<int64_t> SqliteStore::RenameTable(std::string_view, std::string_view, std::string_view,
                                         std::string_view) {
    return NotSupported("rename requires service identity and recovery protocol");
}
} // namespace cspark::metadata

namespace cspark::metadata {
using namespace iceberg;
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
            return ValidationFailed("operation ID reused with different content");
        return s.text(4);
    } catch (const SqlError &e) {
        return error(e);
    }
}
Status SqliteStore::begin_write(const CommitContext &ctx) {
    if (!valid(ctx.operation_id) || !valid(ctx.table_id) || !valid(ctx.ns) || !valid(ctx.table) ||
        ctx.payload.empty() || ctx.payload.size() > 1048576)
        return InvalidArgument("invalid write identity or payload");
    return RunInTransaction([&]() -> Status {
        auto state = write_state(ctx);
        if (state)
            return {};
        if (state.error().kind != ErrorKind::kNotFound)
            return unexpected(state.error());
        try {
            Statement s(db_, "INSERT INTO ice_operations VALUES(?,?,?,?,?,?,'preparing',NULL)");
            s.bind(1, catalog_);
            s.bind(2, ctx.operation_id);
            s.bind(3, ctx.payload);
            s.bind(4, ctx.table_id);
            s.bind(5, ctx.ns);
            s.bind(6, ctx.table);
            s.next();
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Status SqliteStore::seal_write(const CommitContext &ctx, std::string_view selected) {
    if (selected.size() > 1048576)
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
Status SqliteStore::abort_write(const CommitContext &ctx) {
    return RunInTransaction([&]() -> Status {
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
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Result<std::string> SqliteStore::begin_read_transaction(std::string_view transaction_id,
    std::string_view ns, std::string_view table, int64_t revision) {
    if (!valid(transaction_id) || !valid(ns) || !valid(table) || revision < 0)
        return InvalidArgument("invalid read transaction");
    std::string location;
    auto status = RunInTransaction([&]() -> Status {
        try {
            Statement old(db_,
                "SELECT t.ns,t.name,t.state,r.metadata,r.released FROM ice_read_transactions t "
                "JOIN ice_reads r ON r.catalog=t.catalog AND r.read_id=t.pin_id "
                "WHERE t.catalog=? AND t.transaction_id=?");
            old.bind(1, catalog_); old.bind(2, transaction_id);
            if (old.next()) {
                if (old.text(0) != ns || old.text(1) != table || old.text(2) != "active" ||
                    sqlite3_column_int(old.stmt, 4))
                    return ValidationFailed("read transaction reused or already finished");
                location = old.text(3);
                if (revision > 0) {
                    ICEBERG_ASSIGN_OR_RAISE(auto fixed_revision, revision_of(ns, table, location));
                    if (fixed_revision != revision)
                        return ValidationFailed("read transaction reused with another revision");
                }
                return {};
            }
            ICEBERG_ASSIGN_OR_RAISE(auto head, GetTableMetadataLocation(ns, table));
            if (!head) return NoSuchTable("table not found");
            location = *head;
            if (revision > 0) {
                Statement historical(db_,
                    "SELECT metadata FROM ice_commits WHERE catalog=? AND table_id=(SELECT table_id FROM "
                    "ice_tables WHERE catalog=? AND ns=? AND name=?) ORDER BY rowid LIMIT 1 OFFSET ?");
                historical.bind(1, catalog_); historical.bind(2, catalog_);
                historical.bind(3, ns); historical.bind(4, table);
                sqlite3_bind_int64(historical.stmt, 5, revision - 1);
                if (!historical.next()) return NotFound("catalog revision not found");
                location = historical.text(0);
            }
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
            return {};
        } catch (const SqlError &e) { return error(e); }
    });
    if (!status) return unexpected(status.error());
    return location;
}
Status SqliteStore::finish_read_transaction(std::string_view transaction_id,
    std::string_view ns, std::string_view table, bool commit) {
    if (!valid(transaction_id) || !valid(ns) || !valid(table))
        return InvalidArgument("invalid read transaction");
    return RunInTransaction([&]() -> Status {
        try {
            Statement transaction(db_,
                "SELECT ns,name,pin_id,state FROM ice_read_transactions WHERE catalog=? AND transaction_id=?");
            transaction.bind(1, catalog_); transaction.bind(2, transaction_id);
            if (!transaction.next()) return NotFound("read transaction not found");
            if (transaction.text(0) != ns || transaction.text(1) != table)
                return ValidationFailed("read transaction table mismatch");
            const std::string terminal = commit ? "committed" : "aborted";
            const auto state = transaction.text(3);
            if (state == terminal) return {};
            if (state != "active") return ValidationFailed("read transaction already finished differently");
            const auto pin_id = transaction.text(2);
            Statement release(db_, "UPDATE ice_reads SET released=1 WHERE catalog=? AND read_id=?");
            release.bind(1, catalog_); release.bind(2, pin_id); release.next();
            Statement finish(db_,
                "UPDATE ice_read_transactions SET state=? WHERE catalog=? AND transaction_id=?");
            finish.bind(1, terminal); finish.bind(2, catalog_); finish.bind(3, transaction_id); finish.next();
            return {};
        } catch (const SqlError &e) { return error(e); }
    });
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
} // namespace cspark::metadata

namespace cspark::metadata {
using namespace iceberg;
Result<std::string> SqliteStore::selected_files(const CommitContext &ctx) {
    std::lock_guard lock(mutex_);
    ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
    try {
        Statement s(db_, "SELECT selected FROM ice_operations WHERE catalog=? AND operation=?");
        s.bind(1, catalog_);
        s.bind(2, ctx.operation_id);
        s.next();
        if (sqlite3_column_type(s.stmt, 0) == SQLITE_NULL)
            return ValidationFailed("write has no sealed files");
        return s.text(0);
    } catch (const SqlError &e) {
        return error(e);
    }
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
    return RunInTransaction([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        if (state == "aborted" || state == "committed")
            return ValidationFailed("cannot reserve after termination");
        try {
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
                                       std::string_view sha) {
    return RunInTransaction([&]() -> Status {
        ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
        if (state == "aborted" || state == "committed")
            return ValidationFailed("cannot acknowledge after termination");
        try {
            Statement old(db_,
                          "SELECT bytes,sha256 FROM ice_objects WHERE catalog=? AND path=? AND operation=?");
            old.bind(1, catalog_);
            old.bind(2, path);
            old.bind(3, ctx.operation_id);
            if (!old.next())
                return ValidationFailed("object not reserved");
            if (sqlite3_column_int64(old.stmt, 0) >= 0 &&
                (sqlite3_column_int64(old.stmt, 0) != bytes || old.text(1) != sha))
                return ValidationFailed("immutable object content changed");
            Statement s(db_,
                        "UPDATE ice_objects SET bytes=?,sha256=? WHERE catalog=? AND path=? AND operation=?");
            sqlite3_bind_int64(s.stmt, 1, bytes);
            s.bind(2, sha);
            s.bind(3, catalog_);
            s.bind(4, path);
            s.bind(5, ctx.operation_id);
            s.next();
            return {};
        } catch (const SqlError &e) {
            return error(e);
        }
    });
}
Result<std::vector<SqliteStore::Object>> SqliteStore::objects(const CommitContext &ctx) {
    std::lock_guard lock(mutex_);
    ICEBERG_ASSIGN_OR_RAISE(auto state, write_state(ctx));
    try {
        Statement s(
            db_, "SELECT path,bytes,sha256 FROM ice_objects WHERE catalog=? AND operation=? ORDER BY path");
        s.bind(1, catalog_);
        s.bind(2, ctx.operation_id);
        std::vector<Object> result;
        while (s.next())
            result.push_back({s.text(0), sqlite3_column_int64(s.stmt, 1), s.text(2)});
        return result;
    } catch (const SqlError &e) {
        return error(e);
    }
}
} // namespace cspark::metadata

namespace cspark::metadata {
iceberg::Result<int64_t> SqliteStore::revision_of(std::string_view ns, std::string_view table,
                                                  std::string_view location) {
    std::lock_guard lock(mutex_);
    try {
        Statement s(db_, "SELECT COUNT(*) FROM ice_commits WHERE catalog=? AND table_id=(SELECT table_id "
                         "FROM ice_tables WHERE catalog=? AND ns=? AND name=?) AND rowid<=(SELECT rowid FROM "
                         "ice_commits WHERE catalog=? AND metadata=? AND table_id=(SELECT table_id FROM "
                         "ice_tables WHERE catalog=? AND ns=? AND name=?))");
        s.bind(1, catalog_);
        s.bind(2, catalog_);
        s.bind(3, ns);
        s.bind(4, table);
        s.bind(5, catalog_);
        s.bind(6, location);
        s.bind(7, catalog_);
        s.bind(8, ns);
        s.bind(9, table);
        s.next();
        return sqlite3_column_int64(s.stmt, 0);
    } catch (const SqlError &e) {
        return error(e);
    }
}
} // namespace cspark::metadata
