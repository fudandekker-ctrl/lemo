#include "catalog_manager.hpp"
#include <sqlite3.h>
#include <stdexcept>
namespace cspark::metadata {
namespace {
struct DB {
    sqlite3 *db = nullptr;
    explicit DB(const std::filesystem::path &p) {
        if (sqlite3_open(p.c_str(), &db) != SQLITE_OK) {
            sqlite3_close(db);
            throw CatalogStorageError("open catalog registry");
        }
        try {
            sqlite3_busy_timeout(db, 5000);
            exec("PRAGMA synchronous=FULL");
        } catch (...) {
            sqlite3_close(db);
            throw;
        }
    }
    ~DB() { sqlite3_close(db); }
    void exec(const char *s) {
        if (sqlite3_exec(db, s, nullptr, nullptr, nullptr) != SQLITE_OK)
            throw CatalogStorageError(sqlite3_errmsg(db));
    }
};
struct Row {
    DB &db;
    sqlite3_stmt *s = nullptr;
    Row(DB &d, const char *sql) : db(d) {
        if (sqlite3_prepare_v2(d.db, sql, -1, &s, nullptr) != SQLITE_OK)
            throw CatalogStorageError(sqlite3_errmsg(d.db));
    }
    ~Row() { sqlite3_finalize(s); }
    void bind(int n, const std::string &v) {
        if (sqlite3_bind_text(s, n, v.c_str(), v.size(), SQLITE_TRANSIENT) != SQLITE_OK)
            throw CatalogStorageError(sqlite3_errmsg(db.db));
    }
    bool next() {
        int n = sqlite3_step(s);
        if (n == SQLITE_ROW)
            return true;
        if (n != SQLITE_DONE)
            throw CatalogStorageError(sqlite3_errmsg(db.db));
        return false;
    }
    std::string text(int i) {
        const auto *value = sqlite3_column_text(s, i);
        return value ? reinterpret_cast<const char *>(value) : "";
    }
};
void valid(const std::string &s) {
    if (s.empty() || s.size() > 128 ||
        s.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != s.npos)
        throw std::runtime_error("invalid catalog name");
}
} // namespace
CatalogManager::CatalogManager(std::filesystem::path p) : database_(std::move(p)) {
    DB db(database_);
    db.exec("CREATE TABLE IF NOT EXISTS ice_catalogs(id TEXT PRIMARY KEY,name TEXT UNIQUE NOT "
            "NULL,configuration_version INTEGER NOT NULL,managed INTEGER NOT NULL)");
    db.exec("CREATE TABLE IF NOT EXISTS ice_management(operation TEXT PRIMARY KEY,payload TEXT NOT NULL)");
    reload();
    if (by_id_.empty())
        create("local");
}
void CatalogManager::reload() {
    // A durable mutation may already have committed. Retained old maps must not
    // become readable again unless both indexes are completely reconstructed.
    cache_valid_ = false;
    decltype(by_id_) by_id;
    decltype(by_name_) by_name;
    DB db(database_);
    Row rows(db, "SELECT id,name,configuration_version,managed FROM ice_catalogs");
    while (rows.next()) {
        CatalogObject c{rows.text(0), rows.text(1), sqlite3_column_int64(rows.s, 2),
                        sqlite3_column_int(rows.s, 3) != 0};
        by_id.emplace(c.id, c);
        by_name.emplace(c.name, c.id);
    }
    by_id_.swap(by_id);
    by_name_.swap(by_name);
    cache_valid_ = true;
}
void CatalogManager::require_cache() const {
    if (!cache_valid_)
        throw CatalogStorageError("catalog registry cache unavailable; replay original management operation or restart");
}
CatalogObject CatalogManager::get(const std::string &name) const {
    require_cache();
    auto i = by_name_.find(name);
    if (i == by_name_.end())
        throw std::out_of_range("catalog not registered");
    return by_id_.at(i->second);
}
std::vector<CatalogObject> CatalogManager::list() const {
    require_cache();
    std::vector<CatalogObject> out;
    for (const auto &i : by_id_)
        out.push_back(i.second);
    return out;
}
CatalogObject CatalogManager::create(const std::string &name, bool managed) {
    require_cache();
    valid(name);
    if (by_name_.count(name))
        throw std::runtime_error("catalog name exists");
    DB db(database_);
    Row row(db, "INSERT INTO ice_catalogs VALUES(lower(hex(randomblob(16))),?,1,?)");
    row.bind(1, name);
    sqlite3_bind_int(row.s, 2, managed);
    row.next();
    reload();
    return get(name);
}
void CatalogManager::rename(const std::string &name, const std::string &replacement) {
    valid(replacement);
    get(name);
    if (by_name_.count(replacement))
        throw std::runtime_error("catalog target name exists");
    DB db(database_);
    Row namespaces(db, "SELECT 1 FROM ice_namespaces WHERE catalog=? LIMIT 1");
    namespaces.bind(1, get(name).id);
    if (namespaces.next())
        throw std::runtime_error("catalog is not empty");
    Row active(db, "SELECT 1 FROM ice_operations WHERE catalog=? LIMIT 1");
    active.bind(1, get(name).id);
    if (active.next())
        throw std::runtime_error(
            "catalog retains operation identities; rename requires an explicit migration");
    Row row(db, "UPDATE ice_catalogs SET name=?,configuration_version=configuration_version+1 WHERE name=?");
    row.bind(1, replacement);
    row.bind(2, name);
    row.next();
    reload();
}
void CatalogManager::drop(const std::string &name) {
    auto c = get(name);
    if (by_id_.size() == 1)
        throw std::runtime_error("cannot drop the last catalog");
    DB db(database_);
    Row namespaces(db, "SELECT 1 FROM ice_namespaces WHERE catalog=? LIMIT 1");
    namespaces.bind(1, c.id);
    if (namespaces.next())
        throw std::runtime_error("catalog is not empty");
    Row tables(db, "SELECT 1 FROM ice_tables WHERE catalog=? LIMIT 1");
    tables.bind(1, c.id);
    if (tables.next())
        throw std::runtime_error("catalog is not empty");
    Row operations(db, "SELECT 1 FROM ice_operations WHERE catalog=? LIMIT 1");
    operations.bind(1, c.id);
    if (operations.next())
        throw std::runtime_error("catalog retains write evidence");
    Row row(db, "DELETE FROM ice_catalogs WHERE id=?");
    row.bind(1, c.id);
    row.next();
    reload();
}
std::vector<NamespaceObject> CatalogManager::namespaces(const std::string &name) const {
    auto c = get(name);
    DB db(database_);
    Row row(db, "SELECT DISTINCT ns FROM ice_namespaces WHERE catalog=? ORDER BY ns");
    row.bind(1, c.id);
    std::vector<NamespaceObject> out;
    while (row.next()) out.push_back(describe_namespace(name, row.text(0)));
    return out;
}
NamespaceObject CatalogManager::describe_namespace(const std::string &name, const std::string &ns) const {
    valid(ns);
    NamespaceObject out{get(name), ns, {}};
    DB db(database_);
    Row row(db, "SELECT key,value FROM ice_namespaces WHERE catalog=? AND ns=? ORDER BY key");
    row.bind(1, out.catalog.id); row.bind(2, ns);
    bool found = false;
    while (row.next()) {
        found = true;
        if (row.text(0) != "exists") out.properties.emplace(row.text(0), row.text(1));
    }
    if (!found) throw std::out_of_range("namespace not found");
    return out;
}
bool CatalogManager::manage(const std::string &operation, const std::string &payload,
                            const std::string &verb, const std::string &name, const std::string &ns,
                            const std::map<std::string, std::string> &properties) {
    valid(operation); valid(name);
    DB db(database_);
    db.exec("BEGIN IMMEDIATE");
    try {
        {
            Row old(db, "SELECT payload FROM ice_management WHERE operation=?");
            old.bind(1, operation);
            if (old.next()) {
                bool match = old.text(0) == payload;
                db.exec("ROLLBACK");
                if (match) reload();
                return match;
            }
        }
        require_cache();
        auto exists = [&](const char *sql, const std::string &id, bool with_ns = false) {
            Row row(db, sql); row.bind(1, id);
            if (with_ns) row.bind(2, ns);
            return row.next();
        };
        if (verb == "catalog-create") {
            if (by_name_.count(name)) throw std::logic_error("catalog name exists");
            Row row(db, "INSERT INTO ice_catalogs VALUES(lower(hex(randomblob(16))),?,1,1)");
            row.bind(1, name); row.next();
        } else {
            auto c = get(name);
            if (verb == "catalog-rename" || verb == "catalog-drop") {
                if (exists("SELECT 1 FROM ice_namespaces WHERE catalog=? LIMIT 1", c.id) ||
                    exists("SELECT 1 FROM ice_tables WHERE catalog=? LIMIT 1", c.id) ||
                    exists("SELECT 1 FROM ice_operations WHERE catalog=? LIMIT 1", c.id) ||
                    exists("SELECT 1 FROM ice_reads WHERE catalog=? LIMIT 1", c.id))
                    throw std::logic_error("catalog is not empty or retains transaction evidence");
                if (verb == "catalog-rename") {
                    valid(ns);
                    if (by_name_.count(ns)) throw std::logic_error("catalog target name exists");
                    Row row(db, "UPDATE ice_catalogs SET name=?,configuration_version=configuration_version+1 WHERE id=?");
                    row.bind(1, ns); row.bind(2, c.id); row.next();
                } else {
                    if (by_id_.size() == 1) throw std::logic_error("cannot drop the last catalog");
                    Row row(db, "DELETE FROM ice_catalogs WHERE id=?"); row.bind(1, c.id); row.next();
                }
            } else {
                valid(ns);
                bool found = exists("SELECT 1 FROM ice_namespaces WHERE catalog=? AND ns=? LIMIT 1", c.id, true);
                if (verb == "namespace-create") {
                    if (found) throw std::logic_error("namespace exists");
                } else if (!found) throw std::out_of_range("namespace not found");
                if (verb == "namespace-drop") {
                    if (exists("SELECT 1 FROM ice_tables WHERE catalog=? AND ns=? LIMIT 1", c.id, true) ||
                        exists("SELECT 1 FROM ice_operations WHERE catalog=? AND ns=? LIMIT 1", c.id, true) ||
                        exists("SELECT 1 FROM ice_reads WHERE catalog=? AND ns=? LIMIT 1", c.id, true))
                        throw std::logic_error("namespace is not empty or retains transaction evidence");
                } else if (verb != "namespace-create" && verb != "namespace-replace")
                    throw std::invalid_argument("unknown management verb");
                if (verb != "namespace-create") {
                    Row row(db, "DELETE FROM ice_namespaces WHERE catalog=? AND ns=?");
                    row.bind(1, c.id); row.bind(2, ns); row.next();
                }
                if (verb != "namespace-drop") {
                    auto insert = [&](const std::string &key, const std::string &value) {
                        Row row(db, "INSERT INTO ice_namespaces VALUES(?,?,?,?)");
                        row.bind(1, c.id); row.bind(2, ns); row.bind(3, key); row.bind(4, value); row.next();
                    };
                    insert("exists", "true");
                    for (const auto &p : properties) insert(p.first, p.second);
                }
            }
        }
        Row receipt(db, "INSERT INTO ice_management VALUES(?,?)");
        receipt.bind(1, operation); receipt.bind(2, payload); receipt.next();
        try { db.exec("COMMIT"); }
        catch (...) { throw ManagementUnknown("management COMMIT result unknown; replay original operation"); }
    } catch (...) {
        try { db.exec("ROLLBACK"); } catch (...) {}
        throw;
    }
    try { reload(); }
    catch (...) { throw ManagementUnknown("management committed; reload failed; replay original operation"); }
    return true;
}
} // namespace cspark::metadata
