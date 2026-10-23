#include "catalog_manager.hpp"
#include <sqlite3.h>
#include <stdexcept>
namespace cspark::metadata {
namespace {
struct DB {
    sqlite3 *db = nullptr;
    explicit DB(const std::filesystem::path &p) {
        if (sqlite3_open(p.c_str(), &db) != SQLITE_OK)
            throw std::runtime_error("open catalog registry");
        sqlite3_busy_timeout(db, 5000);
        exec("PRAGMA synchronous=FULL");
    }
    ~DB() { sqlite3_close(db); }
    void exec(const char *s) {
        if (sqlite3_exec(db, s, nullptr, nullptr, nullptr) != SQLITE_OK)
            throw std::runtime_error(sqlite3_errmsg(db));
    }
};
struct Row {
    DB &db;
    sqlite3_stmt *s = nullptr;
    Row(DB &d, const char *sql) : db(d) {
        if (sqlite3_prepare_v2(d.db, sql, -1, &s, nullptr) != SQLITE_OK)
            throw std::runtime_error(sqlite3_errmsg(d.db));
    }
    ~Row() { sqlite3_finalize(s); }
    void bind(int n, const std::string &v) { sqlite3_bind_text(s, n, v.c_str(), v.size(), SQLITE_TRANSIENT); }
    bool next() {
        int n = sqlite3_step(s);
        if (n == SQLITE_ROW)
            return true;
        if (n != SQLITE_DONE)
            throw std::runtime_error(sqlite3_errmsg(db.db));
        return false;
    }
    std::string text(int i) { return reinterpret_cast<const char *>(sqlite3_column_text(s, i)); }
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
    reload();
    if (by_id_.empty())
        create("local");
}
void CatalogManager::reload() {
    by_id_.clear();
    by_name_.clear();
    DB db(database_);
    Row rows(db, "SELECT id,name,configuration_version,managed FROM ice_catalogs");
    while (rows.next()) {
        CatalogObject c{rows.text(0), rows.text(1), sqlite3_column_int64(rows.s, 2),
                        sqlite3_column_int(rows.s, 3) != 0};
        by_id_.emplace(c.id, c);
        by_name_.emplace(c.name, c.id);
    }
}
CatalogObject CatalogManager::get(const std::string &name) const {
    auto i = by_name_.find(name);
    if (i == by_name_.end())
        throw std::runtime_error("catalog not registered");
    return by_id_.at(i->second);
}
std::vector<CatalogObject> CatalogManager::list() const {
    std::vector<CatalogObject> out;
    for (const auto &i : by_id_)
        out.push_back(i.second);
    return out;
}
CatalogObject CatalogManager::create(const std::string &name, bool managed) {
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
    DB db(database_);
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
} // namespace cspark::metadata
