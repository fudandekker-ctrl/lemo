#pragma once
#include <sqlite3.h>
#include <filesystem>
#include <string>

namespace cspark::metadata {
// Private registry I/O only. Callers retain transactions and error semantics.
template <class Errors> struct RegistryDatabase {
    sqlite3 *db = nullptr;
    explicit RegistryDatabase(const std::filesystem::path &path) {
        if (sqlite3_open(path.c_str(), &db) != SQLITE_OK) {
            sqlite3_close(db);
            Errors::fail(Errors::open_message);
        }
        try {
            sqlite3_busy_timeout(db, 5000);
            exec("PRAGMA synchronous=FULL");
        } catch (...) {
            sqlite3_close(db);
            throw;
        }
    }
    ~RegistryDatabase() { sqlite3_close(db); }
    RegistryDatabase(const RegistryDatabase &) = delete;
    RegistryDatabase &operator=(const RegistryDatabase &) = delete;
    void exec(const char *sql) {
        if (sqlite3_exec(db, sql, nullptr, nullptr, nullptr) != SQLITE_OK)
            Errors::fail(sqlite3_errmsg(db));
    }
    struct Row {
        RegistryDatabase &db;
        sqlite3_stmt *s = nullptr;
        Row(RegistryDatabase &database, const char *sql) : db(database) {
            if (sqlite3_prepare_v2(db.db, sql, -1, &s, nullptr) != SQLITE_OK)
                Errors::fail(sqlite3_errmsg(db.db));
        }
        ~Row() { sqlite3_finalize(s); }
        Row(const Row &) = delete;
        Row &operator=(const Row &) = delete;
        void bind(int n, const std::string &value) {
            const int size = Errors::c_string_binding ? -1 : static_cast<int>(value.size());
            if (sqlite3_bind_text(s, n, value.c_str(), size, SQLITE_TRANSIENT) != SQLITE_OK)
                Errors::fail(Errors::bind_message ? Errors::bind_message : sqlite3_errmsg(db.db));
        }
        bool next() {
            const int code = sqlite3_step(s);
            if (code != SQLITE_ROW && code != SQLITE_DONE)
                Errors::fail(sqlite3_errmsg(db.db));
            return code == SQLITE_ROW;
        }
        std::string text(int n) {
            const auto *value = sqlite3_column_text(s, n);
            if (Errors::null_as_empty && !value) return "";
            return reinterpret_cast<const char *>(value);
        }
    };
};
} // namespace cspark::metadata
