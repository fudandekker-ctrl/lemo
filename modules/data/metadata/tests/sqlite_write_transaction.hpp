#pragma once
#include <filesystem>
#include <stdexcept>
#include <string>
#include <sqlite3.h>

namespace lemo::test {
// A distinct connection keeps SQLite's sole writer occupied until release.
// Query tests must finish before releasing it, rather than merely retry later.
class SqliteWriteTransaction {
public:
    explicit SqliteWriteTransaction(const std::filesystem::path &database) {
        if (sqlite3_open(database.c_str(), &db_) != SQLITE_OK) {
            const std::string message = db_ ? sqlite3_errmsg(db_) : "open writer fixture";
            sqlite3_close(db_); db_ = nullptr;
            throw std::runtime_error(message);
        }
        sqlite3_busy_timeout(db_, 5000);
        if (sqlite3_exec(db_, "BEGIN IMMEDIATE", nullptr, nullptr, nullptr) != SQLITE_OK) {
            const std::string message = sqlite3_errmsg(db_);
            sqlite3_close(db_); db_ = nullptr;
            throw std::runtime_error(message);
        }
    }
    ~SqliteWriteTransaction() { release(); }
    SqliteWriteTransaction(const SqliteWriteTransaction &) = delete;
    SqliteWriteTransaction &operator=(const SqliteWriteTransaction &) = delete;
    void release() noexcept {
        if (!db_) return;
        sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
        sqlite3_close(db_); db_ = nullptr;
    }
private:
    sqlite3 *db_ = nullptr;
};
} // namespace lemo::test
