#pragma once
#include "lemo/catalog/catalog.hpp"
#include <sqlite3.h>
#include <memory>
#include <stdexcept>

namespace lemo::test {
// Seed unsupported storage directly for rejection tests; never use the publication API.
inline void seed_obsolete_receipt(const std::filesystem::path &path, const PublishedFile &file,
    bool without_digest_column = false) {
    sqlite3 *raw = nullptr;
    const int opened = sqlite3_open(path.c_str(), &raw);
    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> db(raw, sqlite3_close);
    if (opened != SQLITE_OK) throw std::runtime_error("cannot open legacy receipt fixture");
    const auto execute = [&](const char *sql) {
        if (sqlite3_exec(db.get(), sql, nullptr, nullptr, nullptr) != SQLITE_OK)
            throw std::runtime_error(sqlite3_errmsg(db.get()));
    };
    execute("BEGIN IMMEDIATE");
    execute("ALTER TABLE published_files RENAME TO fixture_receipts");
    if (without_digest_column) {
        execute("CREATE TABLE published_files(uri TEXT PRIMARY KEY,bytes INTEGER NOT NULL CHECK(bytes>=0))");
        execute("INSERT INTO published_files(uri,bytes) SELECT uri,bytes FROM fixture_receipts");
    } else {
        execute("CREATE TABLE published_files(uri TEXT PRIMARY KEY,bytes INTEGER NOT NULL CHECK(bytes>=0),sha256 TEXT NOT NULL DEFAULT '')");
        execute("INSERT INTO published_files SELECT * FROM fixture_receipts");
    }
    execute("DROP TABLE fixture_receipts");
    sqlite3_stmt *statement = nullptr;
    if (sqlite3_prepare_v2(db.get(), "INSERT INTO published_files(uri,bytes) VALUES(?,?)", -1, &statement, nullptr) != SQLITE_OK)
        throw std::runtime_error("cannot prepare legacy receipt fixture");
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> insert(statement, sqlite3_finalize);
    if (sqlite3_bind_text(statement, 1, file.uri.c_str(), -1, SQLITE_TRANSIENT) != SQLITE_OK ||
        sqlite3_bind_int64(statement, 2, file.bytes) != SQLITE_OK || sqlite3_step(statement) != SQLITE_DONE)
        throw std::runtime_error("cannot insert legacy receipt fixture");
    insert.reset();
    execute("COMMIT");
}
inline std::string receipt_fixture_scalar(const std::filesystem::path &path, const char *query) {
    sqlite3 *raw = nullptr;
    const int opened = sqlite3_open_v2(path.c_str(), &raw, SQLITE_OPEN_READONLY, nullptr);
    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> db(raw, sqlite3_close);
    if (opened != SQLITE_OK) throw std::runtime_error("cannot inspect obsolete receipt fixture");
    sqlite3_stmt *statement = nullptr;
    if (sqlite3_prepare_v2(raw, query, -1, &statement, nullptr) != SQLITE_OK)
        throw std::runtime_error(sqlite3_errmsg(raw));
    std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)> row(statement, sqlite3_finalize);
    if (sqlite3_step(statement) != SQLITE_ROW || sqlite3_column_type(statement, 0) == SQLITE_NULL)
        throw std::runtime_error("missing receipt fixture observation");
    return reinterpret_cast<const char *>(sqlite3_column_text(statement, 0));
}
}
