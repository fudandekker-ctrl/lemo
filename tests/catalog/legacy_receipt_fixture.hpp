#pragma once
#include "cspark/catalog/catalog.hpp"
#include <sqlite3.h>
#include <memory>
#include <stdexcept>

namespace cspark::test {
// Seed historical storage directly; never weaken the current publication API.
inline void seed_size_only_receipt(const std::filesystem::path &path, const PublishedFile &file,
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
    if (without_digest_column) {
        execute("ALTER TABLE published_files RENAME TO fixture_receipts");
        execute("CREATE TABLE published_files(uri TEXT PRIMARY KEY,bytes INTEGER NOT NULL CHECK(bytes>=0))");
        execute("INSERT INTO published_files(uri,bytes) SELECT uri,bytes FROM fixture_receipts");
        execute("DROP TABLE fixture_receipts");
    }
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
}
