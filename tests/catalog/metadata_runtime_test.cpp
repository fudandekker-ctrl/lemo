#include "service.hpp"
#include "cspark/transport/server.hpp"
#include <filesystem>
#include <iostream>
#include <sqlite3.h>
#include <unistd.h>
using namespace cspark;
namespace fs = std::filesystem;
namespace {
void check(bool ok, const char *message) {
    if (!ok) throw std::runtime_error(message);
}
template <class F> void rejects(MetadataErrorCode code, F fn) {
    try { fn(); }
    catch (const MetadataError &e) { check(e.code == code, e.what()); return; }
    throw std::runtime_error("request unexpectedly accepted");
}
void sql(const fs::path &root, const std::string &statement) {
    sqlite3 *db = nullptr;
    check(sqlite3_open((root / "catalog.db").c_str(), &db) == SQLITE_OK, "open test database");
    int code = sqlite3_exec(db, statement.c_str(), nullptr, nullptr, nullptr);
    sqlite3_close(db);
    check(code == SQLITE_OK, "test SQL failed");
}
int64_t scalar(const fs::path &root, const std::string &statement) {
    sqlite3 *db = nullptr; sqlite3_stmt *s = nullptr;
    check(sqlite3_open((root / "catalog.db").c_str(), &db) == SQLITE_OK, "open database");
    check(sqlite3_prepare_v2(db, statement.c_str(), -1, &s, nullptr) == SQLITE_OK, "prepare scalar");
    check(sqlite3_step(s) == SQLITE_ROW, "read scalar");
    auto value = sqlite3_column_int64(s, 0);
    sqlite3_finalize(s); sqlite3_close(db); return value;
}
}
int main() {
    auto root = fs::temp_directory_path() / ("cspark-metadata-runtime-" + std::to_string(getpid()));
    try {
        std::string catalog_id, table_id, metadata;
        Schema schema{{1, "x", {TypeKind::BigInt}, true}};
        auto t = resolve_metadata_table("analytics.sales.orders");
        check(resolve_metadata_table("orders").ns == "default", "default namespace");
        check(resolve_metadata_table("sales.orders", "analytics").catalog == "analytics", "default catalog");
        for (const auto &invalid : {"", ".a", "a.", "a.b.c.d", "a..c", "\"a\"", "a b"}) {
            bool rejected = false;
            try { (void)resolve_metadata_table(invalid); } catch (const std::invalid_argument &) { rejected = true; }
            check(rejected, "invalid name accepted");
        }
        {
            metadata::Service service(root);
            NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root,
                                 [&](const std::string &wire) { return service.request(wire); });
            server.start();
            MetadataClient c(server.endpoint());
            rejects(MetadataErrorCode::Validation, [&] { c.call("acquire"); });
            check(c.list_catalogs().size() == 1, "initial catalog");
            c.create_catalog("analytics", "create-analytics");
            c.create_catalog("analytics", "create-analytics");
            catalog_id = c.describe_catalog("analytics").id;
            check(c.describe_catalog("analytics").type == "sqlite-iceberg", "catalog type");
            rejects(MetadataErrorCode::Conflict, [&] { c.create_catalog("other", "create-analytics"); });
            rejects(MetadataErrorCode::Conflict, [&] { c.create_catalog("analytics", "duplicate"); });
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_catalog("missing"); });
            rejects(MetadataErrorCode::Validation, [&] { c.create_catalog("bad.name", "bad-name"); });
            c.create_namespace("analytics", "empty", "create-empty");
            check(c.list_namespaces("analytics").size() == 1, "empty namespace persisted");
            c.replace_namespace_properties("analytics", "empty", "empty-props", {{"owner", "team a"}});
            c.replace_namespace_properties("analytics", "empty", "empty-props", {{"owner", "team a"}});
            rejects(MetadataErrorCode::Conflict, [&] {
                c.replace_namespace_properties("analytics", "empty", "empty-props", {{"owner", "changed"}});
            });
            c.replace_namespace_properties("analytics", "empty", "empty-clear", {});
            check(c.describe_namespace("analytics", "empty").properties.empty(), "property removal");
            rejects(MetadataErrorCode::Validation, [&] {
                c.create_namespace("analytics", "invalid", "reserved", {{"exists", "false"}});
            });
            rejects(MetadataErrorCode::Validation, [&] {
                c.create_namespace("analytics", "invalid", "location", {{"location", "/outside"}});
            });
            c.create_namespace("analytics", "sales", "create-sales", {{"owner", "finance"}});
            c.create(t, "create-orders", schema);
            c.create({"local", "sales", "orders"}, "create-orders", schema);
            c.create({"analytics", "other", "orders"}, "create-other-orders", schema);
            check(c.list_tables("analytics", "sales").size() == 1, "list table");
            auto info = c.describe_table(t);
            table_id = info.table_id; metadata = info.metadata;
            check(info.schema == schema && info.format == "iceberg" && info.ownership == "managed" &&
                  info.revision == 1 && info.snapshot == 0 && !info.location.empty(), "table description");
            const auto layout=c.call("table-layout \"analytics\" \"sales\" \"orders\" \""+metadata+"\"");
            check(layout.rfind("CSPARK_TABLE_LAYOUT 2 ",0)==0 && layout.find(table_id)!=std::string::npos,"table layout identity");
            check(layout.substr(layout.size()-7)=="0 1 0 0","unpartitioned specification only");
            check(c.describe_table({"local", "sales", "orders"}).table_id != table_id, "catalog isolation");
            check(c.describe_table({"analytics", "other", "orders"}).table_id != table_id, "namespace isolation");
            check(c.table_exists(t) && !c.table_exists({"analytics", "sales", "absent"}), "existence");
            check(!c.table_exists({"analytics", "absent", "absent"}), "missing namespace existence");
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_table({"analytics", "sales", "absent"}); });
            rejects(MetadataErrorCode::NotFound, [&] { c.list_tables("analytics", "absent"); });
            rejects(MetadataErrorCode::NotFound, [&] { c.list_namespaces("absent"); });
            rejects(MetadataErrorCode::Conflict, [&] { c.drop_namespace("analytics", "sales", "drop-nonempty"); });
            rejects(MetadataErrorCode::Conflict, [&] { c.drop_catalog("analytics", "drop-nonempty-cat"); });
            rejects(MetadataErrorCode::Conflict, [&] { c.rename_catalog("analytics", "new", "rename-nonempty"); });
            check(scalar(root, "SELECT count(*) FROM ice_reads") == 0, "describe created read pins");
            auto read = c.acquire(t, "read-orders");
            check(read.table_id == table_id && read.schema == schema, "fixed read mismatch");
            c.release(t, "read-orders");
            c.create_catalog("scratch", "create-scratch");
            auto scratch = c.describe_catalog("scratch");
            c.rename_catalog("scratch", "renamed", "rename-scratch");
            check(c.describe_catalog("renamed").id == scratch.id &&
                  c.describe_catalog("renamed").configuration_version == 2, "rename identity");
            c.drop_catalog("renamed", "drop-scratch");
            // An earlier acknowledged request must not recreate a later-dropped object.
            c.create_catalog("scratch", "create-scratch");
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_catalog("scratch"); });
            // Fail receipt insertion after the directory mutation: both must roll back.
            sql(root, "CREATE TRIGGER reject_management BEFORE INSERT ON ice_management "
                      "WHEN NEW.operation='fault' BEGIN SELECT RAISE(ABORT,'injected receipt failure'); END");
            rejects(MetadataErrorCode::IO, [&] { c.create_namespace("analytics", "rollback", "fault"); });
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_namespace("analytics", "rollback"); });
            sql(root, "DROP TRIGGER reject_management");
            c.create_namespace("analytics", "rollback", "fault");
            c.drop_namespace("analytics", "rollback", "drop-rollback");
            c.drop_namespace("analytics", "rollback", "drop-rollback");
            check(c.list_catalogs().size() == 2, "catalog listing");
            server.stop(); server.join();
        }
        {
            metadata::Service service(root);
            NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root,
                                 [&](const std::string &wire) { return service.request(wire); });
            server.start(); MetadataClient c(server.endpoint());
            check(c.describe_catalog("analytics").id == catalog_id, "restart catalog identity");
            auto info = c.describe_table(t);
            check(info.table_id == table_id && info.metadata == metadata && info.schema == schema, "restart table identity");
            check(c.describe_namespace("analytics", "sales").properties.at("owner") == "finance", "restart properties");
            c.create_catalog("analytics", "create-analytics");
            c.replace_namespace_properties("analytics", "empty", "empty-props", {{"owner", "team a"}});
            check(c.describe_namespace("analytics", "empty").properties.empty(), "old receipt reapplied mutation");
            c.drop_namespace("analytics", "empty", "drop-empty");
            c.drop_catalog("renamed", "drop-scratch");
            rejects(MetadataErrorCode::NotFound, [&] { c.describe_namespace("analytics", "empty"); });
            server.stop(); server.join();
        }
        fs::remove_all(root);
        std::cout << "metadata management / RPC / restart / atomic receipt checks passed\n";
    } catch (const std::exception &e) {
        std::cerr << e.what() << " artifacts=" << root << '\n'; return 1;
    }
}
