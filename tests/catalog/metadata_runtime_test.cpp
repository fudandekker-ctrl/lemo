#include "service.hpp"
#include "../../src/catalog/catalog_manager.hpp"
#include "cspark/transport/server.hpp"
#include <filesystem>
#include <iostream>
#include <sqlite3.h>
#include <unistd.h>
#include <algorithm>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <spawn.h>
#include <sys/wait.h>
#include <fcntl.h>
extern char **environ;
#include <iceberg/arrow/arrow_io_internal.h>
#include <iceberg/partition_spec.h>
#include <iceberg/table_metadata.h>
#include <iceberg/transform.h>
using namespace cspark;
namespace fs = std::filesystem;
namespace {
void check(bool ok, const char *message) {
    if (!ok) throw std::runtime_error(message);
}
// Only the test database schema is changed: the INSERT commits normally, then
// the reload SELECT raises SQLite's integer-overflow error at a chosen row.
void catalog_fault_sql(const fs::path &database, const std::string &statement) {
    sqlite3 *db = nullptr;
    check(sqlite3_open(database.c_str(), &db) == SQLITE_OK, "open catalog fault database");
    const auto code = sqlite3_exec(db, statement.c_str(), nullptr, nullptr, nullptr);
    sqlite3_close(db);
    check(code == SQLITE_OK, "configure catalog reload fault");
}
void install_catalog_reload_fault(const fs::path &database, int fail_row) {
    catalog_fault_sql(database,
        "ALTER TABLE ice_catalogs RENAME TO catalog_rows;"
        "CREATE TABLE reload_fault(enabled INTEGER); INSERT INTO reload_fault VALUES(0);"
        "CREATE VIEW ice_catalogs AS SELECT id, CASE WHEN (SELECT enabled FROM reload_fault)=1 "
        "AND rowid >= " + std::to_string(fail_row) +
        " THEN abs(-9223372036854775808) ELSE name END AS name,configuration_version,managed "
        "FROM catalog_rows ORDER BY rowid;"
        "CREATE TRIGGER insert_catalog INSTEAD OF INSERT ON ice_catalogs BEGIN "
        "INSERT INTO catalog_rows VALUES(NEW.id,NEW.name,NEW.configuration_version,NEW.managed);"
        "UPDATE reload_fault SET enabled=1; END;");
}
void remove_catalog_reload_fault(const fs::path &database) {
    catalog_fault_sql(database,
        "DROP VIEW ice_catalogs; ALTER TABLE catalog_rows RENAME TO ice_catalogs; DROP TABLE reload_fault;");
}
template <class F> void rejects_catalog_cache(F fn) {
    try { fn(); }
    catch (const metadata::CatalogStorageError &) { return; }
    throw std::runtime_error("invalid catalog cache remained usable");
}
void catalog_reload_contract(const fs::path &root) {
    for (const int fail_row : {1, 2}) {
        const auto database = root / (fail_row == 1 ? "first-row.db" : "second-row.db");
        metadata::CatalogManager catalogs(database);
        const auto original = catalogs.get("local");
        catalogs.create("existing");
        install_catalog_reload_fault(database, fail_row);
        bool unknown = false;
        try { catalogs.manage("create-new", "create-payload", "catalog-create", "new", "", {}); }
        catch (const metadata::ManagementUnknown &) { unknown = true; }
        check(unknown, "committed management reload fault was not reported");
        rejects_catalog_cache([&] { catalogs.list(); });
        rejects_catalog_cache([&] { catalogs.get("local"); });
        rejects_catalog_cache([&] { catalogs.create("direct"); });
        rejects_catalog_cache([&] { catalogs.manage("blocked", "blocked-payload", "catalog-create", "blocked", "", {}); });
        check(!catalogs.manage("create-new", "different-payload", "catalog-create", "other", "", {}),
              "conflicting receipt changed after reload failure");
        remove_catalog_reload_fault(database);
        // Removing the storage fault must not silently authorize a stale cache.
        rejects_catalog_cache([&] { catalogs.list(); });
        check(catalogs.manage("create-new", "create-payload", "catalog-create", "new", "", {}),
              "original management replay did not recover");
        check(catalogs.list().size() == 3 && catalogs.get("local").id == original.id &&
              !catalogs.get("new").id.empty(), "replay lost committed catalogs or accepted blocked mutation");
        const auto created = catalogs.get("new");
        check(catalogs.manage("create-new", "create-payload", "catalog-create", "new", "", {}) &&
              catalogs.get("new").id == created.id, "replay changed catalog identity");
        metadata::CatalogManager restarted(database);
        check(restarted.list().size() == 3 && restarted.get("new").id == created.id,
              "restart did not preserve committed catalog");
    }
}
template <class F> void rejects(MetadataErrorCode code, F fn) {
    try { fn(); }
    catch (const MetadataError &e) { check(e.code == code, e.what()); return; }
    throw std::runtime_error("request unexpectedly accepted");
}
void catalog_reload_rpc_contract(const fs::path &root) {
    fs::create_directories(root);
    metadata::Service service(root);
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
    service.install_rpc(server);
    server.start();
    MetadataClient client(server.endpoint());
    const auto original = client.describe_catalog("local");
    const auto database = root / "catalog.db";
    install_catalog_reload_fault(database, 2);
    rejects(MetadataErrorCode::Unknown, [&] { client.create_catalog("recovered", "create-recovered"); });
    rejects(MetadataErrorCode::IO, [&] { client.list_catalogs(); });
    rejects(MetadataErrorCode::IO, [&] { client.describe_catalog("local"); });
    rejects(MetadataErrorCode::IO, [&] { client.create_catalog("blocked", "blocked-create"); });
    rejects(MetadataErrorCode::Conflict, [&] { client.create_catalog("other", "create-recovered"); });
    remove_catalog_reload_fault(database);
    client.create_catalog("recovered", "create-recovered");
    check(client.list_catalogs().size() == 2 && client.describe_catalog("local").id == original.id,
          "RPC replay failed to restore catalog cache");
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
template <class T> T unwrap(iceberg::Result<T> value) {
    if (!value) throw std::runtime_error(value.error().message);
    return std::move(*value);
}
// Install metadata-only layout evolution on a separate fixture. No data file is
// written and no partitioned execution support is introduced.
void partition_fixture(const fs::path &root, const MetadataTableInfo &info, const std::string &catalog_id) {
    auto io = iceberg::arrow::ArrowFileSystemFileIO::MakeLocalFileIO();
    auto md = unwrap(iceberg::TableMetadataUtil::Read(*io, info.metadata));
    auto schema = unwrap(md->Schema());
    auto spec = unwrap(iceberg::PartitionSpec::Make(*schema, 7,
        {iceberg::PartitionField(1, 1000, "x_bucket", iceberg::Transform::Bucket(32))}, false));
    md->partition_specs.push_back(std::move(spec)); md->default_spec_id = 7; md->last_partition_id = 1000;
    const auto location = (fs::path(info.metadata).parent_path() / "layout-fixture.metadata.json").string();
    auto status = iceberg::TableMetadataUtil::Write(*io, location, *md);
    if (!status) throw std::runtime_error(status.error().message);
    // Test-only fixture publication, bypassing business transaction execution.
    sqlite3 *db = nullptr; sqlite3_stmt *statement = nullptr;
    check(sqlite3_open((root / "catalog.db").c_str(), &db) == SQLITE_OK, "fixture database");
    check(sqlite3_prepare_v2(db, "UPDATE ice_tables SET metadata=? WHERE catalog=? AND table_id=?", -1, &statement, nullptr) == SQLITE_OK, "fixture prepare");
    sqlite3_bind_text(statement, 1, location.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(statement, 2, catalog_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(statement, 3, info.table_id.c_str(), -1, SQLITE_TRANSIENT);
    check(sqlite3_step(statement) == SQLITE_DONE && sqlite3_changes(db) == 1, "fixture publication");
    sqlite3_finalize(statement); sqlite3_close(db);
}
void check_contract(MetadataClient &client, const MetadataTable &t, const Schema &schema) {
    const auto value = client.describe_table_v2(t);
    auto io = iceberg::arrow::ArrowFileSystemFileIO::MakeLocalFileIO();
    const auto native = unwrap(iceberg::TableMetadataUtil::Read(*io, value.table.metadata));
    check(value.table.schema == schema && value.source_identity == native->table_uuid &&
          value.definition_version == value.table.metadata, "v2 definition identity");
    check(value.layout.default_spec_id == 0 && value.layout.specs.size() == 1 &&
          value.layout.specs[0].fields.empty(), "v2 unpartitioned layout");
    check(std::find(value.capabilities.begin(), value.capabilities.end(), "table.describe") != value.capabilities.end(), "description capability");
    check(std::find(value.capabilities.begin(), value.capabilities.end(), "table.scan") == value.capabilities.end(), "description advertised scanning");
    check(client.describe_catalog_v2(t.catalog).kind == "internal", "local catalog relabeled as external");
}

}
int main(int argc, char **argv) {
    auto root = fs::temp_directory_path() / ("cspark-metadata-runtime-" + std::to_string(getpid()));
    try {
        check(argc==2,"metadata service executable required");
        fs::create_directories(root);
        catalog_reload_contract(root);
        catalog_reload_rpc_contract(root / "cache-rpc");
        const auto error_log=root/"cli-error.json";
        posix_spawn_file_actions_t actions;posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions,STDERR_FILENO,error_log.c_str(),O_WRONLY|O_CREAT|O_TRUNC,0600);
        char *arguments[]={argv[1],nullptr};pid_t child=-1;
        const auto spawned=posix_spawn(&child,argv[1],&actions,nullptr,arguments,environ);
        posix_spawn_file_actions_destroy(&actions);
        check(spawned==0,"cannot spawn metadata service CLI");
        int status=0;check(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==1,
            "metadata service invalid arguments changed exit status");
        std::ifstream diagnostic(error_log);std::string line,extra;std::getline(diagnostic,line);
        check(!std::getline(diagnostic,extra) && !line.empty() && line.front()=='{' && line.back()=='}' &&
            line.find("\"log_version\":1")!=std::string::npos &&
            line.find("\"event\":\"service_failed\"")!=std::string::npos &&
            line.find("\"role\":\"metadata\"")!=std::string::npos &&
            line.find("\"message\":")!=std::string::npos,"metadata service error is not a structured event");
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
            NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
            service.install_rpc(server);
            server.start();
            MetadataClient c(server.endpoint());
            rejects(MetadataErrorCode::Validation, [&] { c.begin_read_transaction({"local","default",""},"invalid",-1); });
            check(c.list_catalogs().size() == 1, "initial catalog");
            c.create_catalog("analytics", "create-analytics");
            c.create_catalog("analytics", "create-analytics");
            catalog_id = c.describe_catalog("analytics").id;
            check(c.describe_catalog("analytics").type == "sqlite-iceberg", "catalog type");
            rejects(MetadataErrorCode::Validation, [&] { c.describe_table_v2({"analytics","sales",""}); });
            rejects(MetadataErrorCode::Validation, [&] { c.describe_table_v2({"analytics","sales","bad/name"}); });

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
            check_contract(c, t, schema);
            const auto version=c.describe_table_version(t,metadata).table;
            check(version.table_id==table_id && version.metadata==metadata && version.schema==schema &&
                  version.revision==info.revision && version.snapshot==info.snapshot,"fixed version description");
            rejects(MetadataErrorCode::Validation,[&]{c.describe_table_version(t,"");});
            rejects(MetadataErrorCode::NotFound,[&]{c.describe_table_version(t,c.describe_table({"analytics","other","orders"}).metadata);});
            const auto layout=c.describe_layout(t,metadata);
            check(layout.table.table_id==table_id && layout.table.metadata==metadata,"table layout identity");
            check(layout.layout.default_spec_id==0 && layout.layout.specs.size()==1 && layout.layout.specs[0].fields.empty(),"unpartitioned specification only");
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
            check(scalar(root, "SELECT count(*) FROM ice_operations") == 3, "description created operation records");
            auto read = c.begin_read_transaction(t, "read-orders");
            check(read.transaction_id == "read-orders" && read.table_id == table_id && read.schema == schema,
                  "read transaction snapshot mismatch");
            check(c.begin_read_transaction(t, "read-orders").metadata == read.metadata,
                  "read transaction replay changed snapshot");
            check(scalar(root, "SELECT count(*) FROM ice_reads WHERE read_id='read-orders'") == 0,
                  "caller transaction identity reused as internal pin identity");
            rejects(MetadataErrorCode::Validation, [&] {
                c.begin_read_transaction(t, "read-orders", read.revision + 1);
            });
            c.commit_read_transaction(t, "read-orders");
            c.commit_read_transaction(t, "read-orders");
            rejects(MetadataErrorCode::Validation, [&] { c.begin_read_transaction(t, "read-orders"); });
            rejects(MetadataErrorCode::Validation, [&] { c.abort_read_transaction(t, "read-orders"); });
            c.begin_read_transaction(t, "aborted-read");
            c.abort_read_transaction(t, "aborted-read");
            c.abort_read_transaction(t, "aborted-read");
            rejects(MetadataErrorCode::Validation, [&] { c.commit_read_transaction(t, "aborted-read"); });
            rejects(MetadataErrorCode::NotFound, [&] { c.commit_read_transaction(t, "unknown-read"); });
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
            MetadataTable partitioned{"local", "fixtures", "partitioned"};
            c.create(partitioned, "partition-fixture", schema);
            auto fixture = c.describe_table(partitioned);
            partition_fixture(root, fixture, c.describe_catalog("local").id);
            auto described = c.describe_table_v2(partitioned);
            check(described.layout.default_spec_id == 7 && described.layout.specs.size() == 2, "historical specs lost");
            const auto &field = described.layout.specs.back().fields.at(0);
            check(field.source_id == 1 && field.field_id == 1000 && field.name == "x_bucket" && field.transform == "bucket[32]", "bucket semantics lost");
            rejects(MetadataErrorCode::Validation, [&] { c.begin_read_transaction(partitioned, "partition-read-rejected"); });
            // Future source transforms remain descriptive, never interpreted by the protocol.
            described.layout.specs.back().fields[0].transform = "future-transform[9]";
            std::ostringstream encoded; metadata_table_description(encoded, described);
            std::istringstream decoded(encoded.str());
            check(metadata_table_description(decoded).layout.specs.back().fields[0].transform == "future-transform[9]", "unknown transform lost");
            std::string malformed = encoded.str();
            auto marker = malformed.find("7 2 0 0 7 1");
            check(marker != std::string::npos, "layout fixture encoding");
            malformed.replace(marker, 1, "8");
            bool invalid = false;
            try { std::istringstream input(malformed); (void)metadata_table_description(input); }
            catch (const std::invalid_argument &) { invalid = true; }
            check(invalid, "missing default spec accepted");

            server.stop(); server.join();
        }
        // Historical managed=false is not an ExternalCatalog connector.
        sql(root, "UPDATE ice_catalogs SET managed=0 WHERE name='analytics'");
        {
            metadata::Service service(root);
            NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root);
            service.install_rpc(server);
            server.start(); MetadataClient c(server.endpoint());
            check(c.describe_catalog("analytics").id == catalog_id, "restart catalog identity");
            auto info = c.describe_table(t);
            check(info.table_id == table_id && info.metadata == metadata && info.schema == schema, "restart table identity");
            check_contract(c, t, schema);
            auto compatibility = c.describe_catalog_v2("analytics");
            check(!compatibility.catalog.managed && compatibility.kind == "internal", "legacy ownership changed");
            check(c.describe_table(t).ownership == "external", "legacy table ownership changed");
            check(std::find(compatibility.capabilities.begin(), compatibility.capabilities.end(), "table.create.unpartitioned-v2") == compatibility.capabilities.end(), "read-only ownership gained create");
            check(c.describe_table_v2({"local", "fixtures", "partitioned"}).layout.default_spec_id == 7, "restart lost layout");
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
