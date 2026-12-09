#include "sqlite_store.hpp"
#include "view_metadata.hpp"
#include "sqlite_write_transaction.hpp"
#include "iceberg/catalog/sql/sql_catalog.h"
#include "iceberg/file_io.h"
#include "iceberg/schema.h"
#include "iceberg/partition_spec.h"
#include "iceberg/sort_order.h"
#include "iceberg/table.h"
#include "iceberg/table_identifier.h"
#include "iceberg/type.h"
#include "iceberg/update/update_properties.h"
#include <fstream>
#include <iostream>
#include <thread>
#include <unistd.h>
#include <spawn.h>
#include <sys/wait.h>
extern char **environ;

using namespace iceberg;
using namespace lemo::metadata;
namespace fs = std::filesystem;
void check(bool value, const char *message) {
    if (!value)
        throw std::runtime_error(message);
}
void schema_initialization_contract(const fs::path &database) {
    sqlite3 *db = nullptr;
    check(sqlite3_open(database.c_str(), &db) == SQLITE_OK, "open schema fault fixture");
    struct Close {sqlite3 *db;~Close(){sqlite3_close(db);}} close{db};
    // A pre-existing view makes the later table/index setup fail, after earlier
    // CREATE statements have run inside the startup transaction.
    check(sqlite3_exec(db, "CREATE VIEW ice_write_attempts AS SELECT '' AS catalog,'' AS operation",
                      nullptr, nullptr, nullptr) == SQLITE_OK, "configure schema fault");
    SqliteStore store(database, "local");
    check(!store.InitializeSchema(), "broken schema initialization unexpectedly succeeded");
    sqlite3_stmt *statement = nullptr;
    check(sqlite3_prepare_v2(db, "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name LIKE 'ice_%'",
                             -1, &statement, nullptr) == SQLITE_OK, "inspect failed schema migration");
    const bool rolled_back = sqlite3_step(statement) == SQLITE_ROW && sqlite3_column_int(statement,0) == 0;
    sqlite3_finalize(statement);
    check(rolled_back, "failed schema migration retained partially created tables");
    check(!store.Initialize(), "connection accepted a partially initialized schema");
    check(sqlite3_exec(db, "DROP VIEW ice_write_attempts", nullptr, nullptr, nullptr) == SQLITE_OK,
          "remove schema initialization fault");
    check(bool(store.InitializeSchema()) && bool(store.Initialize()), "schema initialization could not retry after rollback");
    SqliteStore reopened(database, "local");
    check(bool(reopened.Initialize()), "cold connection did not see successfully initialized schema");
}
template <class T> T unwrap(Result<T> result) {
    if (!result)
        throw std::runtime_error(result.error().message);
    return std::move(*result);
}
void ok(Status s) {
    if (!s)
        throw std::runtime_error(s.error().message);
}
int scalar(const fs::path &database,const char *sql) {
    sqlite3 *db=nullptr;sqlite3_stmt *statement=nullptr;
    check(sqlite3_open(database.c_str(),&db)==SQLITE_OK,"open assertion database");
    check(sqlite3_prepare_v2(db,sql,-1,&statement,nullptr)==SQLITE_OK,"prepare scalar assertion");
    check(sqlite3_step(statement)==SQLITE_ROW,"read scalar assertion");
    const auto result=sqlite3_column_int(statement,0);
    sqlite3_finalize(statement);sqlite3_close(db);return result;
}
void prepare(SqliteStore &store, const CommitContext &ctx) {
    ok(store.begin_write(ctx));
    ok(store.seal_write(ctx, "selected-output-v1"));
    ok(store.mark_committing(ctx));
}
void view_head_publication_contract(const fs::path &database) {
    SqliteStore catalog(database, "local");
    ok(catalog.InitializeSchema());
    const SqliteStore::ViewHead initial{"view-id", "metadata-v1"};
    check(!catalog.PublishViewHead("db", "v", initial), "view publication accepted a missing namespace");
    ok(catalog.InsertNamespaceProperty("db", "exists", "true"));
    ok(catalog.PublishViewHead("db", "v", initial));
    check(!catalog.PublishViewHead("db", "v", {"different-id", "conflicting-metadata"}),
        "view name allowed a second creation");
    check(!catalog.DeleteNamespace("db"), "namespace containing a view could be deleted");

    SqliteStore writer(database, "local");
    ok(writer.Initialize());
    ok(writer.PublishViewHead("db", "v", {"view-id", "metadata-v2"}, "metadata-v1"));
    check(!catalog.PublishViewHead("db", "v", {"view-id", "stale-metadata"}, "metadata-v1"),
        "stale view replacement overwrote another writer");
    check(!catalog.PublishViewHead("db", "v", {"different-id", "wrong-identity"}, "metadata-v2"),
        "view replacement accepted a different identity");
    const auto installed = unwrap(catalog.LoadViewHead("db", "v"));
    check(installed && installed->view_id == "view-id" && installed->metadata_location == "metadata-v2",
        "view read lost the published head after rejected replacement");
    check(!unwrap(catalog.TableExists("db", "v")), "table lookup interpreted a view as a data table");

    CommitContext collision{"collision", "create-payload", "table-id", "db", "v"};
    SqliteStore table_writer(database, "local", collision);
    ok(table_writer.Initialize());
    prepare(table_writer, collision);
    check(!table_writer.InsertTable("db", "v", "table-head"), "table creation replaced a view name");
    check(!unwrap(catalog.TableExists("db", "v")), "table conflict published a table");

    CommitContext table{"create-table", "create-payload", "second-table-id", "db", "t"};
    SqliteStore existing_table(database, "local", table);
    ok(existing_table.Initialize());
    prepare(existing_table, table);
    ok(existing_table.InsertTable("db", "t", "table-head"));
    check(!catalog.PublishViewHead("db", "t", {"other-view-id", "metadata-v1"}),
        "view creation claimed an existing table name");
    check(!unwrap(catalog.LoadViewHead("db", "t")), "view conflict published a view");
}
// Metadata-only FileIO for this integration test. Append/scan need real format IO;
// this test deliberately exercises upstream SqlCatalog without a fake Catalog.
class MetadataIO final : public FileIO {
    class Stream final : public PositionOutputStream {
    public:
        Stream(MetadataIO &io, std::string path) : io_(io), path_(std::move(path)) {}
        Result<int64_t> Position() const override { return static_cast<int64_t>(contents_.size()); }
        Status Write(std::span<const std::byte> bytes) override {
            contents_.append(reinterpret_cast<const char *>(bytes.data()), bytes.size());
            return {};
        }
        Status Flush() override { return {}; }
        Status Close() override {
            if (closed_) return {};
            closed_ = true;
            return io_.WriteFile(path_, contents_);
        }
    private:
        MetadataIO &io_;
        std::string path_;
        std::string contents_;
        bool closed_ = false;
    };
    class Output final : public OutputFile {
    public:
        Output(MetadataIO &io, std::string path) : io_(io), path_(std::move(path)) {}
        std::string_view location() const override { return path_; }
        Result<std::unique_ptr<PositionOutputStream>> Create() override {
            if (fs::exists(path_)) return AlreadyExists("immutable metadata exists");
            return std::make_unique<Stream>(io_, path_);
        }
        Result<std::unique_ptr<PositionOutputStream>> CreateOrOverwrite() override {
            return NotAllowed("view metadata must not use overwrite");
        }
    private:
        MetadataIO &io_;
        std::string path_;
    };
  public:
    Result<std::unique_ptr<OutputFile>> NewOutputFile(std::string path) override {
        return std::make_unique<Output>(*this, std::move(path));
    }
    Result<std::string> ReadFile(const std::string &path, std::optional<size_t>) override {
        std::ifstream in(path, std::ios::binary);
        if (!in)
            return IOError("cannot read metadata");
        return std::string(std::istreambuf_iterator<char>(in), {});
    }
    Status WriteFile(const std::string &path, std::string_view content) override {
        if (fs::exists(path))
            return AlreadyExists("immutable metadata exists");
        fs::create_directories(fs::path(path).parent_path());
        std::ofstream out(path, std::ios::binary);
        out << content;
        out.close();
        if (!out)
            return IOError("cannot write metadata");
        return {};
    }
    Status DeleteFile(const std::string &) override { return NotAllowed("automatic deletion disabled"); }
};
void view_metadata_contract(const fs::path &root) {
    using lemo::metadata::ViewMetadata;
    const Schema schema({SchemaField::MakeRequired(1, "x", int64())}, 0);
    const auto location = (root / "view").string();
    const auto initial = unwrap(ViewMetadata::Create("01234567-89ab-cdef-0123-456789abcdef", location, schema,
        {"spark", "SELECT 1 AS x", "spark_catalog", {"db"}, {}, 1}, {{"comment", "original"}}));
    const auto replacement = unwrap(initial.Replace(schema,
        {"spark", "SELECT 2 AS x", "spark_catalog", {"db"}, {}, 2}));
    const auto generated = unwrap(ViewMetadata::Create(initial.uuid(), location, schema,
        {"spark", "SELECT 1 AS x", "spark_catalog", {"db"}, {}, 1},
        {{"comment", "persistent"}, {"view.query.out.col.1", "old"}, {"lemo.view.column-comment.0", "old"}}));
    const auto refresh = unwrap(generated.Replace(schema, {"spark", "SELECT 2 AS x", "spark_catalog", {"db"}, {}, 2},
        {{"view.query.out.col.0", "x"}}, ViewMetadata::PropertyUpdate::RefreshDefinition));
    const auto &refreshed_properties = refresh.document().at("properties");
    check(refreshed_properties.at("comment") == "persistent" && !refreshed_properties.contains("view.query.out.col.1") &&
        !refreshed_properties.contains("lemo.view.column-comment.0"), "ALTER VIEW retains comments only at view level");
    const auto fresh = unwrap(generated.Replace(schema, {"spark", "SELECT 2 AS x", "spark_catalog", {"db"}, {}, 2},
        {}, ViewMetadata::PropertyUpdate::Replace));
    check(!fresh.document().contains("properties"), "CREATE OR REPLACE retained the previous view properties");
    check(initial.document().at("current-version-id") == 1 &&
        replacement.document().at("current-version-id") == 2 &&
        replacement.document().at("versions").size() == 2 &&
        replacement.document().at("schemas").size() == 1 &&
        replacement.document().at("version-log").size() == 2,
        "view replacement preserves the base, appends history, and reuses the schema");
    const auto changed_properties = unwrap(replacement.UpdateProperties({{"view.schemaMode", "COMPENSATION"}}, {"comment"}));
    auto expected_properties_only = replacement.document();
    expected_properties_only["properties"] = {{"view.schemaMode", "COMPENSATION"}};
    check(changed_properties.document() == expected_properties_only,
        "view property update preserves current version, SQL and history");
    check(!replacement.UpdateProperties({{"comment", "contradiction"}}, {"comment"}),
        "view property update accepted the same key in updates and removals");

    auto rolled_back = replacement.document();
    rolled_back["current-version-id"] = 1;
    rolled_back["version-log"].push_back({{"version-id", 1}, {"timestamp-ms", 3}});
    const auto rolled_back_view = unwrap(ViewMetadata::Parse(rolled_back.dump()));
    const auto compacted_properties = unwrap(rolled_back_view.UpdateProperties({{"version.history.num-entries", "1"}}));
    check(compacted_properties.document().at("current-version-id") == 1 &&
        compacted_properties.document().at("versions").size() == 1 &&
        compacted_properties.document().at("versions").front().at("version-id") == 1 &&
        compacted_properties.document().at("version-log").size() == 1,
        "view property retention protects an older current version");

    MetadataIO io;
    const auto path = (root / "view-v2.metadata.json").string();
    ok(replacement.Write(io, path));
    check(!initial.Write(io, path), "view metadata file was overwritten");
    const auto decoded = unwrap(ViewMetadata::Parse(unwrap(io.ReadFile(path, std::nullopt))));
    check(decoded.uuid() == initial.uuid() && decoded.document() == replacement.document(),
        "Iceberg view metadata roundtrip changed the view definition");
    check(!decoded.Replace(schema, {"other", "SELECT 3 AS x", "spark_catalog", {"db"}, {}, 3}),
        "view replacement silently dropped the existing Spark dialect");
    const auto short_history = unwrap(ViewMetadata::Create(initial.uuid(), location, schema,
        {"spark", "SELECT 1", "spark_catalog", {"db"}, {}, 1}, {{"version.history.num-entries", "1"}}));
    const auto compact = unwrap(short_history.Replace(schema, {"spark", "SELECT 2", "spark_catalog", {"db"}, {}, 2}));
    check(compact.document().at("versions").size() == 1 && compact.document().at("version-log").size() == 1 &&
        compact.document().at("version-log").front().at("version-id") == 2,
        "view metadata expires old versions and prunes their history");
    auto invalid = decoded.document();
    invalid["current-version-id"] = 404;
    check(!ViewMetadata::Parse(invalid.dump()), "view metadata accepted a missing current version");
    auto invalid_schema = decoded.document();
    invalid_schema.at("versions").front()["schema-id"] = int64_t{4294967296};
    check(!ViewMetadata::Parse(invalid_schema.dump()), "view metadata truncated an out-of-range schema ID");
}
int main(int argc, char **argv) {
    try {
        if (argc == 4) {
            SqliteStore worker(argv[2], "local",
                               CommitContext{"process", "process-payload", "stable-table", "db", "t"});
            ok(worker.Initialize());
            if (std::string(argv[1]) == "--crash-open-transaction") {
                (void)worker.RunInTransaction([&]() -> Status {
                    ok(worker.InsertNamespaceProperty("crash", "uncommitted", "value"));
                    _exit(73);
                });
            } else if (std::string(argv[1]) == "--lose-success-response") {
                CommitContext ctx{"process", "process-payload", "stable-table", "db", "t"};
                prepare(worker, ctx);
                check(unwrap(worker.UpdateTableMetadataLocation("db", "t", "process-head", argv[3],
                                                                argv[3])) == 1,
                      "process commit failed");
                _exit(73); // Table head committed, no response to parent/client.
            }
            return 2;
        }
        fs::path root = fs::temp_directory_path() / ("lemo-iceberg-store-" + std::to_string(getpid()));
        fs::create_directories(root);
        schema_initialization_contract(root / "schema-failure.db");
        view_head_publication_contract(root / "view-head.db");
        view_metadata_contract(root);
        auto database = root / "catalog.db";
        CommitContext create{"create", "create-payload", "stable-table", "db", "t"};
        auto store = std::make_shared<SqliteStore>(database, "local", create);
        check(!store->Initialize(), "connection setup silently bootstrapped an empty database");
        ok(store->InitializeSchema());
        prepare(*store, create);
        auto io = std::make_shared<MetadataIO>();
        sql::SqlCatalogConfig config{
            .name = "local", .uri = database.string(), .warehouse_location = root.string()};
        auto catalog = unwrap(sql::SqlCatalog::Make(config, io, store));
        Namespace ns{{"db"}};
        ok(catalog->CreateNamespace(ns, {{"owner", "test"}}));
        TableIdentifier id{ns, "t"};
        auto schema =
            std::make_shared<Schema>(std::vector<SchemaField>{SchemaField::MakeRequired(1, "x", int64())}, 1);
        auto table = unwrap(catalog->CreateTable(id, schema, PartitionSpec::Unpartitioned(),
                                                 SortOrder::Unsorted(), (root / "t").string(), {}));
        auto first = unwrap(store->receipt(create));
        check(first.has_value() && fs::exists(first->metadata_location), "create receipt missing");
        check(unwrap(catalog->LoadTable(id))->schema().has_value(), "load upstream metadata");
        {
            lemo::test::SqliteWriteTransaction held(database);
            auto reader = std::make_shared<SqliteStore>(database, "local");
            ok(reader->Initialize());
            ok(reader->enable_query_only());
            // Make calls Initialize again. Even a cold connection must remain
            // usable with query_only and while another connection owns writes.
            auto read_catalog = unwrap(sql::SqlCatalog::Make(config, io, reader));
            check(unwrap(read_catalog->LoadTable(id))->metadata_file_location() == first->metadata_location,
                  "read catalog needed a write transaction or changed the fixed version");
            // Remove contention so rejection below proves query_only itself.
            held.release();
            check(!reader->begin_read_transaction("query-only-reader", "db", "t"),
                  "query-only connection silently created a read pin");
            check(unwrap(store->read_roots("db", "t")).empty(), "query-only failure left a read pin");
        }
        CommitContext update{"update", "update-payload", "stable-table", "db", "t"};
        auto writer = std::make_shared<SqliteStore>(database, "local", update);
        auto writable = unwrap(sql::SqlCatalog::Make(config, io, writer));
        prepare(*writer, update);
        check(unwrap(writer->begin_read_transaction("reader", "db", "t")) == first->metadata_location,
              "read pin mismatch");
        auto loaded = unwrap(writable->LoadTable(id));
        auto properties = unwrap(loaded->NewUpdateProperties());
        properties->Set("lemo.test", "yes");
        ok(properties->Commit());
        auto second = unwrap(writer->receipt(update));
        check(second.has_value() && second->metadata_location != first->metadata_location,
              "pointer not advanced");
        // Schema operations protect their base without being parsed as data writes.
        CommitContext schema_pending{"schema-pending","LEMO_SCHEMA_ADD 1 fixture","stable-table","db","t",second->metadata_location};
        SqliteStore schema_store(database,"local",schema_pending);ok(schema_store.Initialize());
        ok(schema_store.begin_write(schema_pending,second->metadata_location));
        check(unwrap(schema_store.schema_roots("db","t"))==std::vector<std::string>{second->metadata_location},"pending Schema base not protected");
        check(unwrap(schema_store.pending_write_payloads("db","t")).empty(),"Schema intent parsed as data write");
        ok(schema_store.seal_write(schema_pending,"schema-add"));ok(schema_store.mark_committing(schema_pending));
        check(unwrap(schema_store.schema_roots("db","t")).size()==1,"committing Schema base unprotected");
        check(!schema_store.abort_write(schema_pending),"unknown Schema operation aborted without reconciliation");
        ok(schema_store.reconcile_unpublished(schema_pending));ok(schema_store.abort_write(schema_pending));
        check(unwrap(schema_store.schema_roots("db","t")).empty(),"terminal Schema base retained");
        // An old operation remains confirmable after current head advances.
        SqliteStore restarted(database, "local");
        ok(restarted.Initialize());
        check(unwrap(restarted.receipt(create))->metadata_location == first->metadata_location,
              "old receipt lost");
        check(unwrap(restarted.revision_of("db","t",first->metadata_location))==1 &&
              unwrap(restarted.revision_of("db","t",second->metadata_location))==2,
              "historical metadata revision changed after head update");
        check(unwrap(restarted.revision_of("db","absent",first->metadata_location))==0 &&
              unwrap(restarted.revision_of("db","t","absent.metadata.json"))==0,"unregistered metadata version accepted");
        auto mismatch = create;
        mismatch.payload = "different";
        check(!restarted.receipt(mismatch), "payload identity not fenced");
        CommitContext stale{"stale", "stale-payload", "stable-table", "db", "t"};
        SqliteStore stale_store(database, "local", stale);
        ok(stale_store.Initialize());
        prepare(stale_store, stale);
        check(unwrap(stale_store.UpdateTableMetadataLocation("db", "t", "bad", "old",
                                                             first->metadata_location)) == 0,
              "stale CAS accepted");
        check(!unwrap(stale_store.receipt(stale)), "stale CAS wrote receipt");
        // Force receipt insertion failure after CAS, proving rollback of both.
        sqlite3 *fault = nullptr;
        check(sqlite3_open(database.c_str(), &fault) == SQLITE_OK, "open fault database");
        check(sqlite3_exec(fault,
                           "CREATE TRIGGER reject_receipt BEFORE INSERT ON ice_commits BEGIN SELECT "
                           "RAISE(ABORT,'receipt failure'); END",
                           nullptr, nullptr, nullptr) == SQLITE_OK,
              "create trigger");
        check(!stale_store.UpdateTableMetadataLocation("db", "t", "candidate", second->metadata_location,
                                                       second->metadata_location),
              "receipt fault ignored");
        check(unwrap(restarted.GetTableMetadataLocation("db", "t")) == second->metadata_location,
              "failed receipt left published head");
        check(sqlite3_exec(fault, "DROP TRIGGER reject_receipt", nullptr, nullptr, nullptr) == SQLITE_OK,
              "drop trigger");
        sqlite3_close(fault);
        // Two independent SQLite connections, same expected head: exactly one wins.
        CommitContext a{"a", "a-payload", "stable-table", "db", "t"};
        CommitContext b{"b", "b-payload", "stable-table", "db", "t"};
        SqliteStore sa(database, "local", a), sb(database, "local", b);
        ok(sa.Initialize());
        ok(sb.Initialize());
        prepare(sa, a);
        prepare(sb, b);
        int64_t ra = -1, rb = -1;
        std::thread ta([&] {
            ra = unwrap(sa.UpdateTableMetadataLocation("db", "t", "head-a", second->metadata_location,
                                                       second->metadata_location));
        });
        std::thread tb([&] {
            rb = unwrap(sb.UpdateTableMetadataLocation("db", "t", "head-b", second->metadata_location,
                                                       second->metadata_location));
        });
        ta.join();
        tb.join();
        check(ra + rb == 1, "concurrent CAS did not select one winner");
        check(unwrap(restarted.receipt(a)).has_value() != unwrap(restarted.receipt(b)).has_value(),
              "winner receipt not atomic");
        const std::string current_head = ra ? "head-a" : "head-b";
        CommitContext overwrite{"overwrite-race", "overwrite-payload", "stable-table", "db", "t",
                                {}, second->metadata_location};
        SqliteStore overwrite_store(database, "local", overwrite);
        ok(overwrite_store.Initialize());
        prepare(overwrite_store, overwrite);
        // The native catalog has loaded the new head after TM validated the old one.
        const auto overwritten = overwrite_store.UpdateTableMetadataLocation(
            "db", "t", "overwrite-head", current_head, current_head);
        check(!overwritten && overwritten.error().kind == iceberg::ErrorKind::kCommitFailed,
              "overwrite accepted a different head after validation");
        check(*unwrap(restarted.GetTableMetadataLocation("db", "t")) == current_head &&
                  !unwrap(restarted.receipt(overwrite)),
              "rejected overwrite published a head or receipt");
        CommitContext wrong{"wrong", "wrong-payload", "recreated-table", "db", "t"};
        SqliteStore wrong_store(database, "local", wrong);
        ok(wrong_store.Initialize());
        prepare(wrong_store, wrong);
        check(unwrap(wrong_store.UpdateTableMetadataLocation("db", "t", "wrong", "",
                                                             ra ? "head-a" : "head-b")) == 0,
              "table identity fence missing");
        check(!restarted.InsertTable("db", "unowned", "metadata"), "unbound commit accepted");
        check(unwrap(restarted.begin_read_transaction("reader", "db", "t")) == first->metadata_location,
              "fixed read silently refreshed");
        check(unwrap(restarted.is_pinned(first->metadata_location)), "read pin lost after restart");
        check(sqlite3_open(database.c_str(), &fault) == SQLITE_OK, "open transaction fault database");
        check(sqlite3_exec(fault,
            "CREATE TRIGGER reject_read_begin BEFORE INSERT ON ice_read_transactions "
            "BEGIN SELECT RAISE(ABORT,'read begin failure'); END", nullptr, nullptr, nullptr) == SQLITE_OK,
            "create read begin trigger");
        check(!restarted.begin_read_transaction("failed-begin", "db", "t", 1), "transaction creation fault accepted");
        check(sqlite3_exec(fault, "DROP TRIGGER reject_read_begin", nullptr, nullptr, nullptr) == SQLITE_OK,
              "drop read begin trigger");
        check(unwrap(restarted.begin_read_transaction("reader-2", "db", "t", 1)) == first->metadata_location,
              "independent transaction did not fix requested revision");
        check(!restarted.finish_read_transaction("reader", "db", "other", true),
              "transaction committed against a different table");
        ok(restarted.finish_read_transaction("reader", "db", "t", true));
        check(scalar(database,"SELECT count(*) FROM ice_reads WHERE read_id IN "
            "(SELECT pin_id FROM ice_read_transactions WHERE transaction_id='reader')")==0,
            "finished read retained its pin row");
        ok(restarted.finish_read_transaction("reader", "db", "t", true));
        check(unwrap(restarted.is_pinned(first->metadata_location)), "commit released another transaction's protection");
        check(sqlite3_exec(fault,
            "CREATE TRIGGER reject_read_end BEFORE UPDATE ON ice_read_transactions "
            "BEGIN SELECT RAISE(ABORT,'read end failure'); END", nullptr, nullptr, nullptr) == SQLITE_OK,
            "create read end trigger");
        check(!restarted.finish_read_transaction("reader-2", "db", "t", false), "transaction finish fault accepted");
        check(unwrap(restarted.begin_read_transaction("reader-2", "db", "t", 1)) == first->metadata_location &&
              unwrap(restarted.is_pinned(first->metadata_location)), "failed finish lost active transaction protection");
        check(sqlite3_exec(fault, "DROP TRIGGER reject_read_end", nullptr, nullptr, nullptr) == SQLITE_OK,
              "drop read end trigger");
        sqlite3_close(fault);
        ok(restarted.finish_read_transaction("reader-2", "db", "t", false));
        ok(restarted.finish_read_transaction("reader-2", "db", "t", false));
        check(!unwrap(restarted.is_pinned(first->metadata_location)), "finished transactions retained protection");
        check(!restarted.finish_read_transaction("reader-2", "db", "t", true), "abort changed into commit");
        check(!restarted.begin_read_transaction("reader", "db", "t"), "finished transaction identity reused");
        // Compact an old-format released pin, preserving active holds and all
        // terminal transaction tombstones. The replay path must work without a pin.
        check(sqlite3_open(database.c_str(),&fault)==SQLITE_OK,"open pin migration fixture");
        check(sqlite3_exec(fault,"INSERT INTO ice_reads SELECT catalog,pin_id,ns,name,'legacy-metadata',1 "
            "FROM ice_read_transactions WHERE transaction_id='reader'",nullptr,nullptr,nullptr)==SQLITE_OK,
            "insert legacy released pin");
        sqlite3_close(fault);
        (void)unwrap(restarted.begin_read_transaction("still-active","db","t",1));
        ok(restarted.compact_finished_read_pins());
        check(scalar(database,"SELECT count(*) FROM ice_reads WHERE metadata='legacy-metadata'")==0,
            "old released pin not compacted");
        check(unwrap(restarted.is_pinned(first->metadata_location)),"compaction released an active read");
        ok(restarted.finish_read_transaction("reader","db","t",true));
        check(!restarted.begin_read_transaction("reader","db","t"),"compaction lost terminal identity fence");
        ok(restarted.finish_read_transaction("still-active","db","t",false));
        check(!restarted.finish_read_transaction("not-acquired","db","t",false),"legacy Abort accepted unknown identity");
        ok(restarted.finish_read_transaction("not-acquired","db","t",false,true));
        ok(restarted.finish_read_transaction("not-acquired","db","t",false,true));
        check(!restarted.begin_read_transaction("not-acquired","db","t"),"late Begin bypassed acquisition cancellation");
        check(!restarted.finish_read_transaction("not-acquired","db","other",false,true),"cancellation rebound to another table");
        check(!unwrap(restarted.is_pinned(first->metadata_location)),"cancel-before-begin created a pin");
        CommitContext cancelled{"cancelled", "cancelled-payload", "stable-table", "db", "t"};
        ok(restarted.begin_write(cancelled));
        ok(restarted.abort_write(cancelled));
        check(!restarted.seal_write(cancelled, "files"), "aborted write sealed");
        check(!restarted.mark_committing(cancelled), "aborted write committed");
        check(!restarted.abort_write(stale), "unresolved commit aborted");
        check(unwrap(restarted.write_state(create)) == "committed", "commit state not atomic");
        check(!restarted.begin_write(mismatch), "begin ignored payload mismatch");
        auto run_worker = [&](const char *mode) {
            std::string executable = fs::absolute(argv[0]).string(), db_path = database.string();
            std::string head = *unwrap(restarted.GetTableMetadataLocation("db", "t"));
            char *child_args[] = {executable.data(), const_cast<char *>(mode), db_path.data(), head.data(),
                                  nullptr};
            pid_t pid = 0;
            check(posix_spawn(&pid, executable.c_str(), nullptr, nullptr, child_args, environ) == 0,
                  "spawn test worker");
            int status = 0;
            check(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 73,
                  "test worker did not exit at boundary");
        };
        run_worker("--crash-open-transaction");
        check(unwrap(restarted.GetNamespaceProperties("crash")).empty(), "crashed transaction survived");
        run_worker("--lose-success-response");
        CommitContext process{"process", "process-payload", "stable-table", "db", "t"};
        check(unwrap(restarted.receipt(process))->metadata_location == "process-head",
              "lost response not confirmable");
        check(unwrap(restarted.write_state(process)) == "committed", "process success not durable");
        CommitContext later{"later", "later-payload", "stable-table", "db", "t"};
        SqliteStore later_store(database, "local", later);
        ok(later_store.Initialize());
        prepare(later_store, later);
        check(unwrap(later_store.UpdateTableMetadataLocation("db", "t", "later-head", "process-head",
                                                             "process-head")) == 1,
              "later commit failed");
        check(unwrap(restarted.receipt(process))->metadata_location == "process-head",
              "later head hid committed outcome");
        CommitContext owner{"gc-owner","owner-payload","stable-table","db","t"};
        SqliteStore owner_store(database,"local",owner);ok(owner_store.Initialize());
        std::vector<std::string> candidates{"owned-data"};
        for (int i = 0; i < 32; ++i) candidates.push_back("owned-data-" + std::to_string(100 + i));
        ok(owner_store.begin_write(owner));
        for (const auto &path : candidates) {
            ok(owner_store.reserve_object(owner,path));
            ok(owner_store.acknowledge_object(owner,path,3,std::string(64,'a')));
        }
        ok(owner_store.seal_write(owner,"selected"));ok(owner_store.mark_committing(owner));
        check(unwrap(owner_store.UpdateTableMetadataLocation("db","t","owner-head","later-head","later-head"))==1,"owner publication");
        ok(owner_store.save_commit_result(owner,"original-result"));
        check(*unwrap(owner_store.commit_result(owner))=="original-result","durable response missing");
        (void)unwrap(owner_store.begin_read_transaction("old-read","db","t"));
        CommitContext maintenance{"expire","LEMO_EXPIRE 1 1 2","stable-table","db","t"};
        SqliteStore gc(database,"local",maintenance);ok(gc.Initialize());
        ok(gc.enqueue_maintenance(maintenance,"owner-head"));ok(gc.seal_write(maintenance,"maintenance expiration"));
        ok(gc.mark_committing(maintenance));
        check(!gc.UpdateTableMetadataLocation("db","t","maint-head","owner-head","owner-head"),"unsealed GC publication accepted");
        check(*unwrap(gc.GetTableMetadataLocation("db","t"))=="owner-head","failed publication changed head");
        ok(gc.seal_gc_generation(maintenance,"maint-head",candidates,{"owner-head"}));
        check(unwrap(gc.UpdateTableMetadataLocation("db","t","maint-head","owner-head","owner-head"))==1,"maintenance publication");
        check(unwrap(gc.begin_read_transaction("old-read","db","t"))=="owner-head","active reader lost retired version");
        const auto old_revision=unwrap(gc.revision_of("db","t","owner-head"));
        check(!gc.begin_read_transaction("new-old-read","db","t",old_revision),"expired revision acquired new pin");
        CommitContext newcomer{"newcomer","new-payload","stable-table","db","t"};
        check(!gc.begin_write(newcomer,"owner-head"),"new write acquired expired base");
        ok(gc.finish_read_transaction("old-read","db","t",true));
        const auto first_page=unwrap(gc.gc_objects("expire"));
        check(first_page.size()==32 && first_page.front().path==candidates.front() &&
              first_page.back().path==candidates[31],"GC first page was not bounded and ordered");
        ok(gc.checkpoint_gc("expire",first_page.back().path));
        SqliteStore resumed_gc(database,"local");ok(resumed_gc.Initialize());
        const auto last_page=unwrap(resumed_gc.gc_objects("expire"));
        check(last_page.size()==1 && last_page.front().path==candidates.back(),"GC cursor was lost across reopen");
        ok(resumed_gc.checkpoint_gc("expire",last_page.back().path));
        const auto wrapped=unwrap(gc.gc_objects("expire"));
        check(wrapped.size()==32 && wrapped.front().path==candidates.front(),"GC did not revisit skipped candidates");
        ok(gc.maintenance_error("expire","ownership validation pending",true));
        check(unwrap(gc.maintenance_jobs(false)).back().state=="published" &&
            unwrap(gc.maintenance_jobs(false)).back().error=="ownership validation pending","published cleanup lost diagnostic/state");
        check(unwrap(gc.write_state(maintenance))=="committed","cleanup error aborted a published operation");
        ok(gc.fence_gc("expire","owned-data"));ok(gc.begin_write(newcomer));
        check(!gc.reserve_object(newcomer,"owned-data"),"fenced URI resurrected");
        for (const auto &path : candidates) ok(gc.finish_gc_object("expire",path));
        ok(gc.checkpoint_gc("expire",candidates.back()));
        check(unwrap(gc.maintenance_jobs(false)).back().state=="done","maintenance completion missing");
        check(*unwrap(gc.commit_result(owner))=="original-result","GC lost immutable response");
        CommitContext attempt{"attempt-write","attempt-payload","stable-table","db","t"};
        SqliteStore attempts(database,"local",attempt);ok(attempts.Initialize());
        ok(attempts.begin_write(attempt,"maint-head"));
        const std::string digest(64,'a');
        check(!attempts.record_attempt(attempt,"winner","worker",4,digest),"unregistered close accepted");
        ok(attempts.record_attempt(attempt,"winner","worker",-1,""));
        ok(attempts.record_attempt(attempt,"loser","worker-a",-1,""));
        ok(attempts.record_attempt(attempt,"late","worker-b",-1,""));
        ok(attempts.record_attempt(attempt,"unknown","worker-c",-1,""));
        check(!attempts.record_attempt(attempt,"winner","other",-1,""),"Attempt moved to another Worker");
        check(!attempts.seal_write(attempt,"winner",{"winner"}),"unclosed winner accepted");
        ok(attempts.record_attempt(attempt,"winner","other",-1,"","worker"));
        check(!attempts.record_attempt(attempt,"winner","worker",4,digest),"rejected Worker closed transferred Attempt");
        ok(attempts.record_attempt(attempt,"winner","other",4,digest));
        ok(attempts.record_attempt(attempt,"loser","worker-a",5,digest));
        check(unwrap(attempts.pending_aborted_objects()).empty(),"unsealed Attempt became reclaimable");
        ok(attempts.seal_write(attempt,"winner",{"winner"}));
        check(!attempts.record_attempt(attempt,"new","worker",-1,""),"dispatch accepted after selection");
        SqliteStore resumed_attempts(database,"local",attempt);ok(resumed_attempts.Initialize());
        check(unwrap(resumed_attempts.pending_aborted_objects()).at(0).object.path=="loser",
              "loser disposition did not survive reopening");
        ok(resumed_attempts.record_attempt(attempt,"late","worker-b",6,digest));
        const auto disposable = unwrap(resumed_attempts.pending_aborted_objects());
        check(disposable.size()==2 && disposable[0].object.path=="loser" && disposable[1].object.path=="late",
              "late close, winning file or unknown file crossed the cleanup fence");
        ok(resumed_attempts.record_aborted_object_cleanup("loser",true));
        ok(resumed_attempts.record_attempt(attempt,"loser","worker-a",5,digest));
        check(unwrap(resumed_attempts.pending_aborted_objects()).size()==1,"close replay reset completed cleanup");
        const CommitContext single{"single-native-attempt","test single upload","owner","default","owner"};
        SqliteStore single_store(database,"local",single);
        ok(single_store.Initialize());
        ok(single_store.begin_write(single));
        ok(single_store.record_attempt(single,"single-file","worker",-1,""));
        const SqliteStore::Object single_file{"single-file",4,digest};
        check(unwrap(single_store.reserve_partition_uploads("single-file","worker",{single_file})),
              "single-file upload was not registered");
        check(!single_store.close_single_file_attempt(single,single_file,"worker"),"close accepted without native inode");
        check(unwrap(single_store.bind_partition_upload_inode("single-file","worker","single-file","18400")),
              "single-file upload inode not bound");
        check(!single_store.close_single_file_attempt(single,{"single-file",5,digest},"worker"),
              "close accepted changed native upload");
        ok(single_store.close_single_file_attempt(single,single_file,"worker"));
        ok(single_store.close_single_file_attempt(single,single_file,"worker"));
        const CommitContext multi{"partition-attempt","test partition inventory","owner","default","owner"};
        SqliteStore multi_store(database,"local",multi);
        ok(multi_store.Initialize());
        ok(multi_store.begin_write(multi));
        ok(multi_store.record_attempt(multi,"part-winner-0","worker-a",-1,""));
        ok(multi_store.record_attempt(multi,"part-loser-0","worker-b",-1,""));
        const std::vector<SqliteStore::Object> winner_files{{"part-winner-0",5,digest},{"part-winner-1",7,digest}};
        const std::vector<SqliteStore::Object> loser_files{{"part-loser-0",5,digest},{"part-loser-1",7,digest}};
        check(!multi_store.reserve_partition_uploads("part-winner-0","wrong",winner_files),
              "foreign Worker registered an upload");
        check(unwrap(multi_store.reserve_partition_uploads("part-winner-0","worker-a",winner_files)),
              "winner upload inventory not registered");
        check(unwrap(multi_store.reserve_partition_uploads("part-loser-0","worker-b",loser_files)),
              "loser upload inventory not registered");
        check(!multi_store.reserve_partition_uploads("part-loser-0","worker-b",{{"part-loser-0",5,digest}}),
              "upload inventory replay changed its cardinality");
        check(!multi_store.record_attempt(multi,"part-loser-0","new",-1,"","worker-b"),
              "registered uploads allowed Busy transfer");
        check(!multi_store.bind_partition_upload_inode("part-loser-0","wrong","part-loser-0","16385"),
              "foreign Worker bound an upload inode");
        check(unwrap(multi_store.bind_partition_upload_inode("part-loser-0","worker-b","part-loser-0","16385")),
              "upload inode binding failed");
        check(unwrap(multi_store.bind_partition_upload_inode("part-loser-0","worker-b","part-loser-0","16385")),
              "upload inode binding was not replayable");
        check(!multi_store.bind_partition_upload_inode("part-loser-0","worker-b","part-loser-0","16386"),
              "upload inode changed on replay");
        check(unwrap(multi_store.pending_partition_uploads()).empty(),"active upload was eligible for recovery");
        check(!multi_store.close_partition_attempt(multi,"part-winner-0","wrong",winner_files),"foreign Worker closed inventory");
        ok(multi_store.close_partition_attempt(multi,"part-winner-0","worker-a",winner_files));
        check(!multi_store.validate_partition_attempt(multi,"part-winner-0",1),"subset matched complete inventory");
        ok(multi_store.validate_partition_attempt(multi,"part-winner-0",2));
        ok(multi_store.seal_write(multi,"partition selection",{"part-winner-0","part-winner-1"}));
        SqliteStore resumed_multi(database,"local",multi);
        ok(resumed_multi.Initialize());
        const auto recoverable=unwrap(resumed_multi.pending_partition_uploads());
        check(recoverable.size()==2 && recoverable.front().object.path=="part-loser-0" &&
              recoverable.front().inode=="16385" && recoverable.back().inode.empty(),
              "only discarded uploads must survive in the recovery queue");
        ok(resumed_multi.progress_partition_upload("part-loser-0",{},false));
        ok(resumed_multi.progress_partition_upload("part-loser-0","100:123",false));
        ok(resumed_multi.progress_partition_upload("part-loser-0",{},false));
        check(!resumed_multi.progress_partition_upload("part-loser-0","100:456",true),
              "verified inode identity changed on retry");
        ok(resumed_multi.close_partition_attempt(multi,"part-loser-0","worker-b",loser_files));
        const auto multi_disposable=unwrap(resumed_multi.pending_aborted_objects());
        check(std::count_if(multi_disposable.begin(),multi_disposable.end(),[](const auto &entry){
            return entry.object.path.rfind("part-loser-",0)==0;
        })==2,"late multi-file loser was not queued");

        for (int index = 0; index < 17; ++index) {
            const auto table = "rewrite-probe-" + std::to_string(index);
            const CommitContext ctx{table,"test probe",table,"default",table};
            SqliteStore producer(database,"rewrite-probes",ctx);
            ok(producer.Initialize());
            prepare(producer,ctx);
            ok(producer.InsertTable(ctx.ns,ctx.table,table + "-head"));
        }
        SqliteStore probe_store(database,"rewrite-probes");
        ok(probe_store.Initialize());
        const auto first_probes = unwrap(probe_store.rewrite_probes());
        check(first_probes.size()==16 && first_probes.back().table=="rewrite-probe-15",
              "unexpected first manifest probe batch");
        for (const auto &probe : first_probes)
            ok(probe_store.retry_rewrite_probe(probe));
        SqliteStore resumed_probes(database,"rewrite-probes");
        ok(resumed_probes.Initialize());
        const auto next_probes = unwrap(resumed_probes.rewrite_probes());
        check(next_probes.front().table=="rewrite-probe-16",
              "failed manifest probes starved later tables after restart");
        const auto pending = unwrap(resumed_probes.data_rewrite_checks("default", "rewrite-probe-15", 1));
        check(pending.size() == 1 && pending.front().table == "rewrite-probe-16" &&
              pending.front().base == "rewrite-probe-16-head", "data rewrite check was not persisted");

        ok(resumed_probes.finish_rewrite_probe(next_probes.front(),false));
        const CommitContext fresh{"fresh-probe","test probe","rewrite-probe-16","default","rewrite-probe-16"};
        SqliteStore fresh_writer(database,"rewrite-probes",fresh);
        ok(fresh_writer.Initialize());
        prepare(fresh_writer,fresh);
        check(unwrap(fresh_writer.UpdateTableMetadataLocation(fresh.ns,fresh.table,"fresh-head",
                  "rewrite-probe-16-head","rewrite-probe-16-head"))==1,"fresh probe publication failed");
        check(unwrap(resumed_probes.rewrite_probes()).front().table=="rewrite-probe-0",
              "fresh work jumped ahead of an older retry");
        ok(resumed_probes.finish_data_rewrite_check(pending.front()));
        const auto updated = unwrap(resumed_probes.data_rewrite_checks("default", "rewrite-probe-15", 1));
        check(updated.size() == 1 && updated.front().base == "fresh-head",
              "acknowledging an older check removed a concurrent publication");
        ok(resumed_probes.finish_data_rewrite_check(updated.front()));
        const auto remaining = unwrap(resumed_probes.data_rewrite_checks("default", "rewrite-probe-15", 1));
        check(remaining.size() == 1 && remaining.front().table == "rewrite-probe-2",
              "acknowledging the exact version did not dequeue the table");

        fs::remove_all(root);
        std::cout << "SqlCatalog create/load/property update; atomic CAS/receipt, rollback, concurrency and "
                     "restart passed\n";
        return 0;
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
