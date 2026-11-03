#include "sqlite_store.hpp"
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
using namespace cspark::metadata;
namespace fs = std::filesystem;
void check(bool value, const char *message) {
    if (!value)
        throw std::runtime_error(message);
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
void prepare(SqliteStore &store, const CommitContext &ctx) {
    ok(store.begin_write(ctx));
    ok(store.seal_write(ctx, "selected-output-v1"));
    ok(store.mark_committing(ctx));
}
// Metadata-only FileIO for this integration test. Append/scan need real format IO;
// this test deliberately exercises upstream SqlCatalog without a fake Catalog.
class MetadataIO final : public FileIO {
  public:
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
        fs::path root = fs::temp_directory_path() / ("cspark-iceberg-store-" + std::to_string(getpid()));
        fs::create_directories(root);
        auto database = root / "catalog.db";
        CommitContext create{"create", "create-payload", "stable-table", "db", "t"};
        auto store = std::make_shared<SqliteStore>(database, "local", create);
        ok(store->Initialize());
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
        CommitContext update{"update", "update-payload", "stable-table", "db", "t"};
        auto writer = std::make_shared<SqliteStore>(database, "local", update);
        auto writable = unwrap(sql::SqlCatalog::Make(config, io, writer));
        prepare(*writer, update);
        check(unwrap(writer->begin_read_transaction("reader", "db", "t")) == first->metadata_location,
              "read pin mismatch");
        auto loaded = unwrap(writable->LoadTable(id));
        auto properties = unwrap(loaded->NewUpdateProperties());
        properties->Set("cspark.test", "yes");
        ok(properties->Commit());
        auto second = unwrap(writer->receipt(update));
        check(second.has_value() && second->metadata_location != first->metadata_location,
              "pointer not advanced");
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
        fs::remove_all(root);
        std::cout << "SqlCatalog create/load/property update; atomic CAS/receipt, rollback, concurrency and "
                     "restart passed\n";
        return 0;
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
