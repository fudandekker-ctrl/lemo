#include "catalog_sqlite_fixture.hpp"
#include "../../../../tests/schema_fixture.hpp"
#include "obsolete_receipt_fixture.hpp"
#include "lemo/catalog/catalog.hpp"
#include <atomic>
#include <cerrno>
#include <chrono>
#include <future>
#include <functional>
#include <iostream>
#include <thread>
#include <system_error>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
extern char **environ;
using namespace lemo;
namespace fs = std::filesystem;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
static void await_race_peer(std::atomic<int> &ready) {
    ++ready;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (ready.load() < 2) {
        if (std::chrono::steady_clock::now() >= deadline)
            throw std::runtime_error("catalog race peer did not enter before deadline");
        std::this_thread::yield();
    }
}
void conflict(const std::function<void()> &action) {
    try { action(); } catch (const CatalogConflict &) { return; }
    throw std::runtime_error("expected catalog conflict");
}
void publication_receipt_contract(const fs::path &path) {
    CatalogStore store(path);
    CatalogCommit request{"receipt-write", "receipt-table", "receipts", 0, "s3://receipt/metadata", raw_schema()};
    store.begin_write(request);
    store.reserve_files(request.request_id, {request.metadata_uri, "s3://receipt/new", "s3://receipt/late"});
    const PublishedFile first{request.metadata_uri, 10, std::string(64,'a')};
    store.record_published_file(request.request_id, first);
    for (const auto &digest : {std::string{}, std::string(63,'a'), std::string(64,'g'), std::string(64,'A')}) {
        bool rejected=false;
        try {store.record_published_file(request.request_id, {"s3://receipt/new", 20, digest});}
        catch(const std::runtime_error &error) {rejected=std::string(error.what()).find("SHA-256")!=std::string::npos;}
        check(rejected && store.published_files(request.request_id).size()==1, "invalid receipt mutated publication evidence");
    }
    const PublishedFile complete{"s3://receipt/new",20,std::string(64,'b')};
    store.record_published_file(request.request_id, complete);
    store.record_published_file(request.request_id, complete);
    store.abort_write(request.request_id);
    CatalogStore reopened(path);
    reopened.record_published_file(request.request_id, first);
    reopened.record_published_file(request.request_id, complete);
    check(reopened.published_files(request.request_id).size()==2, "receipt restart/replay lost evidence");
    conflict([&]{reopened.record_published_file(request.request_id, {"s3://receipt/late",30,std::string(64,'c')});});
    conflict([&]{reopened.record_published_file("wrong-owner", first);});
    conflict([&]{reopened.record_published_file(request.request_id, {first.uri,first.bytes+1,first.sha256});});
    conflict([&]{reopened.record_published_file(request.request_id, {first.uri,first.bytes,std::string(64,'d')});});
    CatalogCommit committed{"receipt-committed", "committed-table", "committed_receipts", 0,
        "s3://receipt/committed", raw_schema()};
    reopened.begin_write(committed);reopened.reserve_files(committed.request_id,{committed.metadata_uri});
    const PublishedFile receipt{committed.metadata_uri,13,std::string(64,'e')};
    reopened.record_published_file(committed.request_id,receipt);
    reopened.seal_references(committed.request_id,{committed.metadata_uri});reopened.commit(committed);
    CatalogStore restarted(path);restarted.record_published_file(committed.request_id,receipt);
    check(restarted.commit(committed).revision==1 && restarted.load(committed.name).metadata_uri==committed.metadata_uri,
        "committed receipt replay changed historical snapshot");
}
static CatalogCommit initial_commit() {
    return {"create-1", "table-stable-id", "orders'quoted", 0, "s3://warehouse/table/metadata/1.json",
        {{31, "key", {}, false}, {44, "price", {LogicalTypeId::Decimal, 18, 2}, true}}};
}
namespace {
std::string catalog_test_program;
class Catalog : public lemo::test::CatalogSqliteFixture {};
}

TEST_F(Catalog, ChecksummedReceiptReplay) {
    publication_receipt_contract(root / "receipt-migration.sqlite");
}

TEST_F(Catalog, FreshReceiptSchemaRequiresDigestWithoutDefault) {
    CatalogStore store(database);
    EXPECT_EQ(test::receipt_fixture_scalar(database,
        "SELECT count(*) FROM pragma_table_info('published_files') WHERE name='sha256' AND \"notnull\"=1 AND dflt_value IS NULL"),"1");
    EXPECT_THROW(sql("INSERT INTO published_files(uri,bytes) VALUES('s3://receipt/absent',0)"),std::runtime_error);
    EXPECT_EQ(test::receipt_fixture_scalar(database,"SELECT count(*) FROM published_files"),"0");
}

TEST_F(Catalog, MissingDigestColumnIsRejectedWithoutMigration) {
    CatalogStore original(database);
    test::seed_obsolete_receipt(database, {"s3://receipt/old",17},true);
    const auto before=test::receipt_fixture_scalar(database,"SELECT sql FROM sqlite_schema WHERE name='published_files'");
    try { CatalogStore rejected(database); FAIL() << "obsolete schema accepted"; }
    catch(const std::runtime_error &error) { EXPECT_NE(std::string(error.what()).find("missing SHA-256 column"),std::string::npos); }
    EXPECT_EQ(test::receipt_fixture_scalar(database,"SELECT sql FROM sqlite_schema WHERE name='published_files'"),before);
    EXPECT_EQ(test::receipt_fixture_scalar(database,"SELECT count(*) FROM pragma_table_info('published_files') WHERE name='sha256'"),"0");
    EXPECT_EQ(test::receipt_fixture_scalar(database,"SELECT bytes FROM published_files WHERE uri='s3://receipt/old'"),"17");
}
TEST_F(Catalog, EmbeddedNullDigestCannotBeReadOrReplayed) {
    CatalogStore store(database);
    CatalogCommit request{"receipt", "table", "orders", 0, "s3://receipt/old", raw_schema()};
    store.begin_write(request);store.reserve_files(request.request_id,{request.metadata_uri});
    const PublishedFile valid{request.metadata_uri,17,std::string(64,'a')};
    store.record_published_file(request.request_id,valid);
    sql("UPDATE published_files SET sha256='"+valid.sha256+"' || char(0) || 'tail'");
    const auto before=test::receipt_fixture_scalar(database,"SELECT hex(sha256) FROM published_files");
    EXPECT_THROW(store.published_files(request.request_id),std::runtime_error);
    EXPECT_THROW(store.record_published_file(request.request_id,valid),std::runtime_error);
    EXPECT_EQ(test::receipt_fixture_scalar(database,"SELECT hex(sha256) FROM published_files"),before);
    EXPECT_EQ(store.write_state(request.request_id),WriteState::Prepared);
}

TEST_F(Catalog, EmptyDigestCannotBeReadOrReplayedInAnyWriteState) {
    for (const auto state : {WriteState::Prepared,WriteState::Committed,WriteState::Aborted}) {
        const auto path=root/(std::to_string(static_cast<int>(state))+".sqlite");
        CatalogStore store(path);
        CatalogCommit request{"obsolete", "table", "orders", 0, "s3://receipt/old", raw_schema()};
        store.begin_write(request);store.reserve_files(request.request_id,{request.metadata_uri});
        if(state==WriteState::Committed)store.commit(request);
        if(state==WriteState::Aborted)store.abort_write(request.request_id);
        test::seed_obsolete_receipt(path,{request.metadata_uri,17});
        CatalogStore reopened(path);
        for(const auto &action:std::vector<std::function<void()>>{
                [&]{reopened.published_files(request.request_id);},
                [&]{reopened.record_published_file(request.request_id,{request.metadata_uri,17});},
                [&]{reopened.record_published_file(request.request_id,{request.metadata_uri,17,std::string(64,'a')});}}) {
            EXPECT_THROW(action(),std::runtime_error);
            EXPECT_EQ(reopened.write_state(request.request_id),state);
            EXPECT_EQ(test::receipt_fixture_scalar(path,"SELECT bytes || ':' || length(sha256) FROM published_files"),"17:0");
        }
    }
}

TEST_F(Catalog, DurableRevisionHistoryAndFreshProcess) {
    try {
        const auto path = root / "catalog.sqlite";
        CatalogStore store(path);
        CatalogCommit uuid{"uuid-create", "uuid-table", "uuid_values", 0, "s3://warehouse/uuid/1.json",
            {{1,"value",{LogicalTypeId::Uuid},true}}};
        check(store.commit(uuid).schema==uuid.schema && CatalogStore(path).load("uuid_values").schema==uuid.schema,
            "UUID Catalog persistence lost type");
        CatalogCommit blob{"blob-create", "blob-table", "blob_values", 0, "s3://warehouse/blob/1.json",
            {{1,"value",{LogicalTypeId::Blob},true}}};
        check(store.commit(blob).schema==blob.schema && CatalogStore(path).load("blob_values").schema==blob.schema,
            "BLOB Catalog persistence lost type");
        CatalogCommit timestamp{"timestamp-create", "timestamp-table", "timestamp_values", 0, "s3://warehouse/timestamp/1.json",
            {{1,"value",{LogicalTypeId::Timestamp},true}}};
        check(store.commit(timestamp).schema==timestamp.schema && CatalogStore(path).load("timestamp_values").schema==timestamp.schema,
            "TIMESTAMP Catalog persistence lost type");
        CatalogCommit time{"time-create", "time-table", "time_values", 0, "s3://warehouse/time/1.json",
            {{1,"value",{LogicalTypeId::Time},true}}};
        check(store.commit(time).schema==time.schema && CatalogStore(path).load("time_values").schema==time.schema,
            "TIME Catalog persistence lost type");
        CatalogCommit timestamptz{"timestamptz-create", "timestamptz-table", "timestamptz_values", 0, "s3://warehouse/timestamptz/1.json",
            {{1,"value",{LogicalTypeId::TimestampTz},true}}};
        check(store.commit(timestamptz).schema==timestamptz.schema && CatalogStore(path).load("timestamptz_values").schema==timestamptz.schema,
            "TIMESTAMPTZ Catalog persistence lost type");
        for(auto kind:{LogicalTypeId::TinyInt,LogicalTypeId::UTinyInt,LogicalTypeId::USmallInt,LogicalTypeId::UInteger,LogicalTypeId::UBigInt}){
            const auto name=type_sql({kind});CatalogCommit integer{"create-"+name,"table-"+name,name,0,"s3://warehouse/integer/1.json",{{1,"value",{kind},true}}};
            check(store.commit(integer).schema==integer.schema && CatalogStore(path).load(name).schema==integer.schema,"integer Catalog persistence lost type");
        }
        const auto first = initial_commit();
        CatalogCommit hdfs{"hdfs-create", "hdfs-table", "hdfs_orders", 0,
            "hdfs://warehouse/metadata/1.json", raw_schema()};
        check(store.commit(hdfs).metadata_uri == hdfs.metadata_uri, "HDFS Catalog identity lost");
        store.backfill_references(hdfs.table_id, 1, hdfs.metadata_uri,
            {hdfs.metadata_uri, "hdfs://warehouse/data/part.parquet"});
        const auto hdfs_index = store.snapshot_reference_index(hdfs.table_id, 1);
        check(hdfs_index && hdfs_index->roots ==
            std::vector<std::string>({"hdfs://warehouse/data/part.parquet", hdfs.metadata_uri}) &&
            hdfs_index->groups.empty(), "HDFS reference index lost");
        auto invalid_hdfs = hdfs; invalid_hdfs.request_id = "bad-hdfs";
        invalid_hdfs.expected_revision = 1; invalid_hdfs.metadata_uri = "hdfs://warehouse/a/../b";
        bool rejected_hdfs = false;
        try { store.commit(invalid_hdfs); } catch (const std::exception &) { rejected_hdfs = true; }
        check(rejected_hdfs && !store.committed("bad-hdfs") && store.load("hdfs_orders").revision == 1,
            "invalid HDFS commit mutated Catalog");
        const auto pinned = store.commit(first);
        check(pinned.revision == 1 && pinned.schema == first.schema, "create lost schema");
        check(store.commit(first).revision == 1, "retry changed revision");
        auto changed = first; changed.metadata_uri += "changed";
        conflict([&] { store.commit(changed); });
        changed = first; changed.request_id = "duplicate-name"; changed.table_id = "other";
        conflict([&] { store.commit(changed); });
        changed = first; changed.request_id = "duplicate-id"; changed.name = "other";
        conflict([&] { store.commit(changed); });
        check(!store.committed("missing"), "unknown commit reported success");
        CatalogCommit early_abort = first;
        early_abort.request_id = "abort-before-begin";
        early_abort.table_id = "aborted-table-id";
        early_abort.name = "aborted_table";
        early_abort.metadata_uri = "s3://warehouse/aborted/metadata/1.json";
        check(store.abort_write(early_abort) == WriteState::Aborted &&
            store.begin_write(early_abort) == WriteState::Aborted,
            "abort before begin did not fence a later matching write");
        auto mismatched_abort = early_abort;
        mismatched_abort.metadata_uri += ".other";
        conflict([&] { store.abort_write(mismatched_abort); });
        check(store.write_state(early_abort.request_id) == WriteState::Aborted &&
            store.begin_write(early_abort) == WriteState::Aborted,
            "conflicting abort changed the recorded intent");
        check(store.abort_write(first) == WriteState::Committed &&
            store.load(first.name).revision == pinned.revision,
            "matching abort changed a committed snapshot");
        std::atomic<int> ready{0}, winners{0}, conflicts{0}, errors{0};
        auto writer = [&](int n) {
            try {
                auto request = first; request.request_id = "race-" + std::to_string(n); request.expected_revision = 1;
                request.metadata_uri = "s3://warehouse/table/metadata/race-" + std::to_string(n) + ".json";
                await_race_peer(ready);
                try { store.commit(request); ++winners; } catch (const CatalogConflict &) { ++conflicts; }
            } catch (...) { ++errors; }
        };
        auto a = std::async(std::launch::async, writer, 1);
        auto b = std::async(std::launch::async, writer, 2);
        a.get(); b.get();
        check(winners == 1 && conflicts == 1 && errors == 0, "concurrent writers did not elect one winner");
        check(store.load(first.name).revision == 2, "current pointer incorrect");
        check(store.load(first.name, pinned.revision).metadata_uri == pinned.metadata_uri, "pinned snapshot changed");
        const auto original_receipt = store.committed(first.request_id);
        check(original_receipt && original_receipt->revision == 1, "old commit status lost");
        check(store.commit(first).revision == 1, "old idempotent retry advanced pointer");
        check(store.load(first.name).revision == 2, "retry rolled back current pointer");
        changed = first; changed.request_id = "stale";
        conflict([&] { store.commit(changed); });
        check(!store.committed("stale"), "failed commit left status record");
        changed.expected_revision = 2; changed.request_id = "reuse-uri";
        conflict([&] { store.commit(changed); });
        // A fresh process reads durable state and advances it, then the parent
        // verifies both the new pointer and the original immutable revision.
        auto program = fs::absolute(catalog_test_program).string();
        std::string mode = "--reopen-catalog";
        auto database_path = path.string();
        char *args[] = {program.data(), mode.data(), database_path.data(), nullptr};
        pid_t child = 0;
        const auto spawn_error = posix_spawn(&child, program.c_str(), nullptr, nullptr, args, environ);
        if (spawn_error != 0)
            throw std::system_error(spawn_error, std::generic_category(), "starting fresh catalog process");
        int status = 0;
        pid_t waited;
        do { waited = waitpid(child, &status, 0); } while (waited == -1 && errno == EINTR);
        check(waited == child, "waiting for fresh catalog process failed");
        if (WIFSIGNALED(status))
            throw std::runtime_error("fresh catalog process terminated by signal " + std::to_string(WTERMSIG(status)));
        check(WIFEXITED(status) && WEXITSTATUS(status) == 0, "fresh process failed");
        check(store.load(first.name).schema.size() == 3, "new schema not visible");
        check(store.load(first.name, 1).schema == first.schema, "historical schema overwritten");
        const auto recovered_receipt = store.committed("after-restart");
        check(recovered_receipt && recovered_receipt->revision == 3, "commit recovery lookup failed");
        auto intent = first; intent.request_id = "abort-fence"; intent.expected_revision = 3;
        intent.metadata_uri = "s3://warehouse/table/metadata/uncommitted.json";
        check(store.begin_write(intent) == WriteState::Prepared && store.begin_write(intent) == WriteState::Prepared,
              "begin write not idempotent");
        check(!store.committed(intent.request_id) && store.write_state(intent.request_id) == WriteState::Prepared,
              "prepared write became visible");
        const auto data_uri = "s3://warehouse/table/data/new.parquet";
        store.reserve_files(intent.request_id, {intent.metadata_uri, data_uri});
        store.reserve_files(intent.request_id, {data_uri});
        check(store.owned_files(intent.request_id).size() == 2, "reservation replay duplicated objects");
        auto other = intent; other.request_id = "other-owner"; other.metadata_uri += ".other";
        store.begin_write(other);
        conflict([&] { store.reserve_files(other.request_id, {"s3://aaa/unclaimed", data_uri}); });
        check(store.owned_files(other.request_id).empty(), "conflicting reservation left partial ownership");
        conflict([&] { store.reserve_files(other.request_id, {first.metadata_uri}); });
        auto bypass = other; bypass.request_id = "legacy-bypass"; bypass.metadata_uri = intent.metadata_uri;
        conflict([&] { store.commit(bypass); });
        const auto local_uri = (root / "reserved.parquet").string();
        store.reserve_files(intent.request_id, {local_uri});
        store.reserve_files(intent.request_id, {"file://" + local_uri});
        check(store.owned_files(intent.request_id).size() == 3, "file URI alias duplicated ownership");
        conflict([&] { store.reserve_files(other.request_id, {"file://" + local_uri}); });
        auto different = intent; different.schema[0].nullable = true;
        conflict([&] { store.begin_write(different); });
        conflict([&] { store.commit(different); });
        check(store.abort_write(intent.request_id) == WriteState::Aborted && store.abort_write(intent.request_id) == WriteState::Aborted,
              "abort not idempotent");
        store.reserve_files(intent.request_id, {data_uri});
        conflict([&] { store.reserve_files(intent.request_id, {"s3://warehouse/new-after-abort"}); });
        check(store.begin_write(intent) == WriteState::Aborted, "begin revived aborted write");
        conflict([&] { store.commit(intent); });
        check(store.load(first.name).revision == 3 && !store.committed(intent.request_id), "late commit crossed abort fence");
        check(store.abort_write(first.request_id) == WriteState::Committed && store.begin_write(first) == WriteState::Committed,
              "legacy committed request lost outcome");
        check(!store.write_state("never-started"), "unknown write became prepared");
        bool unknown_rejected = false;
        try { store.abort_write("never-started"); } catch (const std::runtime_error &) { unknown_rejected = true; }
        check(unknown_rejected, "unknown abort falsely confirmed safe cleanup");
        // Separate SQLite connections contend on the same transaction boundary.
        for (int iteration = 0; iteration < 12; ++iteration) {
            auto race = first;
            race.request_id = "commit-abort-" + std::to_string(iteration);
            race.table_id = race.request_id; race.name = race.request_id;
            race.metadata_uri = "s3://warehouse/" + race.request_id + ".json";
            store.begin_write(race);
            std::atomic<int> gate{0}, failures{0};
            bool did_commit = false;
            WriteState abort_result = WriteState::Prepared;
            auto commit_thread = std::async(std::launch::async, [&] {
                await_race_peer(gate);
                try { store.commit(race); did_commit = true; }
                catch (const CatalogConflict &) {} catch (...) { ++failures; }
            });
            auto abort_thread = std::async(std::launch::async, [&] {
                await_race_peer(gate);
                try { abort_result = store.abort_write(race.request_id); } catch (...) { ++failures; }
            });
            commit_thread.get(); abort_thread.get();
            check(failures == 0, "commit/abort race failed unexpectedly");
            const auto state = store.write_state(race.request_id);
            check(state == (did_commit ? WriteState::Committed : WriteState::Aborted) && state == abort_result,
                  "abort and commit both claimed victory");
            check(store.committed(race.request_id).has_value() == did_commit, "write state and commit record diverged");
            if (did_commit) check(store.commit(race).revision == 1, "winning commit replay failed");
            else conflict([&] { store.commit(race); });
        }
        auto owner_a = other, owner_b = other;
        owner_a.request_id = "owner-race-a"; owner_b.request_id = "owner-race-b";
        store.begin_write(owner_a); store.begin_write(owner_b);
        ready = 0; winners = 0; conflicts = 0; errors = 0;
        auto claim = [&](const std::string &id) {
            await_race_peer(ready);
            try { store.reserve_files(id, {"s3://warehouse/shared-race-object"}); ++winners; }
            catch (const CatalogConflict &) { ++conflicts; } catch (...) { ++errors; }
        };
        auto owner_first = std::async(std::launch::async, claim, owner_a.request_id);
        auto owner_second = std::async(std::launch::async, claim, owner_b.request_id);
        owner_first.get(); owner_second.get();
        check(winners == 1 && conflicts == 1 && errors == 0, "ownership race admitted two owners");
        CatalogCommit ref_a{"refs-a", "refs-table-a", "refs-a", 0, "s3://warehouse/refs/a.json", raw_schema()};
        auto ref_b = ref_a; ref_b.request_id = "refs-b"; ref_b.table_id = "refs-table-b";
        ref_b.name = "refs-b"; ref_b.metadata_uri = "s3://warehouse/refs/b.json";
        store.begin_write(ref_a); store.begin_write(ref_b);
        store.reserve_files(ref_a.request_id, {ref_a.metadata_uri});
        store.reserve_files(ref_b.request_id, {ref_b.metadata_uri});
        check(!store.reference_index(ref_a.request_id), "new write falsely sealed");
        conflict([&] { store.seal_references(ref_a.request_id, {ref_a.metadata_uri}); });
        check(!store.reference_index(ref_a.request_id), "failed seal was not atomic");
        store.record_published_file(ref_a.request_id, {ref_a.metadata_uri, 10, std::string(64, 'c')});
        conflict([&] { store.seal_references(ref_a.request_id, {ref_b.metadata_uri}); });
        conflict([&] { store.seal_references(ref_a.request_id, {ref_a.metadata_uri, ref_b.metadata_uri}); });
        store.abort_write(ref_b.request_id);
        conflict([&] { store.seal_references(ref_a.request_id, {ref_a.metadata_uri, ref_b.metadata_uri}); });
        check(!store.reference_index(ref_a.request_id), "rejected foreign reference leaked seal");
        auto ref_c = ref_b; ref_c.request_id = "refs-c"; ref_c.name = "refs-c"; ref_c.table_id = "refs-table-c";
        ref_c.metadata_uri = "s3://warehouse/refs/c.json";
        store.begin_write(ref_c); store.reserve_files(ref_c.request_id, {ref_c.metadata_uri});
        store.record_published_file(ref_c.request_id, {ref_c.metadata_uri, 10, std::string(64, 'd')});
        store.seal_references(ref_c.request_id, {ref_c.metadata_uri}); store.commit(ref_c);
        const std::string external = "s3://warehouse/refs/external.parquet";
        const std::vector<std::string> reference_set{ref_a.metadata_uri, ref_c.metadata_uri, external};
        store.seal_references(ref_a.request_id, reference_set);
        store.seal_references(ref_a.request_id, {external, ref_c.metadata_uri, ref_a.metadata_uri});
        conflict([&] { store.seal_references(ref_a.request_id, {ref_a.metadata_uri}); });
        conflict([&] { store.reserve_files(owner_a.request_id, {external}); });
        store.commit(ref_a);
        store.seal_references(ref_a.request_id, reference_set);
        conflict([&] { store.reserve_files(owner_a.request_id, {external}); });
        const auto committed_index = store.reference_index(ref_a.request_id);
        check(committed_index && committed_index->roots == reference_set && committed_index->groups.empty(),
              "committed reference index changed");
        CatalogStore reopened(path);
        const auto reopened_index = reopened.reference_index(ref_a.request_id);
        check(reopened_index && reopened_index->roots == reference_set && reopened_index->groups.empty(),
              "reopen lost reference index");
        check(reopened.owned_files(intent.request_id).size() == 3, "reopen lost object ownership");
        check(reopened.write_state(intent.request_id) == WriteState::Aborted, "reopen lost abort fence");
        conflict([&] { reopened.commit(intent); });
    } catch (const std::exception &error) {
        FAIL() << error.what() << " (artifacts: " << root << ")";
    }
}

int main(int argc, char **argv) {
    if (argc == 3 && std::string(argv[1]) == "--reopen-catalog") {
        try {
            CatalogStore reopened(argv[2]);
            auto request = initial_commit();
            request.request_id = "after-restart";
            request.expected_revision = 2;
            request.metadata_uri = "s3://warehouse/table/metadata/3.json";
            request.schema.push_back({99, "description", {LogicalTypeId::Varchar}, true});
            reopened.commit(request);
            return 0;
        } catch (const std::exception &error) {
            std::cerr << "Fresh catalog process: " << error.what() << '\n';
            return 1;
        }
    }
    catalog_test_program = argv[0];
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
