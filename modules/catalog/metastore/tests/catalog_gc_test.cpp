#include "catalog_sqlite_fixture.hpp"
#include "../../../../tests/schema_fixture.hpp"
#include "obsolete_receipt_fixture.hpp"
#include "lemo/catalog/catalog.hpp"
#include <atomic>
#include <chrono>
#include <future>
#include <functional>
#include <iostream>
#include <thread>
#include <unistd.h>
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
    throw std::runtime_error("expected conflict");
}

static int run_contract(const fs::path &root) {
    try {
        CatalogStore store(root / "catalog.sqlite");
        CatalogCommit legacy{"legacy", "table", "orders", 0, "s3://bucket/legacy.json", raw_schema()};
        store.commit(legacy);
        auto orphan = legacy; orphan.request_id = "orphan"; orphan.expected_revision = 1; orphan.metadata_uri = "s3://bucket/orphan.json";
        store.begin_write(orphan);
        store.reserve_files(orphan.request_id, {orphan.metadata_uri, "s3://bucket/data", "s3://bucket/unconfirmed", "s3://bucket/size-only"});
        store.record_published_file(orphan.request_id, {orphan.metadata_uri, 10, std::string(64, 'a')});
        store.record_published_file(orphan.request_id, {"s3://bucket/data", 20, std::string(64, 'b')});
        conflict([&] { store.fence_orphan_files(orphan.request_id); });
        store.abort_write(orphan.request_id);
        conflict([&] { store.fence_orphan_files(orphan.request_id); });
        store.backfill_references(legacy.table_id, 1, legacy.metadata_uri, {legacy.metadata_uri});
        auto files = store.fence_orphan_files(orphan.request_id);
        check(files.size() == 2 && files[0].uri == "s3://bucket/data" && files[0].bytes == 20 &&
            files[0].sha256 == std::string(64, 'b'), "unconfirmed object fenced or receipt lost");
        check(store.fence_orphan_files(orphan.request_id).size() == 2, "fencing not idempotent");
        auto next = legacy; next.request_id = "new"; next.expected_revision = 1; next.metadata_uri = "s3://bucket/next.json";
        conflict([&] { store.commit(next); });
        check(store.commit(legacy).revision == 1, "old commit replay broken by strict mode");
        store.begin_write(next); store.reserve_files(next.request_id, {next.metadata_uri});
        store.record_published_file(next.request_id, {next.metadata_uri, 40, std::string(64, 'c')});
        conflict([&] { store.seal_references(next.request_id, {next.metadata_uri, orphan.metadata_uri}); });
        conflict([&] { store.reserve_files(orphan.request_id, {orphan.metadata_uri}); });
        store.seal_references(next.request_id, {next.metadata_uri, legacy.metadata_uri});
        check(store.commit(next).revision == 2, "indexed commit blocked");
        conflict([&] { store.fence_orphan_files(next.request_id); });
        CatalogStore reopened(root / "catalog.sqlite");
        check(reopened.fence_orphan_files(orphan.request_id).size() == 2, "restart lost fence");
        auto later = next; later.request_id = "later"; later.expected_revision = 2; later.metadata_uri = "s3://bucket/later.json";
        conflict([&] { reopened.commit(later); });
        // Hierarchical edges are immutable, reused and part of the same commit/GC boundary.
        auto grouped = later; grouped.request_id = "grouped"; grouped.metadata_uri = "s3://bucket/grouped.json";
        PublishedFile manifest{"s3://bucket/manifest", 32, std::string(64, 'd')};
        const std::string leaf = "s3://bucket/group-leaf", external = "s3://bucket/external-leaf";
        reopened.begin_write(grouped); reopened.reserve_files(grouped.request_id, {grouped.metadata_uri, manifest.uri, leaf});
        reopened.record_published_file(grouped.request_id, {grouped.metadata_uri, 11, std::string(64, 'e')});
        reopened.record_published_file(grouped.request_id, manifest);
        reopened.record_published_file(grouped.request_id, {leaf, 22, std::string(64, 'f')});
        reopened.register_reference_group(grouped.request_id, manifest, {leaf, external});
        reopened.register_reference_group(grouped.request_id, manifest, {external, leaf});
        check(reopened.reference_group_registered(grouped.table_id, manifest), "group lookup lost descriptor");
        auto changed_manifest = manifest; changed_manifest.sha256 = std::string(64, 'a');
        conflict([&] { reopened.reference_group_registered(grouped.table_id, changed_manifest); });
        conflict([&] { reopened.register_reference_group(grouped.request_id, manifest, {leaf}); });
        reopened.seal_reference_groups(grouped.request_id, {grouped.metadata_uri}, {manifest});
        auto index = reopened.reference_index(grouped.request_id);
        check(index && index->roots == std::vector<std::string>({grouped.metadata_uri, manifest.uri}) &&
              index->groups.size() == 1 && index->groups[0].uri == manifest.uri &&
              index->groups[0].bytes == manifest.bytes && index->groups[0].sha256 == manifest.sha256,
              "new reference index lost roots or group descriptor");
        reopened.seal_reference_groups(grouped.request_id, {grouped.metadata_uri}, {manifest});
        conflict([&] { reopened.seal_reference_groups(grouped.request_id, {grouped.metadata_uri}, {}); });
        check(reopened.commit(grouped).revision == 3, "grouped commit revision changed");
        const auto grouped_index = reopened.snapshot_reference_index(grouped.table_id, 3);
        check(grouped_index && grouped_index->groups.size() == 1, "commit lost hierarchical edges");
        // Historical backfill still compares the full known closure without
        // exposing a flat query or rewriting the hierarchical representation.
        const std::vector<std::string> expected_closure{external, leaf, grouped.metadata_uri, manifest.uri};
        reopened.backfill_references(grouped.table_id, 3, grouped.metadata_uri, expected_closure);
        bool changed_backfill = false;
        try { reopened.backfill_references(grouped.table_id, 3, grouped.metadata_uri, {grouped.metadata_uri}); }
        catch (const CatalogConflict &) { changed_backfill = true; }
        check(changed_backfill, "historical backfill accepted a changed closure");
        const auto backfilled_index = reopened.snapshot_reference_index(grouped.table_id, 3);
        check(backfilled_index && backfilled_index->groups.size() == 1, "legacy backfill rewrote hierarchy");
        auto reuse = grouped; reuse.request_id = "reuse-group"; reuse.expected_revision = 3; reuse.metadata_uri = "s3://bucket/reuse.json";
        reopened.begin_write(reuse); reopened.reserve_files(reuse.request_id, {reuse.metadata_uri});
        reopened.record_published_file(reuse.request_id, {reuse.metadata_uri, 15, std::string(64, 'b')});
        conflict([&] { reopened.reserve_files(reuse.request_id, {external}); }); // Protect unowned leaves through the group.
        reopened.seal_reference_groups(reuse.request_id, {reuse.metadata_uri, grouped.metadata_uri}, {manifest});
        check(reopened.commit(reuse).revision == 4, "shared group commit failed");
        CatalogStore group_restart(root / "catalog.sqlite");
        const auto restarted_group = group_restart.snapshot_reference_index(grouped.table_id, 4);
        const auto restarted_legacy = group_restart.snapshot_reference_index(legacy.table_id, 1);
        check(restarted_group && restarted_group->groups.size() == 1 &&
              restarted_legacy && restarted_legacy->groups.empty(), "restart lost new or legacy index");
        // A v2 operation sealed by the old writer remains flat after exact recovery.
        auto flat = reuse; flat.request_id = "old-flat-seal"; flat.expected_revision = 4; flat.metadata_uri = "s3://bucket/flat.json";
        group_restart.begin_write(flat); group_restart.reserve_files(flat.request_id, {flat.metadata_uri});
        group_restart.record_published_file(flat.request_id, {flat.metadata_uri, 9, std::string(64, 'c')});
        group_restart.seal_references(flat.request_id, {flat.metadata_uri, manifest.uri, leaf, external});
        group_restart.seal_reference_groups(flat.request_id, {flat.metadata_uri}, {manifest});
        const auto flat_index = group_restart.reference_index(flat.request_id);
        check(flat_index && flat_index->groups.empty(), "old flat seal was silently rewritten");
        group_restart.commit(flat);
        auto pending_group = flat; pending_group.request_id = "pending-group"; pending_group.expected_revision = 5;
        pending_group.metadata_uri = "s3://bucket/pending-group.json";
        group_restart.begin_write(pending_group); group_restart.reserve_files(pending_group.request_id, {pending_group.metadata_uri});
        group_restart.record_published_file(pending_group.request_id, {pending_group.metadata_uri, 12, std::string(64, 'd')});
        group_restart.seal_reference_groups(pending_group.request_id, {pending_group.metadata_uri}, {manifest});
        auto advance = flat; advance.request_id = "advance-for-rebase"; advance.expected_revision = 5; advance.metadata_uri = "s3://bucket/advance.json";
        group_restart.begin_write(advance); group_restart.reserve_files(advance.request_id, {advance.metadata_uri});
        group_restart.record_published_file(advance.request_id, {advance.metadata_uri, 13, std::string(64, 'e')});
        group_restart.seal_references(advance.request_id, {advance.metadata_uri}); group_restart.commit(advance);
        auto rebased = pending_group; rebased.expected_revision = 6; rebased.metadata_uri += ".retry";
        group_restart.rebase_write(pending_group, rebased);
        check(!group_restart.reference_index(pending_group.request_id), "rebase retained old reference seal");
        group_restart.reserve_files(pending_group.request_id, {rebased.metadata_uri});
        group_restart.record_published_file(pending_group.request_id, {rebased.metadata_uri, 14, std::string(64, 'f')});
        group_restart.seal_reference_groups(pending_group.request_id, {rebased.metadata_uri}, {manifest});
        group_restart.abort_write(pending_group.request_id);
        const auto abandoned = group_restart.fence_orphan_files(pending_group.request_id);
        check(abandoned.size() == 2, "aborted reuse reclaimed shared group or leaves");
        // More than 10000 total leaves remain representable without inflating per-snapshot roots.
        auto large = rebased; large.request_id = "large-group-index"; large.metadata_uri = "s3://bucket/large-index.json";
        group_restart.begin_write(large); group_restart.reserve_files(large.request_id, {large.metadata_uri});
        group_restart.record_published_file(large.request_id, {large.metadata_uri, 10, std::string(64, 'a')});
        std::vector<PublishedFile> large_groups;
        for (int part = 0; part < 2; ++part) {
            PublishedFile object{"s3://bucket/large-manifest-" + std::to_string(part), 100, std::string(64, 'b')};
            group_restart.reserve_files(large.request_id, {object.uri}); group_restart.record_published_file(large.request_id, object);
            std::vector<std::string> leaves;
            for (int i = 0; i < 5001; ++i) leaves.push_back("s3://bucket/large-" + std::to_string(part) + "-" + std::to_string(i));
            group_restart.register_reference_group(large.request_id, object, leaves); large_groups.push_back(object);
        }
        group_restart.seal_reference_groups(large.request_id, {large.metadata_uri}, large_groups);
        const auto large_head = group_restart.commit(large);
        const auto large_index = group_restart.snapshot_reference_index(large.table_id, large_head.revision);
        check(large_index && large_index->roots.size() == 3 && large_index->groups.size() == 2,
              "large reference index flattened its leaf sets");
        check(large_index->roots == std::vector<std::string>({large.metadata_uri, large_groups[0].uri, large_groups[1].uri}),
              "large reference roots omitted or substituted an object");
        for (size_t i = 0; i < large_groups.size(); ++i)
            check(large_index->groups[i].uri == large_groups[i].uri &&
                  large_index->groups[i].bytes == large_groups[i].bytes &&
                  large_index->groups[i].sha256 == large_groups[i].sha256,
                  "large reference index truncated or changed a group descriptor");
        // A legacy commit racing the first fence either blocks GC by creating an
        // unindexed snapshot, or loses to the durable strict-commit gate.
        for (int round = 0; round < 8; ++round) {
            CatalogStore race(root / ("race-" + std::to_string(round) + ".sqlite"));
            race.commit(legacy); race.backfill_references(legacy.table_id, 1, legacy.metadata_uri, {legacy.metadata_uri});
            race.begin_write(orphan); race.reserve_files(orphan.request_id, {orphan.metadata_uri});
            race.record_published_file(orphan.request_id, {orphan.metadata_uri, 10, std::string(64, 'a')}); race.abort_write(orphan.request_id);
            std::atomic<int> ready{0}, won{0}, lost{0}, errors{0};
            auto compete = [&](bool reclaim) {
                await_race_peer(ready);
                try { if (reclaim) race.fence_orphan_files(orphan.request_id); else race.commit(next); ++won; }
                catch (const CatalogConflict &) { ++lost; } catch (...) { ++errors; }
            };
            auto a = std::async(std::launch::async, compete, true);
            auto b = std::async(std::launch::async, compete, false);
            a.get(); b.get();
            check(won == 1 && lost == 1 && errors == 0, "unindexed commit crossed GC fence");
        }
        std::cout << "PASS complete-history gate, abort/checksum constraints, durable fences and commit races\n";
    } catch (const std::exception &e) { ADD_FAILURE() << e.what() << " artifacts=" << root << '\n'; return 1; }
    return 0;
}

class CatalogGc : public lemo::test::CatalogSqliteFixture {};

TEST_F(CatalogGc, InvalidDigestRollsBackEveryFence) {
    CatalogStore store(database);
    CatalogCommit request{"orphan", "table", "orders", 0, "s3://bucket/a", raw_schema()};
    store.begin_write(request);store.reserve_files(request.request_id,{request.metadata_uri,"s3://bucket/z"});
    store.record_published_file(request.request_id,{request.metadata_uri,10,std::string(64,'a')});
    store.abort_write(request.request_id);
    test::seed_obsolete_receipt(database,{"s3://bucket/z",20});
    for (const auto &digest : {std::string{},std::string(63,'a'),std::string(64,'g'),std::string(64,'A'),std::string(64,'a')+std::string("\0tail",5)}) {
        std::string encoded;
        constexpr const char *hex="0123456789ABCDEF";
        for (unsigned char value : digest) { encoded+=hex[value>>4];encoded+=hex[value&15]; }
        sql("UPDATE published_files SET sha256=CAST(X'"+encoded+"' AS TEXT) WHERE uri='s3://bucket/z'");
        try { store.fence_orphan_files(request.request_id); FAIL() << "invalid digest was accepted or silently skipped"; }
        catch(const std::runtime_error &error) { EXPECT_NE(std::string(error.what()).find("SHA-256"),std::string::npos); }
        EXPECT_EQ(test::receipt_fixture_scalar(database,"SELECT count(*) FROM orphan_fences"),"0");
        EXPECT_EQ(test::receipt_fixture_scalar(database,"SELECT count(*) FROM catalog_settings WHERE name='indexed_commits'"),"0");
        EXPECT_EQ(test::receipt_fixture_scalar(database,"SELECT hex(sha256) FROM published_files WHERE uri='s3://bucket/z'"),encoded);
    }
    EXPECT_EQ(store.write_state(request.request_id),WriteState::Aborted);
    sql("DELETE FROM published_files WHERE uri='s3://bucket/z'"); // Repair only the deliberately invalid fixture.
    const auto fenced=store.fence_orphan_files(request.request_id);
    ASSERT_EQ(fenced.size(),1u);EXPECT_EQ(fenced[0].uri,request.metadata_uri);
    EXPECT_EQ(fenced[0].sha256,std::string(64,'a'));
}

TEST_F(CatalogGc, RetentionFenceAndHistoricalClosure) {
    const int status = run_contract(root);
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
