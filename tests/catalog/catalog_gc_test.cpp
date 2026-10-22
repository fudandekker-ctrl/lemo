#include "cspark/catalog/catalog.hpp"
#include <atomic>
#include <functional>
#include <iostream>
#include <thread>
#include <unistd.h>
using namespace cspark;
namespace fs = std::filesystem;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
void conflict(const std::function<void()> &action) {
    try { action(); } catch (const CatalogConflict &) { return; }
    throw std::runtime_error("expected conflict");
}
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-gc-catalog-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        CatalogStore store(root / "catalog.sqlite");
        CatalogCommit legacy{"legacy", "table", "orders", 0, "s3://bucket/legacy.json", raw_schema()};
        store.commit(legacy);
        auto orphan = legacy; orphan.request_id = "orphan"; orphan.expected_revision = 1; orphan.metadata_uri = "s3://bucket/orphan.json";
        store.begin_write(orphan);
        store.reserve_files(orphan.request_id, {orphan.metadata_uri, "s3://bucket/data", "s3://bucket/unconfirmed", "s3://bucket/size-only"});
        store.record_published_file(orphan.request_id, {orphan.metadata_uri, 10, std::string(64, 'a')});
        store.record_published_file(orphan.request_id, {"s3://bucket/data", 20, std::string(64, 'b')});
        store.record_published_file(orphan.request_id, {"s3://bucket/size-only", 30});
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
        // A legacy commit racing the first fence either blocks GC by creating an
        // unindexed snapshot, or loses to the durable strict-commit gate.
        for (int round = 0; round < 8; ++round) {
            CatalogStore race(root / ("race-" + std::to_string(round) + ".sqlite"));
            race.commit(legacy); race.backfill_references(legacy.table_id, 1, legacy.metadata_uri, {legacy.metadata_uri});
            race.begin_write(orphan); race.reserve_files(orphan.request_id, {orphan.metadata_uri});
            race.record_published_file(orphan.request_id, {orphan.metadata_uri, 10, std::string(64, 'a')}); race.abort_write(orphan.request_id);
            std::atomic<int> ready{0}, won{0}, lost{0}, errors{0};
            auto compete = [&](bool reclaim) {
                ++ready; while (ready < 2) std::this_thread::yield();
                try { if (reclaim) race.fence_orphan_files(orphan.request_id); else race.commit(next); ++won; }
                catch (const CatalogConflict &) { ++lost; } catch (...) { ++errors; }
            };
            std::thread a(compete, true), b(compete, false); a.join(); b.join();
            check(won == 1 && lost == 1 && errors == 0, "unindexed commit crossed GC fence");
        }
        fs::remove_all(root);
        std::cout << "PASS complete-history gate, abort/checksum constraints, durable fences and commit races\n";
    } catch (const std::exception &e) { std::cerr << e.what() << " artifacts=" << root << '\n'; return 1; }
}
