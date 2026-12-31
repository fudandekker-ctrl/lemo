#include "gtest_runner.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/result/cursor.hpp"
#include <set>
#include <fstream>
#include <unistd.h>

namespace lemo {
// Deliberately no listener, RPC, byte transfer or transport verification. These
// knobs model only publication ACK and reader-drain outcomes at the owner seam.
class ClusterTransportFixture {
public:
    bool drained = true, fail_publish = false;
    unsigned publications = 0, revocations = 0;
    std::set<std::string> exposed;
    std::optional<LocalArtifact> receipt;
    std::optional<LocalArtifact> acquire_local_artifact(const std::string &, uint64_t, const std::function<void()> &check) { check(); return receipt; }
    bool erase_artifacts(const std::string &prefix) {
        ++revocations;
        if (!drained) return false;
        for (auto it = exposed.begin(); it != exposed.end();) if (it->rfind(prefix, 0) == 0) it = exposed.erase(it); else ++it;
        return true;
    }
    void publish(const std::string &key, const std::filesystem::path &, std::shared_ptr<const LogContext> = {}) {
        if (fail_publish) throw NetworkError("publication refused"); ++publications; exposed.insert(key);
    }
    void publish_segments(const std::vector<ArtifactPublication> &items) {
        if (fail_publish) throw NetworkError("publication refused"); ++publications;
        for (const auto &item : items) exposed.insert(item.key);
    }
};
}
#define NetworkServer ClusterTransportFixture
#include "../src/result_store.cpp"
#include "../src/artifact_lifecycle.cpp"
#include "../src/disk_cache_control.cpp"
#undef NetworkServer

namespace {
namespace fs = std::filesystem;
using lemo::worker_detail::ResultStore;
class ResultLifecycle : public testing::Test {
protected:
    fs::path root, source;
    std::mutex state, cleanup;
    std::atomic<bool> stopping{false};
    lemo::ClusterTransportFixture transport;
    std::unique_ptr<ResultStore> store;
    lemo::ResultManifest manifest;
    const lemo::FileFingerprint digest{3, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"};
    unsigned acquisitions = 0, pins = 0, opened = 0, closed = 0;
    bool valid = true;
    std::function<void()> source_check;
    std::function<void()> on_cursor_open;
    struct Source : lemo::worker_detail::ResultSource {
        ResultLifecycle &owner;
        explicit Source(ResultLifecycle &v) : owner(v) { ++owner.pins; }
        ~Source() override { --owner.pins; }
        void check_cancelled() const override {
            if (owner.source_check) owner.source_check();
            if (!owner.valid) throw lemo::Cancelled();
        }
        bool valid_locked() const override { return owner.valid; }
    };
    auto factory() {
        return [this](const lemo::ResultManifest &, uint32_t) -> std::unique_ptr<lemo::worker_detail::ResultSource> {
            ++acquisitions; auto pin = std::make_unique<Source>(*this); pin->block = {source, 0, 3, false, digest.sha256};
            pin->log_context = std::make_shared<const lemo::LogContext>(); return pin;
        };
    }
    void SetUp() override {
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        const auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made;
        fs::create_directory(root / "results"); source = root / "source"; { std::ofstream out(source); out << "abc"; }
        manifest = {{"query", 0, 1, 0}, {{0, source, 1, 3, 0}}}; reset();
    }
    void reset(ResultStore::Storage storage = {}) {
        store = std::make_unique<ResultStore>(root / "results", state, cleanup, stopping, transport,
            [&](const std::string &, const lemo::ResultDescriptor &descriptor, uint64_t, const std::string &) {
                if (on_cursor_open) on_cursor_open();
                std::lock_guard<std::mutex> guard(state); ++opened;
                return std::make_shared<lemo::ResultCursor>(descriptor,
                    [](uint64_t, const lemo::CancellationContext &) { return std::shared_ptr<const lemo::wire::ResultBatch>{}; },
                    [&] { std::lock_guard<std::mutex> lock(state); ++closed; });
            }, [](const auto &, const auto &, const auto &, const auto &) {}, std::move(storage));
    }
    void reap() { std::unique_lock<std::mutex> lock(state); store->reap_locked(lock); }
    std::string hold() { return store->hold(manifest, 0, digest.sha256, 60000, factory()); }
    void write_record(const std::string &key, uint64_t expiry, bool pending, const std::string &query = "query",
            std::optional<uint64_t> bytes = {}) {
        lemo::wire::ArchivedResultRecord record;
        record.set_key(key);
        record.set_worker_id("worker");
        record.set_query_id(query);
        record.set_uri("hdfs://warehouse/results/" + key);
        record.set_sha256(digest.sha256);
        record.set_manifest_sha256(digest.sha256);
        record.set_bytes(bytes.value_or(digest.bytes));
        record.set_confirmed(true);
        record.set_expires_at_ms(expiry);
        record.set_pending_publication(pending);
        lemo::durable_metadata::write(root / "journal" / (key + ".pb"), record.SerializeAsString());
    }
    // Exercise the real byte admission check using one metadata-only archive.
    // Leave exactly enough space for the fixture's three-byte result.
    void reserve_archive_bytes(lemo::ResultJournalPtr journal = {}) {
        constexpr uint64_t limit = 8ULL * 1024 * 1024 * 1024;
        fs::create_directory(root / "journal");
        const auto key = lemo::remote_task_key({"reserved", 0, 0, 0}) + "-result-0-held";
        write_record(key, lemo::durable_metadata::now_ms() + 3600000, false, "reserved", limit - digest.bytes);
        store->restore_archives(root / "journal", "worker", "hdfs://warehouse/results", std::move(journal));
    }
    void expect_capacity_exhausted() {
        try {
            (void)hold();
            FAIL() << "admitted a second result while the first still consumes capacity";
        } catch (const std::runtime_error &error) {
            EXPECT_STREQ(error.what(), "network protocol: retained result capacity exhausted");
        }
        EXPECT_EQ(pins, 0u);
    }
    enum class BlockedCleanup { Object, Journal };
    void check_remote_capacity(BlockedCleanup blocked) {
        bool retry = false;
        std::vector<std::string> deletes, erases;
        auto journal = std::make_shared<lemo::ResultJournal>();
        journal->update = [&](const lemo::wire::ResultJournalUpdate &update) {
            if (!update.erase()) return;
            erases.push_back(update.key().name());
            if (!retry && blocked == BlockedCleanup::Journal) throw std::runtime_error("journal unavailable");
        };
        reset({[](const auto &key) { return "hdfs://warehouse/results/" + key; },
            [](const auto &, const auto &, const auto &, const auto &, bool &dispatched) { dispatched = true; },
            [&](const auto &uri, const auto &receipt, bool confirmed) {
                EXPECT_TRUE(confirmed);
                EXPECT_EQ(receipt.bytes, digest.bytes);
                EXPECT_EQ(receipt.sha256, digest.sha256);
                deletes.push_back(uri);
                return retry || blocked != BlockedCleanup::Object;
            }});
        reserve_archive_bytes(journal);
        const auto key = hold();
        const auto uri = "hdfs://warehouse/results/" + key;
        const auto record = "a-" + key;
        ++manifest.identity.task_id;
        ASSERT_NO_FATAL_FAILURE(expect_capacity_exhausted());
        EXPECT_FALSE(store->release(key)); // Remote deletion runs in the reaper.
        EXPECT_TRUE(deletes.empty());
        reap();
        EXPECT_EQ(deletes, std::vector<std::string>{uri});
        if (blocked == BlockedCleanup::Object) {
            EXPECT_TRUE(erases.empty());
        } else {
            EXPECT_EQ(erases, std::vector<std::string>{record});
        }
        EXPECT_THROW(store->renew(key, 60000), lemo::NetworkError);
        ASSERT_NO_FATAL_FAILURE(expect_capacity_exhausted());

        retry = true;
        reap();
        ASSERT_EQ(deletes, std::vector<std::string>(blocked == BlockedCleanup::Object ? 2 : 1, uri));
        ASSERT_EQ(erases, std::vector<std::string>(blocked == BlockedCleanup::Journal ? 2 : 1, record));
        EXPECT_TRUE(store->release(key));
        const auto replacement = hold();
        EXPECT_NE(replacement, key);
        ++manifest.identity.task_id;
        ASSERT_NO_FATAL_FAILURE(expect_capacity_exhausted());
        EXPECT_FALSE(store->release(replacement));
        reap();
        EXPECT_TRUE(store->release(replacement));
        EXPECT_EQ(deletes.back(), "hdfs://warehouse/results/" + replacement);
        EXPECT_EQ(erases.back(), "a-" + replacement);
    }
    void TearDown() override { store.reset(); if (!HasFailure()) fs::remove_all(root); }
};

TEST_F(ResultLifecycle, RetiringLeaseKeepsByteChargeUntilTransportReadersDrain) {
    reserve_archive_bytes();
    const auto key = hold();
    const auto path = root / "results" / (key + ".parquet");
    ASSERT_TRUE(fs::is_regular_file(path));
    ++manifest.identity.task_id;
    ASSERT_NO_FATAL_FAILURE(expect_capacity_exhausted());
    transport.drained = false;
    EXPECT_FALSE(store->release(key));
    EXPECT_THROW(store->renew(key, 60000), lemo::NetworkError);
    reap();
    EXPECT_TRUE(fs::is_regular_file(path));
    ASSERT_NO_FATAL_FAILURE(expect_capacity_exhausted());
    transport.drained = true;
    reap();
    EXPECT_FALSE(fs::exists(path));
    EXPECT_TRUE(store->release(key));
    const auto replacement = hold();
    EXPECT_NE(replacement, key);
    ++manifest.identity.task_id;
    ASSERT_NO_FATAL_FAILURE(expect_capacity_exhausted());
    EXPECT_TRUE(store->release(replacement));
    EXPECT_TRUE(fs::is_empty(root / "results"));
}

TEST_F(ResultLifecycle, UnconfirmedRemoteDeletionKeepsByteChargeUntilRetry) {
    check_remote_capacity(BlockedCleanup::Object);
}

TEST_F(ResultLifecycle, FailedJournalEraseKeepsByteChargeWithoutDeletingRemoteObjectTwice) {
    check_remote_capacity(BlockedCleanup::Journal);
}
TEST_F(ResultLifecycle, SegmentedPublicationDoesNotRequireUnrelatedCleanupClaim) {
    auto acquire = factory();
    auto segmented = [&](const lemo::ResultManifest &value, uint32_t output) {
        auto pin = acquire(value, output);
        pin->block.segmented = true;
        return pin;
    };
    std::string key;
    {
        std::unique_lock<std::mutex> unrelated(cleanup);
        EXPECT_NO_THROW(key = store->hold(manifest, 0, digest.sha256, 60000, segmented));
    }
    ASSERT_FALSE(key.empty());
    EXPECT_EQ(lemo::fingerprint_local_file(root / "results" / (key + ".parquet")).sha256, digest.sha256);
    EXPECT_EQ(pins, 0u);
    EXPECT_TRUE(store->release(key));
    EXPECT_TRUE(fs::is_empty(root / "results"));
}
TEST_F(ResultLifecycle, SegmentedPublicationFailureReclaimsPrivateFileAndCanRetry) {
    auto acquire = factory();
    auto segmented = [&](const lemo::ResultManifest &value, uint32_t output) {
        auto pin = acquire(value, output);
        pin->block.segmented = true;
        return pin;
    };
    transport.fail_publish = true;
    EXPECT_THROW(store->hold(manifest, 0, digest.sha256, 60000, segmented), lemo::NetworkError);
    EXPECT_EQ(pins, 0u);
    EXPECT_TRUE(fs::is_empty(root / "results"));
    transport.fail_publish = false;
    const auto key = store->hold(manifest, 0, digest.sha256, 60000, segmented);
    EXPECT_TRUE(store->release(key));
    EXPECT_TRUE(fs::is_empty(root / "results"));
}
TEST_F(ResultLifecycle, ReleaseDuringSegmentCopyFencesPublicationAndReclaimsFile) {
    auto acquire = factory();
    auto segmented = [&](const lemo::ResultManifest &value, uint32_t output) {
        auto pin = acquire(value, output);
        pin->block.segmented = true;
        return pin;
    };
    bool released = false;
    source_check = [&] {
        if (released || fs::is_empty(root / "results")) return;
        released = true;
        EXPECT_FALSE(store->release_query("query"));
        EXPECT_EQ(pins, 1u);
        EXPECT_FALSE(fs::is_empty(root / "results"));
    };
    try {
        (void)store->hold(manifest, 0, digest.sha256, 60000, segmented);
        FAIL() << "retiring result must not publish";
    } catch (const std::runtime_error &error) {
        EXPECT_EQ(std::string(error.what()), "network protocol: result retired during publication");
    }
    EXPECT_TRUE(released);
    EXPECT_EQ(pins, 0u);
    EXPECT_EQ(transport.publications, 0u);
    EXPECT_TRUE(fs::is_empty(root / "results"));
    source_check = {};
    const auto key = store->hold(manifest, 0, digest.sha256, 60000, segmented);
    EXPECT_TRUE(store->release(key));
}
TEST_F(ResultLifecycle, DigestFailureReleasesPinWithoutPublication) {
    EXPECT_THROW(store->hold(manifest, 0, std::string(64, '0'), 60000, factory()), lemo::NetworkError);
    EXPECT_EQ(pins, 0u);
    EXPECT_EQ(transport.publications, 0u);
    EXPECT_TRUE(fs::is_empty(root / "results"));
    const auto key = hold();
    EXPECT_EQ(pins, 0u);
    EXPECT_EQ(transport.publications, 1u);
    EXPECT_TRUE(store->release(key));
}
TEST_F(ResultLifecycle, DuplicateHoldUsesReceiptAfterOrdinarySourceRetires) {
    const auto key = hold(); fs::remove(source); valid = false;
    EXPECT_EQ(hold(), key);
    EXPECT_EQ(acquisitions, 1u);
    EXPECT_EQ(transport.publications, 1u);
    auto changed = manifest; changed.outputs[0].rows = 2;
    EXPECT_THROW(store->hold(changed, 0, digest.sha256, 60000, factory()), std::runtime_error);
    EXPECT_TRUE(fs::exists(root / "results" / (key + ".parquet")));
    EXPECT_TRUE(store->release(key));
}
TEST_F(ResultLifecycle, HoldDuringSourceCheckReusesOnePublication) {
    std::string published;
    bool interleaved = false;
    source_check = [&] {
        if (interleaved) return;
        interleaved = true;
        published = hold();
    };
    const auto key = hold();
    ASSERT_EQ(key, published);
    EXPECT_EQ(acquisitions, 2u);
    EXPECT_EQ(transport.publications, 1u);
    EXPECT_EQ(pins, 0u);
    EXPECT_TRUE(store->release(key));
}
TEST_F(ResultLifecycle, ManagedBlockPublishesWithoutSourceFile) {
    fs::remove(source);
    auto buffer = std::make_shared<lemo::MemoryManagedBuffer>("abc");
    transport.receipt = lemo::LocalArtifact{{}, 0, 3, {}, digest.sha256, {}, buffer};
    auto acquire = factory();
    const auto key = store->hold(manifest, 0, digest.sha256, 60000, [&](const auto &value, uint32_t output) {
        auto pin = acquire(value, output);
        pin->block.file.clear();
        pin->block.buffer = buffer;
        return pin;
    });
    EXPECT_EQ(lemo::fingerprint_local_file(root / "results" / (key + ".parquet")).sha256, digest.sha256);
    EXPECT_EQ(pins, 0u);
    EXPECT_TRUE(store->release(key));
    EXPECT_TRUE(fs::is_empty(root / "results"));
}
TEST_F(ResultLifecycle, TransportReaderDrainPrecedesFileDeletion) {
    const auto key = hold(); transport.drained = false;
    EXPECT_FALSE(store->release(key));
    EXPECT_TRUE(fs::exists(root / "results" / (key + ".parquet")));
    EXPECT_THROW(store->renew(key, 60000), lemo::NetworkError);
    transport.drained = true;
    EXPECT_TRUE(store->release(key));
    EXPECT_TRUE(store->release(key));
    EXPECT_TRUE(fs::is_empty(root / "results"));
}
TEST_F(ResultLifecycle, QueryLeaseOperationsIsolateAdjacentQueryNames) {
    manifest.identity = {"query1", 0, 0, 0};
    const auto next = hold();
    manifest.identity = {"query", 0, 0, 0};
    const auto first = hold();
    manifest.identity = {"query", UINT32_MAX, UINT32_MAX, UINT32_MAX};
    const auto last = hold();
    EXPECT_NO_THROW(store->renew_query("query", 60000));
    EXPECT_THROW(store->renew_query("quer", 60000), std::runtime_error);
    EXPECT_TRUE(store->release_query("quer"));
    EXPECT_EQ(transport.exposed.size(), 3u);
    EXPECT_TRUE(store->release_query("query"));
    EXPECT_EQ(transport.exposed, std::set<std::string>{next});
    EXPECT_FALSE(fs::exists(root / "results" / (first + ".parquet")));
    EXPECT_FALSE(fs::exists(root / "results" / (last + ".parquet")));
    EXPECT_THROW(store->renew_query("query", 60000), std::runtime_error);
    EXPECT_NO_THROW(store->renew(next, 60000));
    EXPECT_TRUE(store->release_query("query1"));
    EXPECT_TRUE(fs::is_empty(root / "results"));
}
TEST_F(ResultLifecycle, PublicationCancellationIsScopedToThePublishingQuery) {
    bool cancel = false;
    std::set<std::string> objects;
    std::vector<std::string> deleted;
    reset({[](const auto &key) { return "s3://bucket/" + key; },
        [&](const auto &, const auto &uri, const auto &, const auto &stop, bool &dispatched) {
            dispatched = true;
            EXPECT_TRUE(objects.insert(uri).second);
            std::lock_guard<std::mutex> lock(state);
            store->cancel_publications_locked(lemo::worker_detail::QueryLookup("query1"));
            EXPECT_FALSE(stop.load());
            if (cancel) store->cancel_publications_locked(lemo::worker_detail::QueryLookup("query"));
            EXPECT_EQ(stop.load(), cancel);
        },
        [&](const auto &uri, const auto &, bool confirmed) {
            EXPECT_TRUE(confirmed);
            deleted.push_back(uri);
            return objects.erase(uri) == 1;
        }});
    const auto published = hold();
    const auto retained = "s3://bucket/" + published;
    ++manifest.identity.task_id;
    const auto cancelled = "s3://bucket/" + lemo::remote_task_key(manifest.identity) + "-result-0-held";
    cancel = true;
    EXPECT_THROW(hold(), std::runtime_error);
    reap();
    EXPECT_NO_THROW(store->renew(published, 60000));
    EXPECT_TRUE(transport.exposed.empty());
    EXPECT_EQ(objects, std::set<std::string>{retained});
    EXPECT_EQ(deleted, std::vector<std::string>{cancelled});
    transport.drained = false;
    EXPECT_FALSE(store->release_query("query"));
    EXPECT_EQ(objects, std::set<std::string>{retained});
    transport.drained = true;
    reap();
    EXPECT_TRUE(objects.empty());
    EXPECT_EQ(deleted, (std::vector<std::string>{cancelled, retained}));
    EXPECT_TRUE(fs::is_empty(root / "results"));
}
TEST_F(ResultLifecycle, PublicationFailureLeavesNoSuccessfulLeaseAndCanRetry) {
    transport.fail_publish = true;
    EXPECT_THROW(hold(), lemo::NetworkError);
    EXPECT_EQ(pins, 0u);
    EXPECT_TRUE(fs::is_empty(root / "results"));
    EXPECT_TRUE(transport.exposed.empty());
    transport.fail_publish = false; const auto key = hold();
    EXPECT_EQ(transport.publications, 1u);
    EXPECT_TRUE(store->release(key));
}
TEST_F(ResultLifecycle, CursorIdentityReplayCloseAndNoReopen) {
    const auto key = hold(); lemo::ResultDescriptor descriptor{key, {{1, "x", {lemo::LogicalTypeId::BigInt}, false}}, {10, 1024}};
    auto cursor = store->reader(key, "cursor", descriptor, "canonical", 0);
    ASSERT_TRUE(cursor);
    EXPECT_EQ(store->reader(key, "cursor", descriptor, "canonical", 0), cursor);
    EXPECT_EQ(opened, 1u);
    EXPECT_THROW(store->reader(key, "cursor", descriptor, "other", 0), std::runtime_error);
    EXPECT_THROW(store->reader(key, "other", descriptor, "canonical", 0), std::runtime_error);
    store->close_reader(key, "cursor");
    EXPECT_EQ(closed, 1u);
    EXPECT_TRUE(cursor->closed());
    EXPECT_THROW(store->reader(key, "cursor", descriptor, "canonical", 0), std::runtime_error);
    EXPECT_TRUE(store->release(key));
}
TEST_F(ResultLifecycle, ReleaseDuringCursorOpenRejectsCandidate) {
    const auto key = hold();
    lemo::ResultDescriptor descriptor{key, {{1, "x", {lemo::LogicalTypeId::BigInt}, false}}, {10, 1024}};
    on_cursor_open = [&] { EXPECT_TRUE(store->release(key)); };
    EXPECT_THROW(store->reader(key, "cursor", descriptor, "canonical", 0),
        lemo::worker_detail::ResultLeaseUnavailable);
    EXPECT_EQ(opened, 1u);
    EXPECT_EQ(closed, 1u);
    EXPECT_TRUE(fs::is_empty(root / "results"));
}
TEST_F(ResultLifecycle, DispatchedUnknownUploadRetainsCleanupResponsibility) {
    unsigned uploads = 0, deletions = 0; bool allow_delete = false;
    reset({[](const auto &key) { return "s3://bucket/" + key; },
        [&](const auto &, const auto &, const auto &, const auto &, bool &dispatched) { ++uploads; dispatched = true; throw lemo::NetworkError("lost ACK"); },
        [&](const auto &, const auto &receipt, bool confirmed) {
            ++deletions;
    EXPECT_FALSE(confirmed);
    EXPECT_EQ(receipt.sha256, digest.sha256); return allow_delete;
        }});
    EXPECT_THROW(hold(), lemo::NetworkError);
    EXPECT_EQ(uploads, 1u);
    EXPECT_EQ(deletions, 0u);
    EXPECT_FALSE(fs::is_empty(root / "results")); reap();
    EXPECT_EQ(deletions, 1u);
    EXPECT_FALSE(fs::is_empty(root / "results"));
    allow_delete = true; reap();
    EXPECT_EQ(deletions, 2u);
    EXPECT_TRUE(fs::is_empty(root / "results"));
    EXPECT_EQ(pins, 0u);
}
TEST_F(ResultLifecycle, UndispatchedUploadDoesNotAttemptRemoteDeletion) {
    reset({[](const auto &key) { return "s3://bucket/" + key; },
        [](const auto &, const auto &, const auto &, const auto &, bool &dispatched) { EXPECT_FALSE(dispatched); throw lemo::NetworkError("not sent"); },
        [](const auto &, const auto &, bool) { ADD_FAILURE() << "unexpected remote delete"; return false; }});
    EXPECT_THROW(hold(), lemo::NetworkError); reap();
    EXPECT_TRUE(fs::is_empty(root / "results"));
    EXPECT_EQ(pins, 0u);
}
TEST_F(ResultLifecycle, QueryReleaseIsScopedAndLeaseBoundsRejectBeforePin) {
    EXPECT_THROW(store->hold(manifest, 0, digest.sha256, 99, factory()), std::runtime_error);
    EXPECT_THROW(store->hold(manifest, 0, digest.sha256, 3600001, factory()), std::runtime_error);
    EXPECT_EQ(acquisitions, 0u);
    const auto first = hold(); manifest.identity.query_id = "other"; const auto second = hold();
    EXPECT_TRUE(store->release_query("query"));
    EXPECT_FALSE(fs::exists(root / "results" / (first + ".parquet")));
    EXPECT_TRUE(fs::exists(root / "results" / (second + ".parquet")));
    EXPECT_NO_THROW(store->renew(second, 1000));
    EXPECT_TRUE(store->release(second));
}
TEST_F(ResultLifecycle, ArtifactMetadataReaderPinsDeletionUntilRelease) {
    using lemo::worker_detail::ArtifactLifecycle;
    fs::create_directories(root / "tasks" / "attempt"); { std::ofstream out(root / "tasks" / "attempt" / "data"); out << "abc"; }
    unsigned released = 0;
    ArtifactLifecycle artifacts(root / "tasks", state, transport, [](const auto &, const auto &, const auto &, const auto &) {},
        [&](const auto &query, auto &lock) { EXPECT_EQ(query, "query");
    EXPECT_TRUE(lock.owns_lock()); ++released; });
    auto record = std::make_shared<lemo::worker_detail::AttemptArtifacts>(); std::unique_ptr<ArtifactLifecycle::MetadataRead> reader;
    { std::unique_lock<std::mutex> lock(state); reader = artifacts.read_metadata_locked(record, "query");
      lemo::worker_detail::CleanupClaim claim(lock, cleanup);
    EXPECT_FALSE(artifacts.remove_locked("attempt", record, true, claim, {})); }
    EXPECT_TRUE(fs::exists(root / "tasks" / "attempt" / "data")); reader.reset();
    EXPECT_EQ(released, 1u);
    { std::unique_lock<std::mutex> lock(state); lemo::worker_detail::CleanupClaim claim(lock, cleanup);
      EXPECT_TRUE(artifacts.remove_locked("attempt", record, true, claim, {}));
    EXPECT_FALSE(record); }
    EXPECT_FALSE(fs::exists(root / "tasks" / "attempt"));
}
TEST_F(ResultLifecycle, MetadataReadBorrowsStablePublishedManifestUntilRelease) {
    using lemo::worker_detail::ArtifactLifecycle;
    unsigned released = 0;
    ArtifactLifecycle artifacts(root / "tasks", state, transport,
        [](const auto &, const auto &, const auto &, const auto &) {},
        [&](const auto &, auto &lock) { EXPECT_TRUE(lock.owns_lock()); ++released; });
    auto record = std::make_shared<lemo::worker_detail::AttemptArtifacts>();
    const auto context = std::make_shared<const lemo::LogContext>();
    const auto publish = [&] {
        artifacts.publish_locked("attempt", record, {}, manifest,
            {{source, 0, 3, false, digest.sha256}}, context);
    };
    std::unique_ptr<ArtifactLifecycle::MetadataRead> reader;
    {
        std::lock_guard<std::mutex> lock(state);
        reader = artifacts.read_metadata_locked(record, "query");
        EXPECT_THROW(publish(), std::runtime_error);
        EXPECT_EQ(transport.publications, 0u);
    }
    EXPECT_THROW(reader->manifest(), std::runtime_error);
    reader.reset();
    const lemo::ResultManifest *published = nullptr;
    {
        std::lock_guard<std::mutex> lock(state);
        publish();
        published = &*record->result_locked();
        reader = artifacts.read_metadata_locked(record, "query");
        EXPECT_THROW(publish(), std::runtime_error);
        EXPECT_EQ(transport.publications, 1u);
    }
    EXPECT_EQ(&reader->manifest(), published);
    EXPECT_EQ(reader->manifest().identity, manifest.identity);
    EXPECT_EQ(reader->manifest().outputs[0].path.string(), "/objects/attempt-port-0-part-0");
    EXPECT_EQ(artifacts.output_hashes(*reader, reader->manifest(), [] {}),
        std::vector<std::string>{digest.sha256});
    for (const auto size : {2u, 4u}) {
        fs::resize_file(source, size);
        EXPECT_THROW(artifacts.output_hashes(*reader, reader->manifest(), [] {}), std::runtime_error);
    }
    { std::ofstream out(source); out << "abc"; }
    const auto original = root / "original";
    fs::rename(source, original);
    fs::create_symlink(original, source);
    try {
        artifacts.output_hashes(*reader, reader->manifest(), [] {});
        FAIL() << "same-size symlink accepted as a published file";
    } catch (const std::runtime_error &error) {
        EXPECT_NE(std::string(error.what()).find("output size changed"), std::string::npos);
    }
    fs::remove(source);
    fs::rename(original, source);
    EXPECT_EQ(artifacts.output_hashes(*reader, reader->manifest(), [] {}),
        std::vector<std::string>{digest.sha256});
    {
        std::unique_lock<std::mutex> lock(state);
        lemo::worker_detail::CleanupClaim claim(lock, cleanup);
        EXPECT_FALSE(artifacts.remove_locked("attempt", record, true, claim, {}));
    }
    EXPECT_EQ(&reader->manifest(), published);
    // Exception unwind must release the same reader outside Worker locking.
    try {
        auto unwinding = std::move(reader);
        throw lemo::Cancelled();
    } catch (const lemo::Cancelled &) {}
    EXPECT_EQ(released, 2u);
    {
        std::unique_lock<std::mutex> lock(state);
        EXPECT_FALSE(record->has_readers_locked());
        EXPECT_THROW(publish(), std::runtime_error);
        EXPECT_EQ(transport.publications, 1u);
        lemo::worker_detail::CleanupClaim claim(lock, cleanup);
        EXPECT_TRUE(artifacts.revoke_locked("attempt"));
        EXPECT_TRUE(artifacts.remove_locked("attempt", record, true, claim, {}));
        EXPECT_FALSE(record);
    }
}
TEST_F(ResultLifecycle, ArtifactPublicationFailureDoesNotInstallManifestOrCachePin) {
    using lemo::worker_detail::ArtifactLifecycle;
    ArtifactLifecycle artifacts(root / "tasks", state, transport, [](const auto &, const auto &, const auto &, const auto &) {}, [](const auto &, auto &) {});
    auto record = std::make_shared<lemo::worker_detail::AttemptArtifacts>();
    transport.fail_publish = true;
    { std::lock_guard<std::mutex> lock(state);
      EXPECT_THROW(artifacts.publish_locked("attempt", record, {}, manifest, {{source, 0, 3, false, digest.sha256}}, std::make_shared<const lemo::LogContext>()), lemo::NetworkError);
      EXPECT_FALSE(record->result_locked());
    EXPECT_FALSE(artifacts.pin_cache_source_locked(record, manifest.identity, 0, 0, digest)); }
    transport.fail_publish = false;
    std::unique_ptr<ArtifactLifecycle::CacheSource> pin;
    { std::lock_guard<std::mutex> lock(state);
      artifacts.publish_locked("attempt", record, {}, manifest, {{source, 0, 3, false, digest.sha256}}, std::make_shared<const lemo::LogContext>());
      ASSERT_TRUE(record->result_locked());
    EXPECT_EQ(record->result_locked()->outputs[0].path.string(), "/objects/attempt-port-0-part-0");
      pin = artifacts.pin_cache_source_locked(record, manifest.identity, 0, 0, digest);
    ASSERT_TRUE(pin);
      EXPECT_TRUE(record->has_readers_locked()); }
    pin.reset();
    EXPECT_FALSE(record->has_readers_locked());
}
TEST_F(ResultLifecycle, CacheControlFencesOldEpochAndRejectedIdsThenReturnsBudget) {
    using lemo::CacheControlAction; using lemo::worker_detail::DiskCacheControl;
    DiskCacheControl cache(root / "control", transport, 3);
    std::optional<std::pair<std::string, uint64_t>> registration = std::make_pair("reg", uint64_t{7});
    const auto active = [&] { return registration; };
    const auto no_pin = [] { return std::unique_ptr<lemo::worker_detail::ArtifactLifecycle::CacheSource>{}; };
    const auto no_expose = [](const lemo::ArtifactPublication &) { ADD_FAILURE() << "unexpected exposure"; return false; };
    lemo::CacheControlRequest request; request.action = CacheControlAction::Register; request.registration = "reg";
    request.cache_id = 1; request.partition_count = 1; request.bytes = 3; request.terminal_rejection = true;
    EXPECT_EQ(cache.apply(request, active, no_pin, no_expose).state, "registered");
    EXPECT_EQ(cache.apply(request, active, no_pin, no_expose).registration_epoch, 7u);
    request.cache_id = 2;
    EXPECT_EQ(cache.apply(request, active, no_pin, no_expose).state, "rejected");
    request.cache_id = 1; request.action = CacheControlAction::Release; request.registration_epoch = 6;
    EXPECT_EQ(cache.apply(request, active, no_pin, no_expose).state, "missing");
    request.registration_epoch = 7;
    EXPECT_EQ(cache.apply(request, active, no_pin, no_expose).state, "closed");
    EXPECT_EQ(cache.apply(request, active, no_pin, no_expose).state, "closed");
    request.action = CacheControlAction::Register; request.cache_id = 2;
    EXPECT_EQ(cache.apply(request, active, no_pin, no_expose).state, "rejected");
    request.cache_id = 3;
    EXPECT_EQ(cache.apply(request, active, no_pin, no_expose).state, "registered");
    registration = std::make_pair("new", uint64_t{8}); cache.maintain(active);
    request.registration = "new"; request.cache_id = 1;
    EXPECT_EQ(cache.apply(request, active, no_pin, no_expose).state, "registered");
}

TEST_F(ResultLifecycle, DurableArchiveReplayAndDiscardRetainConfirmedRemoteReceipt) {
    unsigned deletes = 0;
    reset({[](const auto &key) { return "hdfs://warehouse/results/" + key; },
        [](const auto &, const auto &, const auto &, const auto &, bool &dispatched) { dispatched = true; },
        [&](const auto &, const auto &receipt, bool confirmed) { ++deletes;
    EXPECT_TRUE(confirmed);
    EXPECT_EQ(receipt.sha256, digest.sha256); return true; }});
    store->restore_archives(root / "journal", "worker", "hdfs://warehouse/results");
    const auto key = hold(); const auto expires = lemo::durable_metadata::now_ms() + 60000;
    const auto first = store->archive(key, expires, false);
    EXPECT_TRUE(first.confirmed());
    EXPECT_EQ(first.worker_id(), "worker");
    EXPECT_EQ(store->archive(key, expires, false).SerializeAsString(), first.SerializeAsString());
    EXPECT_THROW(store->archive(key, expires + 1, false), std::runtime_error);
    EXPECT_FALSE(store->release(key));
    EXPECT_EQ(deletes, 0u);
    store->archive(key, expires, true); reap();
    EXPECT_EQ(deletes, 1u);
    EXPECT_TRUE(fs::is_empty(root / "journal"));
    EXPECT_TRUE(store->release(key));
}
TEST_F(ResultLifecycle, BatchRenewalProtectsAllMatchingResultsDuringReaping) {
    const auto journal = root / "journal";
    fs::create_directory(journal);
    std::vector<std::string> deleted;
    reset({{}, {}, [&](const auto &uri, const auto &, bool) { deleted.push_back(uri); return true; }});
    const auto first = lemo::remote_task_key({"query", 0, 0, 0}) + "-result-0-held";
    const auto second = lemo::remote_task_key({"query", 0, 1, 0}) + "-result-0-held";
    const auto neighbor = lemo::remote_task_key({"query1", 0, 0, 0}) + "-result-0-held";
    write_record(first, 1, false);
    write_record(second, 1, false);
    write_record(neighbor, 1, false, "query1");
    store->restore_archives(journal, "worker", "hdfs://warehouse/results");
    // Retention has elapsed for all three. Only the renewed short leases protect deletion.
    store->renew_query("query", 60000);
    reap();
    EXPECT_EQ(deleted, std::vector<std::string>{"hdfs://warehouse/results/" + neighbor});
    EXPECT_TRUE(fs::exists(journal / (first + ".pb")));
    EXPECT_TRUE(fs::exists(journal / (second + ".pb")));
    EXPECT_FALSE(fs::exists(journal / (neighbor + ".pb")));
}
TEST_F(ResultLifecycle, FailedBatchRenewalDoesNotExtendAnEarlierArchive) {
    const auto journal = root / "journal";
    fs::create_directory(journal);
    unsigned deletions = 0;
    reset({{}, {}, [&](const auto &, const auto &, bool) { ++deletions; return true; }});
    for (uint32_t i = 0; i < 2; ++i) {
        const auto key = lemo::remote_task_key({"query", 0, i, 0}) + "-result-0-held";
        write_record(key, 1, i == 1);
    }
    store->restore_archives(journal, "worker", "hdfs://warehouse/results");
    EXPECT_THROW(store->renew_query("query", 60000), std::runtime_error);
    // Both records are due. A partial renewal would keep the first one alive.
    reap();
    EXPECT_EQ(deletions, 2u);
    EXPECT_TRUE(fs::is_empty(journal));
}
TEST_F(ResultLifecycle, RestoredOpaqueKeyUsesRecordedQueryIdentity) {
    const auto journal = root / "journal";
    fs::create_directory(journal);
    write_record("opaque", lemo::durable_metadata::now_ms() + 60000, false);
    store->restore_archives(journal, "worker", "hdfs://warehouse/results");
    EXPECT_THROW(store->renew_query("query1", 60000), std::runtime_error);
    EXPECT_TRUE(store->release_query("query1"));
    EXPECT_NO_THROW(store->renew_query("query", 60000));
    EXPECT_FALSE(store->release_query("query"));
}
TEST_F(ResultLifecycle, DurablePendingUploadRecoveryDeletesWithOriginalConfirmation) {
    unsigned deletes = 0;
    ResultStore::Storage storage{[](const auto &key) { return "hdfs://warehouse/results/" + key; },
        [](const auto &, const auto &, const auto &, const auto &, bool &dispatched) { dispatched = true; },
        [&](const auto &, const auto &receipt, bool confirmed) { ++deletes;
    EXPECT_TRUE(confirmed);
    EXPECT_EQ(receipt.sha256, digest.sha256); return true; }};
    reset(storage); store->restore_archives(root / "journal", "worker", "hdfs://warehouse/results"); const auto key = hold();
    EXPECT_TRUE(fs::exists(root / "journal" / (key + ".pb"))); reset(storage);
    store->restore_archives(root / "journal", "worker", "hdfs://warehouse/results"); reap();
    EXPECT_EQ(deletes, 1u);
    EXPECT_TRUE(fs::is_empty(root / "journal"));
}

}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
