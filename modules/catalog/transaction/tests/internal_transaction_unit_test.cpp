#include "gtest_runner.hpp"
#include "../src/internal_operations.hpp"
#include <map>
#include <iostream>
namespace {
using namespace lemo;
namespace fs = std::filesystem;
namespace core = lemo::internal_transaction_detail;
struct FakeCatalog {
    std::map<std::string, CatalogCommit> requests;
    std::map<std::string, WriteState> states;
    std::map<std::string, CatalogSnapshot> receipts;
    CatalogSnapshot head;
    std::vector<PublishedFile> acknowledged, fenced, groups;
    std::vector<std::string> roots;
    std::map<std::string, std::vector<std::string>> members;
    std::exception_ptr begin_error, commit_error, seal_error;
    int begins = 0, commits = 0, rebases = 0;
    bool committed_before_error = false, clear_commit_error = false;
    WriteState begin_write(const CatalogCommit &value) {
        ++begins; if (begin_error) std::rethrow_exception(begin_error);
        requests.emplace(value.request_id, value); states.emplace(value.request_id, WriteState::Prepared); return states.at(value.request_id);
    }
    std::optional<CatalogCommit> write_request(const std::string &id) { auto it = requests.find(id); return it == requests.end() ? std::nullopt : std::optional<CatalogCommit>(it->second); }
    std::optional<WriteState> write_state(const std::string &id) { auto it = states.find(id); return it == states.end() ? std::nullopt : std::optional<WriteState>(it->second); }
    std::optional<CatalogSnapshot> committed(const std::string &id) { auto it = receipts.find(id); return it == receipts.end() ? std::nullopt : std::optional<CatalogSnapshot>(it->second); }
    CatalogSnapshot load(const std::string &name, std::optional<int64_t> revision = {}) {
        EXPECT_EQ(name, head.name); if (revision) EXPECT_EQ(*revision, head.revision); return head;
    }
    WriteState rebase_write(const CatalogCommit &, const CatalogCommit &next) { ++rebases; requests[next.request_id] = next; return WriteState::Prepared; }
    void reserve_files(const std::string &, const std::vector<std::string> &) {}
    void record_published_file(const std::string &, const PublishedFile &file) { acknowledged.push_back(file); }
    bool reference_group_registered(const std::string &, const PublishedFile &file) { return members.count(file.uri) != 0; }
    void register_reference_group(const std::string &, const PublishedFile &file, const std::vector<std::string> &leaves) { members[file.uri] = leaves; }
    void seal_reference_groups(const std::string &, const std::vector<std::string> &value, const std::vector<PublishedFile> &descriptors) {
        if (seal_error) std::rethrow_exception(seal_error); roots = value; groups = descriptors;
    }
    CatalogSnapshot commit(const CatalogCommit &value) {
        ++commits;
        const CatalogSnapshot snapshot{value.table_id, value.name, value.expected_revision + 1, value.metadata_uri, value.schema};
        if (!commit_error || committed_before_error) { receipts[value.request_id] = snapshot; states[value.request_id] = WriteState::Committed; head = snapshot; }
        if (commit_error) { const auto error = commit_error; if (clear_commit_error) commit_error = {}; std::rethrow_exception(error); } return snapshot;
    }
    WriteState abort_write(const CatalogCommit &value) {
        requests.emplace(value.request_id, value);
        auto it = states.find(value.request_id); if (it != states.end() && it->second == WriteState::Committed) return WriteState::Committed;
        states[value.request_id] = WriteState::Aborted; return WriteState::Aborted;
    }
    std::vector<PublishedFile> fence_orphan_files(const std::string &) { return fenced; }
};
struct ValidatorState { std::vector<std::string> paths; bool fail = false; };
struct FakeValidator {
    std::shared_ptr<ValidatorState> state;
    void operator()(const InternalDataFile &file, const Schema &schema, const fs::path &) const {
        state->paths.push_back(file.path); EXPECT_EQ(schema, (Schema{{9, "id", {TypeKind::BigInt}, false}}));
        if (state->fail) throw std::runtime_error("injected file validation failure");
    }
};
class InternalTransactionUnit : public ::testing::Test {
protected:
    fs::path root;
    FakeCatalog catalog;
    std::shared_ptr<ValidatorState> validations = std::make_shared<ValidatorState>();
    using Transaction = core::Core<FakeCatalog, FakeValidator>;
    std::unique_ptr<Transaction> tx;
    void SetUp() override {
        auto pattern = (fs::temp_directory_path() / "lemo-internal-ut-XXXXXX").string(); const auto created = mkdtemp(pattern.data()); ASSERT_NE(created, nullptr); root = fs::canonical(created);
        tx = std::make_unique<Transaction>(catalog, root, FakeValidator{validations});
    }
    void TearDown() override { tx.reset(); if (HasFailure()) std::cerr << "Internal UT retained: " << root << '\n'; else { std::error_code error; fs::remove_all(root, error); EXPECT_FALSE(error); } }
    InternalWrite create(std::string id = "create") {
        InternalWrite value; value.operation = std::move(id); value.query = "query"; value.mode = InternalWriteMode::Create;
        value.base = {"table-id", "orders", 0, "", {{9, "id", {TypeKind::BigInt}, false}}}; return value;
    }
    CatalogSnapshot created() { const auto value = create(); tx->prepare(value); return tx->commit(value.operation); }
    InternalWrite append(const CatalogSnapshot &base, std::string id = "append") {
        const auto source = root / (id + ".source"); std::ofstream(source, std::ios::binary) << "payload";
        InternalWrite value; value.operation = id; value.query = "query"; value.mode = InternalWriteMode::Append; value.base = base;
        InternalSelectedFile file; file.identity.query_id = "query"; file.identity.stage_id = 1; file.identity.task_id = 2; file.identity.attempt_id = 3;
        file.file = {source.string(), 3, fingerprint_local_file(source)}; value.selected = {file}; return value;
    }
};
TEST_F(InternalTransactionUnit, PreparePersistsCanonicalJournalWithoutPublishingHeadAndExactReplayIsStable) {
    const auto value = create(); tx->prepare(value); EXPECT_TRUE(fs::exists(root / "operations/create/operation.txt")); EXPECT_EQ(catalog.commits, 0); EXPECT_EQ(tx->status("create"), WriteState::Prepared);
    const auto bytes = LocalFileIO{}.read_metadata((root / "operations/create/operation.txt").string()); tx->prepare(value); EXPECT_EQ(LocalFileIO{}.read_metadata((root / "operations/create/operation.txt").string()), bytes);
    auto changed = value; changed.query = "other"; EXPECT_THROW(tx->prepare(changed), std::invalid_argument); EXPECT_FALSE(fs::exists(root / "operations/create/abandon.txt"));
}
TEST_F(InternalTransactionUnit, CreateCommitSealsOnlyOwnedSnapshotAndHistoricalReceiptWinsAfterHeadMovement) {
    const auto value = create(); tx->prepare(value); const auto committed = tx->commit(value.operation);
    EXPECT_EQ(committed.table_id, "table-id"); EXPECT_EQ(committed.revision, 1); EXPECT_EQ(committed.schema, value.base.schema); EXPECT_EQ(catalog.commits, 1);
    EXPECT_EQ(catalog.roots, (std::vector<std::string>{committed.metadata_uri})); EXPECT_TRUE(catalog.groups.empty()); EXPECT_TRUE(validations->paths.empty());
    catalog.head.revision = 99; const auto replay = tx->commit(value.operation); EXPECT_EQ(replay.metadata_uri, committed.metadata_uri); EXPECT_EQ(replay.revision, 1); EXPECT_EQ(catalog.commits, 1);
}
TEST_F(InternalTransactionUnit, AppendingValidatesSourcesAndDestinationsThenSealsOneLevelManifestReferences) {
    const auto base = created(); const auto value = append(base); tx->prepare(value); tx->seal(value.operation);
    ASSERT_EQ(validations->paths.size(), 2u); EXPECT_EQ(validations->paths[0], value.selected[0].file.path); EXPECT_EQ(validations->paths[1], (root / "operations/append/data-0.parquet").string());
    ASSERT_EQ(catalog.groups.size(), 1u); EXPECT_EQ(catalog.groups[0].uri, (root / "operations/append/manifest-0.txt").string()); EXPECT_EQ(catalog.members.at(catalog.groups[0].uri), (std::vector<std::string>{(root / "operations/append/data-0.parquet").string()}));
    EXPECT_NE(std::find(catalog.roots.begin(), catalog.roots.end(), base.metadata_uri), catalog.roots.end());
    const auto committed = tx->commit(value.operation); EXPECT_EQ(committed.revision, 2); EXPECT_EQ(catalog.commits, 2);
}
TEST_F(InternalTransactionUnit, InvalidSelectedIdentityDuplicateTaskAndUnsafeSourceAreRejectedBeforeCatalogBegin) {
    const auto base = created(); auto value = append(base); const auto begins = catalog.begins;
    value.selected[0].identity.query_id = "other"; EXPECT_THROW(tx->prepare(value), std::invalid_argument); EXPECT_EQ(catalog.begins, begins);
    value = append(base); value.selected.push_back(value.selected[0]); EXPECT_THROW(tx->prepare(value), std::invalid_argument);
    value = append(base); value.selected[0].file.path = "relative"; EXPECT_THROW(tx->prepare(value), std::invalid_argument); EXPECT_EQ(catalog.begins, begins);
}
TEST_F(InternalTransactionUnit, ValidationFailureRequestsAbandonmentOnlyThroughPrepareForCommitBoundary) {
    const auto base = created(); const auto value = append(base); validations->fail = true;
    EXPECT_THROW(tx->prepare_for_commit(value), std::runtime_error); EXPECT_TRUE(fs::exists(root / "operations/append/abandon.txt")); EXPECT_EQ(catalog.commits, 1);
    validations->fail = false; EXPECT_NO_THROW(tx->seal("append"));
    auto changed = value; changed.query = "other"; fs::remove(root / "operations/append/abandon.txt");
    EXPECT_THROW(tx->prepare_for_commit(changed), std::invalid_argument); EXPECT_FALSE(fs::exists(root / "operations/append/abandon.txt"));
}
TEST_F(InternalTransactionUnit, UnknownCommitReplyDoesNotAutoReplayOrAbandonAndDurableReceiptRecovers) {
    const auto value = create(); tx->prepare_for_commit(value);
    catalog.committed_before_error = true; catalog.commit_error = std::make_exception_ptr(NetworkError("commit reply lost"));
    EXPECT_THROW(tx->commit(value.operation), NetworkError); EXPECT_EQ(catalog.commits, 1); EXPECT_FALSE(fs::exists(root / "operations/create/abandon.txt"));
    catalog.commit_error = {}; const auto replay = tx->commit(value.operation); EXPECT_EQ(replay.revision, 1); EXPECT_EQ(catalog.commits, 1); EXPECT_EQ(catalog.rebases, 0);
}
TEST_F(InternalTransactionUnit, OnlyDefiniteRevisionConflictCreatesDurableAppendRetryCandidate) {
    const auto base = created(); const auto value = append(base); tx->prepare(value);
    const auto winner_path = root / "operations/winner"; fs::create_directory(winner_path);
    InternalSnapshot winner{"table-id", "orders", "winner", base.metadata_uri, 2, base.schema, 2, {}};
    const auto winner_metadata = winner_path / "snapshot.txt"; std::ofstream(winner_metadata) << encode_internal_snapshot(winner);
    catalog.head = {"table-id", "orders", 2, winner_metadata.string(), base.schema};
    catalog.commit_error = std::make_exception_ptr(CatalogRevisionConflict("head advanced")); catalog.clear_commit_error = true;
    const auto committed = tx->commit(value.operation); EXPECT_EQ(committed.revision, 3); EXPECT_EQ(catalog.rebases, 1); EXPECT_EQ(catalog.commits, 3);
    EXPECT_TRUE(fs::exists(root / "operations/append/retry-1.txt"));
    EXPECT_EQ(tx->commit(value.operation).metadata_uri, committed.metadata_uri); EXPECT_EQ(catalog.commits, 3);
}
TEST_F(InternalTransactionUnit, OrdinaryConflictDoesNotAuthorizeAppendRefresh) {
    const auto base = created(); const auto value = append(base); tx->prepare(value);
    catalog.commit_error = std::make_exception_ptr(CatalogConflict("payload differs"));
    EXPECT_THROW(tx->commit(value.operation), CatalogConflict); EXPECT_EQ(catalog.rebases, 0); EXPECT_EQ(catalog.commits, 2);
}
TEST_F(InternalTransactionUnit, AbortPersistsBoundRequestAndLateSealCannotReviveIt) {
    const auto value = create(); tx->prepare(value); tx->abort(value.operation); EXPECT_EQ(tx->status(value.operation), WriteState::Aborted);
    EXPECT_THROW(tx->seal(value.operation), std::invalid_argument);
    EXPECT_THROW(tx->commit(value.operation), std::invalid_argument); EXPECT_EQ(catalog.commits, 0);
}
TEST_F(InternalTransactionUnit, ReclaimRequiresConfirmedAbortExactOwnedPathAndFingerprint) {
    const auto value = create(); tx->prepare(value); tx->seal(value.operation); EXPECT_THROW(tx->reclaim(value.operation), std::invalid_argument);
    tx->abort(value.operation); const auto snapshot = root / "operations/create/snapshot.txt"; const auto fingerprint = fingerprint_local_file(snapshot);
    catalog.fenced = {{(root / "foreign").string(), 0, "hash"}}; EXPECT_THROW(tx->reclaim(value.operation), std::invalid_argument); EXPECT_TRUE(fs::exists(snapshot));
    catalog.fenced = {{snapshot.string(), static_cast<int64_t>(fingerprint.bytes), "wrong"}}; EXPECT_THROW(tx->reclaim(value.operation), std::invalid_argument); EXPECT_TRUE(fs::exists(snapshot));
    catalog.fenced = {{snapshot.string(), static_cast<int64_t>(fingerprint.bytes), fingerprint.sha256}}; EXPECT_EQ(tx->reclaim(value.operation), 1u); EXPECT_EQ(tx->reclaim(value.operation), 0u); EXPECT_TRUE(fs::exists(root / "operations/create/operation.txt"));
}
TEST_F(InternalTransactionUnit, CorruptJournalAndSymlinkOperationFailWithoutCatalogMutation) {
    const auto value = create(); tx->prepare(value); const auto begins = catalog.begins;
    fs::permissions(root / "operations/create/operation.txt", fs::perms::owner_write, fs::perm_options::add);
    std::ofstream(root / "operations/create/operation.txt", std::ios::app) << "trailing"; EXPECT_THROW(tx->status("create"), std::invalid_argument); EXPECT_EQ(catalog.begins, begins);
    fs::create_directory_symlink(root / "operations/create", root / "operations/alias"); EXPECT_THROW(tx->seal("alias"), std::invalid_argument);
    EXPECT_THROW(tx->prepare(create("../escape")), std::invalid_argument);
}
struct CleanupTransaction {
    std::optional<WriteState> state = WriteState::Prepared;
    std::vector<std::string> calls;
    bool fail_abort = false, fail_reclaim = false;
    std::optional<WriteState> status(const std::string &id) { calls.push_back("status:" + id); return state; }
    void abort(const std::string &id) { calls.push_back("abort:" + id); if (fail_abort) throw NetworkError("abort unknown"); }
    uint64_t reclaim(const std::string &id) { calls.push_back("reclaim:" + id); if (fail_reclaim) throw NetworkError("reclaim unknown"); return 1; }
};
TEST_F(InternalTransactionUnit, AbandonSweepActsOnlyOnValidExplicitMarkersAndRetainsUnknownOutcomes) {
    const auto operation = root / "operations/pending"; fs::create_directory(operation); std::ofstream(operation / "abandon.txt") << "LEMO_ABANDON 1\n";
    CleanupTransaction cleanup; cleanup.fail_abort = true;
    core::sweep_abandoned(root, cleanup, [] { return false; }); EXPECT_TRUE(fs::exists(operation / "abandon.txt")); EXPECT_EQ(cleanup.calls, (std::vector<std::string>{"status:pending", "abort:pending"}));
    cleanup.calls.clear(); cleanup.fail_abort = false; cleanup.fail_reclaim = true;
    core::sweep_abandoned(root, cleanup, [] { return false; }); EXPECT_TRUE(fs::exists(operation / "abandon.txt"));
    cleanup.calls.clear(); cleanup.fail_reclaim = false;
    core::sweep_abandoned(root, cleanup, [] { return false; }); EXPECT_EQ(cleanup.calls, (std::vector<std::string>{"status:pending", "abort:pending", "reclaim:pending"})); EXPECT_FALSE(fs::exists(operation / "abandon.txt"));
}
TEST_F(InternalTransactionUnit, CommittedAbandonSweepRemovesMarkerWithoutAbortingOrReclaimingAndStopSkipsAllWork) {
    const auto operation = root / "operations/done"; fs::create_directory(operation); std::ofstream(operation / "abandon.txt") << "LEMO_ABANDON 1\n";
    CleanupTransaction cleanup; cleanup.state = WriteState::Committed;
    core::sweep_abandoned(root, cleanup, [] { return true; }); EXPECT_TRUE(cleanup.calls.empty()); EXPECT_TRUE(fs::exists(operation / "abandon.txt"));
    core::sweep_abandoned(root, cleanup, [] { return false; }); EXPECT_EQ(cleanup.calls, (std::vector<std::string>{"status:done"})); EXPECT_FALSE(fs::exists(operation / "abandon.txt"));
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
