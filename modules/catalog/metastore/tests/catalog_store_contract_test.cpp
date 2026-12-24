#include "gtest_runner.hpp"
#include "lemo/catalog/catalog.hpp"
#include <sqlite3.h>
#include <cstdlib>
#include <limits>
#include <iostream>
#include <memory>

namespace {
using namespace lemo;
namespace fs = std::filesystem;
const std::string digest(64, 'a');

class CatalogStoreContract : public ::testing::Test {
protected:
    fs::path directory;
    fs::path database;
    std::unique_ptr<CatalogStore> store;

    void SetUp() override {
        auto pattern = (fs::temp_directory_path() / "lemo-catalog-ut-XXXXXX").string();
        const auto created = mkdtemp(pattern.data());
        ASSERT_NE(created, nullptr);
        directory = created;
        database = directory / "catalog.sqlite";
        store = std::make_unique<CatalogStore>(database);
    }
    void TearDown() override {
        store.reset();
        if (HasFailure()) {
            std::cerr << "Catalog UT database retained: " << database << '\n';
        } else if (!directory.empty()) {
            std::error_code error;
            fs::remove_all(directory, error);
            EXPECT_FALSE(error) << error.message();
        }
    }
    CatalogCommit request(std::string id = "write", int64_t revision = 0) const {
        return {id, "table-id", "orders", revision, "/metadata/" + id,
                {{7, "key", {LogicalTypeId::BigInt}, false}, {2, "amount", {LogicalTypeId::Decimal, 12, 3}, true}}};
    }
    void sql(const std::string &command) const {
        sqlite3 *raw = nullptr;
        if (sqlite3_open(database.c_str(), &raw) != SQLITE_OK) {
            if (raw) sqlite3_close(raw);
            throw std::runtime_error("test database open failed");
        }
        std::unique_ptr<sqlite3, decltype(&sqlite3_close)> connection(raw, sqlite3_close);
        char *message = nullptr;
        const auto status = sqlite3_exec(raw, command.c_str(), nullptr, nullptr, &message);
        const std::string detail = message ? message : "";
        sqlite3_free(message);
        if (status != SQLITE_OK) throw std::runtime_error("test SQL: " + detail);
    }
    void expect_request(const CatalogCommit &expected) const {
        const auto actual = store->write_request(expected.request_id);
        ASSERT_TRUE(actual);
        EXPECT_EQ(actual->request_id, expected.request_id);
        EXPECT_EQ(actual->table_id, expected.table_id);
        EXPECT_EQ(actual->name, expected.name);
        EXPECT_EQ(actual->expected_revision, expected.expected_revision);
        EXPECT_EQ(actual->metadata_uri, expected.metadata_uri);
        EXPECT_EQ(actual->schema, expected.schema);
    }
    void publish(const CatalogCommit &value) const {
        store->reserve_files(value.request_id, {value.metadata_uri});
        store->record_published_file(value.request_id, {value.metadata_uri, 17, digest});
        store->seal_references(value.request_id, {value.metadata_uri});
    }
};

TEST_F(CatalogStoreContract, WriteRequestPreservesQuotedIdentitySchemaOrderAndTerminalStates) {
    auto value = request("write \"quoted\" \\ id");
    value.table_id = "table ' \" \\";
    value.name = "orders \" \\";
    value.schema[0].name = "key \" \\";
    EXPECT_FALSE(store->write_request(value.request_id));
    EXPECT_EQ(store->begin_write(value), WriteState::Prepared);
    expect_request(value);
    store = std::make_unique<CatalogStore>(database);
    expect_request(value);
    store->commit(value);
    expect_request(value);
    EXPECT_EQ(store->abort_write(value), WriteState::Committed);
    auto aborted = request("aborted");
    aborted.table_id = "other-table";
    aborted.name = "other-name";
    EXPECT_EQ(store->abort_write(aborted), WriteState::Aborted);
    expect_request(aborted);
    store = std::make_unique<CatalogStore>(database);
    expect_request(aborted);
    EXPECT_EQ(store->write_state(aborted.request_id), WriteState::Aborted);
}

TEST_F(CatalogStoreContract, LegacyCommitHasReceiptWithoutInventingWriteRequest) {
    const auto value = request();
    store->commit(value);
    EXPECT_FALSE(store->write_request(value.request_id));
    EXPECT_EQ(store->write_state(value.request_id), WriteState::Committed);
    EXPECT_EQ(store->begin_write(value), WriteState::Committed);
    EXPECT_EQ(store->abort_write(value), WriteState::Committed);
    EXPECT_FALSE(store->write_request(value.request_id));
}

TEST_F(CatalogStoreContract, CorruptStoredPayloadFailsClosedWithoutChangingDurableState) {
    const auto value = request();
    store->begin_write(value);
    // Corruption is injected only into this fixture's database; no production hook.
    sql("UPDATE write_intents SET payload='truncated'");
    EXPECT_THROW(store->write_request(value.request_id), std::runtime_error);
    EXPECT_EQ(store->write_state(value.request_id), WriteState::Prepared);
    EXPECT_FALSE(store->committed(value.request_id));
    EXPECT_THROW(store->begin_write(value), CatalogConflict);
}

TEST_F(CatalogStoreContract, NoncanonicalStoredPayloadIsNotAcceptedAsEquivalentRequest) {
    const auto value = request();
    store->begin_write(value);
    sql("UPDATE write_intents SET payload=payload || ' '");
    EXPECT_THROW(store->write_request(value.request_id), std::runtime_error);
    EXPECT_EQ(store->write_state(value.request_id), WriteState::Prepared);
}

TEST_F(CatalogStoreContract, FailedCommitRollsBackSnapshotColumnsHeadReceiptAndIntentTogether) {
    const auto initial = request("initial");
    store->commit(initial);
    const auto next = request("next", 1);
    store->begin_write(next);
    // The receipt is written after the new snapshot, columns and head update.
    sql("CREATE TRIGGER fail_receipt BEFORE INSERT ON commits "
        "WHEN NEW.request_id='next' BEGIN SELECT RAISE(ABORT,'injected receipt failure'); END");
    try {
        store->commit(next);
        FAIL() << "receipt trigger did not interrupt commit";
    } catch (const std::runtime_error &error) {
        EXPECT_NE(std::string(error.what()).find("injected receipt failure"), std::string::npos);
    }
    EXPECT_EQ(store->load(next.name).revision, 1);
    EXPECT_EQ(store->load(next.name).metadata_uri, initial.metadata_uri);
    EXPECT_THROW(store->load(next.name, 2), std::runtime_error);
    EXPECT_FALSE(store->committed(next.request_id));
    EXPECT_EQ(store->write_state(next.request_id), WriteState::Prepared);
    expect_request(next);
    store = std::make_unique<CatalogStore>(database);
    EXPECT_EQ(store->load(next.name).schema, initial.schema);
    sql("DROP TRIGGER fail_receipt");
    EXPECT_EQ(store->commit(next).revision, 2);
    EXPECT_EQ(store->load(next.name, 2).schema, next.schema);
    EXPECT_EQ(store->write_state(next.request_id), WriteState::Committed);
    EXPECT_EQ(store->load(next.name, 1).metadata_uri, initial.metadata_uri);
}

TEST_F(CatalogStoreContract, RebaseClearsOnlySealAndPreservesOwnedPublicationEvidence) {
    store->commit(request("initial"));
    auto previous = request("pending", 1);
    store->begin_write(previous);
    publish(previous);
    store->commit(request("winner", 1));
    auto next = previous;
    next.expected_revision = 2;
    next.metadata_uri = "/metadata/rebased";
    EXPECT_EQ(store->rebase_write(previous, next), WriteState::Prepared);
    expect_request(next);
    EXPECT_FALSE(store->reference_index(next.request_id));
    EXPECT_EQ(store->owned_files(next.request_id), std::vector<std::string>{previous.metadata_uri});
    const auto files = store->published_files(next.request_id);
    ASSERT_EQ(files.size(), 1u);
    EXPECT_EQ(files[0].uri, previous.metadata_uri);
    EXPECT_EQ(files[0].bytes, 17);
    EXPECT_EQ(files[0].sha256, digest);
    EXPECT_THROW(store->commit(previous), CatalogConflict);
    publish(next);
    EXPECT_EQ(store->commit(next).revision, 3);
    EXPECT_EQ(store->rebase_write(previous, next), WriteState::Committed);
    store = std::make_unique<CatalogStore>(database);
    expect_request(next);
    EXPECT_EQ(store->load(next.name).metadata_uri, next.metadata_uri);
}

TEST_F(CatalogStoreContract, InvalidRebaseTransitionsPreserveOriginalPayloadAndSeal) {
    store->commit(request("initial"));
    const auto previous = request("pending", 1);
    store->begin_write(previous);
    publish(previous);
    store->commit(request("winner", 1));
    auto valid = previous;
    valid.expected_revision = 2;
    valid.metadata_uri = "/metadata/rebased";
    std::vector<CatalogCommit> invalid;
    auto changed = valid; changed.request_id = "other"; invalid.push_back(changed);
    changed = valid; changed.table_id = "other"; invalid.push_back(changed);
    changed = valid; changed.name = "other"; invalid.push_back(changed);
    changed = valid; changed.schema[0].nullable = true; invalid.push_back(changed);
    changed = valid; changed.expected_revision = 1; invalid.push_back(changed);
    changed = valid; changed.expected_revision = 0; invalid.push_back(changed);
    changed = valid; changed.metadata_uri = previous.metadata_uri; invalid.push_back(changed);
    changed = valid; changed.expected_revision = 3; invalid.push_back(changed);
    for (const auto &candidate : invalid) {
        SCOPED_TRACE(candidate.request_id + ":" + candidate.metadata_uri + ":" + std::to_string(candidate.expected_revision));
        EXPECT_THROW(store->rebase_write(previous, candidate), std::runtime_error);
        expect_request(previous);
        const auto index = store->reference_index(previous.request_id);
        ASSERT_TRUE(index);
        EXPECT_EQ(index->roots, std::vector<std::string>{previous.metadata_uri});
        EXPECT_EQ(store->write_state(previous.request_id), WriteState::Prepared);
    }
    EXPECT_EQ(store->rebase_write(previous, valid), WriteState::Prepared);
    EXPECT_EQ(store->abort_write(valid), WriteState::Aborted);
    EXPECT_EQ(store->rebase_write(previous, valid), WriteState::Aborted);
    EXPECT_THROW(store->commit(valid), CatalogConflict);
}

TEST_F(CatalogStoreContract, RebaseRejectsChangedHistoricalSchemaEvenWhenHeadRevisionExists) {
    store->commit(request("initial"));
    const auto previous = request("pending", 1);
    store->begin_write(previous);
    auto winner = request("winner", 1);
    winner.schema[0].nullable = true;
    store->commit(winner);
    auto next = previous;
    next.expected_revision = 2;
    next.metadata_uri = "/metadata/rebased";
    EXPECT_THROW(store->rebase_write(previous, next), CatalogConflict);
    expect_request(previous);
    EXPECT_EQ(store->load(previous.name).schema, winner.schema);
}

TEST_F(CatalogStoreContract, RebaseCanRecoverAbsentIntentButCannotReviveAbortedPreviousCandidate) {
    store->commit(request("initial"));
    store->commit(request("winner", 1));
    const auto previous = request("pending", 1);
    auto next = previous;
    next.expected_revision = 2;
    next.metadata_uri = "/metadata/rebased";
    EXPECT_FALSE(store->write_request(previous.request_id));
    EXPECT_EQ(store->rebase_write(previous, next), WriteState::Prepared);
    expect_request(next);
    EXPECT_FALSE(store->reference_index(next.request_id));
    EXPECT_TRUE(store->owned_files(next.request_id).empty());
    auto aborted = request("aborted", 1);
    store->abort_write(aborted);
    auto replacement = aborted;
    replacement.expected_revision = 2;
    replacement.metadata_uri = "/metadata/aborted-rebased";
    EXPECT_THROW(store->rebase_write(aborted, replacement), CatalogConflict);
    expect_request(aborted);
    EXPECT_EQ(store->write_state(aborted.request_id), WriteState::Aborted);
}

TEST_F(CatalogStoreContract, FailedGroupMemberInsertRollsBackDescriptorAndEarlierMembers) {
    const auto value = request();
    store->begin_write(value);
    const PublishedFile group{"/group", 9, digest};
    store->reserve_files(value.request_id, {group.uri});
    store->record_published_file(value.request_id, group);
    sql("CREATE TRIGGER fail_member BEFORE INSERT ON reference_group_members "
        "WHEN NEW.leaf='/z-fail' BEGIN SELECT RAISE(ABORT,'injected member failure'); END");
    try {
        store->register_reference_group(value.request_id, group, {"/a-first", "/z-fail"});
        FAIL() << "member trigger did not interrupt registration";
    } catch (const std::runtime_error &error) {
        EXPECT_NE(std::string(error.what()).find("injected member failure"), std::string::npos);
    }
    EXPECT_FALSE(store->reference_group_registered(value.table_id, group));
    sql("DROP TRIGGER fail_member");
    // A different closure proves no partial descriptor/members survived.
    store->register_reference_group(value.request_id, group, {"/replacement"});
    EXPECT_TRUE(store->reference_group_registered(value.table_id, group));
    EXPECT_THROW(store->register_reference_group(value.request_id, group, {"/a-first", "/replacement"}), CatalogConflict);
}

TEST_F(CatalogStoreContract, InvalidIdentifiersUrisAndRevisionsDoNotCreateIntents) {
    const auto valid = request();
    std::vector<CatalogCommit> invalid;
    auto value = valid; value.request_id.clear(); invalid.push_back(value);
    value = valid; value.table_id = std::string("bad\0id", 6); invalid.push_back(value);
    value = valid; value.name.assign(16385, 'x'); invalid.push_back(value);
    value = valid; value.expected_revision = -1; invalid.push_back(value);
    value = valid; value.expected_revision = std::numeric_limits<int64_t>::max(); invalid.push_back(value);
    for (const auto &candidate : invalid) {
        EXPECT_THROW(store->begin_write(candidate), std::runtime_error);
    }
    value = valid; value.schema.clear();
    EXPECT_THROW(store->begin_write(value), std::invalid_argument);
    EXPECT_FALSE(store->write_state(valid.request_id));
    EXPECT_EQ(store->begin_write(valid), WriteState::Prepared);
    for (const std::string uri : {"relative", "/metadata/../bad", "file://relative"}) {
        EXPECT_THROW(store->reserve_files(valid.request_id, {uri}), std::runtime_error);
    }
    EXPECT_TRUE(store->owned_files(valid.request_id).empty());
    EXPECT_THROW(store->reference_index("missing"), std::runtime_error);
    EXPECT_THROW(store->snapshot_reference_index(valid.table_id, 0), std::runtime_error);
    EXPECT_THROW(store->snapshot_reference_index(valid.table_id, 1), std::runtime_error);
    EXPECT_FALSE(store->committed("missing"));
}

TEST_F(CatalogStoreContract, CumulativeReservationByteLimitRollsBackTheWholeNewBatch) {
    const auto value = request();
    store->begin_write(value);
    const std::string long_prefix = "/" + std::string(16000, 'x');
    std::vector<std::string> first;
    for (int i = 0; i < 65; ++i) first.push_back(long_prefix + std::to_string(i));
    store->reserve_files(value.request_id, first);
    auto before = store->owned_files(value.request_id);
    ASSERT_EQ(before.size(), 65u);
    EXPECT_THROW(store->reserve_files(value.request_id, {"/a-inserted-first", long_prefix + "extra"}), std::runtime_error);
    EXPECT_EQ(store->owned_files(value.request_id), before);
    auto other = request("other"); other.table_id = "other"; other.name = "other";
    store->begin_write(other);
    EXPECT_NO_THROW(store->reserve_files(other.request_id, {"/a-inserted-first"}));
    EXPECT_NO_THROW(store->reserve_files(value.request_id, first));
}

TEST_F(CatalogStoreContract, FailedBackfillLeavesNoPartialHistoricalIndexAndCanRetry) {
    const auto value = request();
    store->commit(value);
    auto owner = request("owner"); owner.table_id = "owner"; owner.name = "owner";
    store->begin_write(owner);
    store->reserve_files(owner.request_id, {"/z-uncommitted"});
    EXPECT_THROW(store->backfill_references(value.table_id, 1, value.metadata_uri,
                 {"/a-valid", value.metadata_uri, "/z-uncommitted"}), CatalogConflict);
    EXPECT_FALSE(store->snapshot_reference_index(value.table_id, 1));
    store = std::make_unique<CatalogStore>(database);
    EXPECT_FALSE(store->snapshot_reference_index(value.table_id, 1));
    store->backfill_references(value.table_id, 1, value.metadata_uri, {value.metadata_uri});
    const auto index = store->snapshot_reference_index(value.table_id, 1);
    ASSERT_TRUE(index);
    EXPECT_EQ(index->roots, std::vector<std::string>{value.metadata_uri});
    EXPECT_THROW(store->backfill_references(value.table_id, 1, "/wrong", {"/wrong"}), CatalogConflict);
    EXPECT_THROW(store->backfill_references(value.table_id, 1, value.metadata_uri,
                 {value.metadata_uri, "/extra"}), CatalogConflict);
    const auto retained = store->snapshot_reference_index(value.table_id, 1);
    ASSERT_TRUE(retained);
    EXPECT_EQ(retained->roots, index->roots);
}

TEST_F(CatalogStoreContract, GroupRegistrationRequiresExactPublicationAndRejectsNesting) {
    const auto value = request();
    store->begin_write(value);
    store->reserve_files(value.request_id, {"/group", "/second"});
    const PublishedFile group{"/group", 9, digest};
    EXPECT_THROW(store->register_reference_group(value.request_id, group, {"/leaf"}), std::runtime_error);
    EXPECT_FALSE(store->reference_group_registered(value.table_id, group));
    store->record_published_file(value.request_id, group);
    auto wrong = group; wrong.bytes = 10;
    EXPECT_THROW(store->register_reference_group(value.request_id, wrong, {"/leaf"}), CatalogConflict);
    EXPECT_FALSE(store->reference_group_registered(value.table_id, group));
    store->register_reference_group(value.request_id, group, {"/leaf"});
    EXPECT_TRUE(store->reference_group_registered(value.table_id, group));
    EXPECT_THROW(store->reference_group_registered("other", group), CatalogConflict);
    EXPECT_THROW(store->reference_group_registered(value.table_id, wrong), CatalogConflict);
    const PublishedFile second{"/second", 9, digest};
    store->record_published_file(value.request_id, second);
    EXPECT_THROW(store->register_reference_group(value.request_id, second, {group.uri}), std::runtime_error);
    EXPECT_FALSE(store->reference_group_registered(value.table_id, second));
    EXPECT_THROW(store->register_reference_group(value.request_id, group, {group.uri}), std::runtime_error);
    EXPECT_NO_THROW(store->register_reference_group(value.request_id, second, {"/other-leaf"}));
}

TEST_F(CatalogStoreContract, GroupSealDescriptorFailureLeavesNoPartialSealAndRetryPersistsHierarchy) {
    const auto value = request();
    store->begin_write(value);
    store->reserve_files(value.request_id, {value.metadata_uri, "/group"});
    store->record_published_file(value.request_id, {value.metadata_uri, 17, digest});
    const PublishedFile group{"/group", 9, digest};
    store->record_published_file(value.request_id, group);
    store->register_reference_group(value.request_id, group, {"/leaf"});
    auto wrong = group; wrong.sha256.assign(64, 'b');
    EXPECT_THROW(store->seal_reference_groups(value.request_id, {value.metadata_uri}, {wrong}), CatalogConflict);
    EXPECT_FALSE(store->reference_index(value.request_id));
    EXPECT_THROW(store->seal_reference_groups(value.request_id, {value.metadata_uri}, {group, group}), std::runtime_error);
    EXPECT_FALSE(store->reference_index(value.request_id));
    store->seal_reference_groups(value.request_id, {value.metadata_uri}, {group});
    EXPECT_THROW(store->seal_references(value.request_id, {"/group", value.metadata_uri}), CatalogConflict);
    store->commit(value);
    store = std::make_unique<CatalogStore>(database);
    const auto index = store->snapshot_reference_index(value.table_id, 1);
    ASSERT_TRUE(index);
    EXPECT_EQ(index->roots, (std::vector<std::string>{"/group", value.metadata_uri}));
    ASSERT_EQ(index->groups.size(), 1u);
    EXPECT_EQ(index->groups[0].uri, group.uri);
    EXPECT_EQ(index->groups[0].bytes, group.bytes);
    EXPECT_EQ(index->groups[0].sha256, group.sha256);
    EXPECT_NO_THROW(store->seal_reference_groups(value.request_id, {value.metadata_uri}, {group}));
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
