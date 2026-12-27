#include "catalog_sqlite_fixture.hpp"
#include "../src/iceberg/sqlite_store.hpp"
#include <chrono>
#include <future>
#include <stdexcept>
namespace {
using namespace lemo::metadata;
void require_ok(const iceberg::Status &status) {
    if (!status) throw std::runtime_error(status.error().message);
}
template<class T> T take(iceberg::Result<T> result) {
    if (!result) throw std::runtime_error(result.error().message);
    return std::move(*result);
}
class IcebergStoreUnit : public lemo::test::CatalogSqliteFixture {
protected:
    std::unique_ptr<SqliteStore> store;
    CommitContext context{"operation", "payload", "table-id", "analytics", "orders"};
    void SetUp() override {
        CatalogSqliteFixture::SetUp();
        if (HasFatalFailure()) return;
        store = std::make_unique<SqliteStore>(database, "catalog", context);
        require_ok(store->InitializeSchema()); require_ok(store->Initialize());
    }
    void TearDown() override { store.reset(); CatalogSqliteFixture::TearDown(); }
    void preparing(const CommitContext &ctx) { require_ok(store->begin_write(ctx)); }
    void committing(const CommitContext &ctx) {
        preparing(ctx); require_ok(store->seal_write(ctx, "0\n")); require_ok(store->mark_committing(ctx));
    }
    SqliteStore::NdvKey pin(const std::string &id) {
        auto metadata = take(store->begin_read_transaction(id, "analytics", "orders"));
        return {id, context.table_id, metadata, "v2.0.0", 101, 100, 0, 1};
    }
    void create() { committing(context); require_ok(store->InsertTable("analytics", "orders", "/metadata/v1")); }
    CommitContext update(std::string id = "update") { auto next = context; next.operation_id = std::move(id); return next; }
};
TEST_F(IcebergStoreUnit, CompactHandoffRequiresExactTerminalStateAndSurvivesRestart) {
    const std::string digest(64,'a');
    EXPECT_FALSE(take(store->compact_handoff(context,digest)));
    committing(context);
    EXPECT_FALSE(take(store->compact_handoff(context,digest)));
    EXPECT_FALSE(take(store->handoff_receipt(context.operation_id)));
    require_ok(store->InsertTable("analytics","orders","/metadata/v1"));
    auto wrong = context;
    wrong.payload = "other";
    EXPECT_FALSE(take(store->compact_handoff(wrong,digest)));
    EXPECT_TRUE(take(store->compact_handoff(context,digest)));
    store.reset();
    store = std::make_unique<SqliteStore>(database,"catalog");
    require_ok(store->Initialize());
    EXPECT_TRUE(take(store->compact_handoff(context,digest)));
    EXPECT_FALSE(take(store->compact_handoff(context,std::string(64,'b'))));
    const auto receipt = take(store->handoff_receipt(context.operation_id));
    ASSERT_TRUE(receipt);
    EXPECT_EQ(receipt->payload,context.payload);
    EXPECT_EQ(receipt->digest,digest);
    const auto aborted = update("discarded");
    preparing(aborted);
    EXPECT_FALSE(take(store->compact_handoff(aborted,digest)));
    require_ok(store->abort_write(aborted));
    EXPECT_TRUE(take(store->compact_handoff(aborted,digest)));
    EXPECT_EQ(take(store->write_state(aborted)),"aborted");
}
TEST_F(IcebergStoreUnit, ReadinessRequiresSchemaBootstrapAndCanBeReopened) {
    const auto fresh = root / "fresh.sqlite"; SqliteStore unready(fresh, "catalog");
    EXPECT_FALSE(unready.Initialize()); require_ok(unready.InitializeSchema()); require_ok(unready.Initialize()); require_ok(unready.Initialize());
    SqliteStore reopened(database, "catalog"); require_ok(reopened.Initialize());
    EXPECT_THROW(SqliteStore("relative.sqlite", "catalog"), std::invalid_argument);
    EXPECT_THROW(SqliteStore(database, ""), std::invalid_argument);
}
TEST_F(IcebergStoreUnit, NdvSchemaUpgradePreservesExistingHeadAndPin) {
    create();
    auto key = pin("pre-upgrade");
    store.reset();
    sql("DROP TRIGGER ice_ndv_advance; DROP TRIGGER ice_ndv_drop; DROP TABLE ice_ndv");
    SqliteStore upgraded(database, "catalog");
    EXPECT_FALSE(upgraded.Initialize());
    require_ok(upgraded.InitializeSchema());
    EXPECT_FALSE(take(upgraded.lookup_ndv(key)));
    require_ok(upgraded.publish_ndv(key, {10, 42}));
    require_ok(upgraded.InitializeSchema());
    EXPECT_TRUE(take(upgraded.lookup_ndv(key)));
    EXPECT_EQ(take(upgraded.read_identity(key.transaction_id)).metadata, key.metadata);
    EXPECT_EQ(take(upgraded.GetTableMetadataLocation("analytics", "orders")), key.metadata);
}
TEST_F(IcebergStoreUnit, NdvConcurrentPublishersChooseOneImmutableResult) {
    create();
    const auto first = pin("one"), second = pin("two");
    SqliteStore peer(database, "catalog");
    require_ok(peer.Initialize());
    std::promise<void> start;
    auto ready = start.get_future().share();
    auto other = std::async(std::launch::async, [&] {
        ready.wait();
        return peer.publish_ndv(second, {10, 43});
    });
    start.set_value();
    const auto a = store->publish_ndv(first, {10, 42});
    const auto b = other.get();
    ASSERT_NE(bool(a), bool(b));
    EXPECT_EQ((a ? b : a).error().kind, iceberg::ErrorKind::kCommitFailed);
    auto saved = take(store->lookup_ndv(first));
    ASSERT_TRUE(saved);
    EXPECT_EQ(saved->value, a ? 42 : 43);
    require_ok(peer.publish_ndv(second, *saved));
}
TEST_F(IcebergStoreUnit, NdvUncommittedRowsAndInvalidValuesRemainInvisible) {
    create();
    const auto key = pin("observer");
    sqlite3 *raw = nullptr;
    ASSERT_EQ(sqlite3_open(database.c_str(), &raw), SQLITE_OK);
    std::unique_ptr<sqlite3, decltype(&sqlite3_close)> writer(raw, sqlite3_close);
    ASSERT_EQ(sqlite3_exec(raw, "BEGIN IMMEDIATE; INSERT INTO ice_ndv VALUES"
        "('catalog','table-id','/metadata/v1',101,0,1,'v2.0.0',100,10,42)", nullptr, nullptr, nullptr), SQLITE_OK);
    EXPECT_TRUE(store->whole_table_ndv_absent(key.table_id));
    EXPECT_FALSE(take(store->lookup_ndv(key)));
    ASSERT_EQ(sqlite3_exec(raw, "ROLLBACK", nullptr, nullptr, nullptr), SQLITE_OK);
    EXPECT_FALSE(take(store->lookup_ndv(key)));
    require_ok(store->publish_ndv(key, {10, 42}));
    EXPECT_TRUE(take(store->probe_ndv(key)).counts);
    sql("UPDATE ice_ndv SET ndv=42.5");
    EXPECT_FALSE(store->whole_table_ndv_absent(key.table_id));
    const auto invalid = take(store->probe_ndv(key));
    EXPECT_TRUE(invalid.current);
    EXPECT_TRUE(invalid.occupied);
    EXPECT_FALSE(invalid.counts);
    EXPECT_FALSE(take(store->lookup_ndv(key)));
    sql("PRAGMA ignore_check_constraints=ON; UPDATE ice_ndv SET ndv=101");
    EXPECT_FALSE(take(store->lookup_ndv(key)));
    sql("DROP TABLE ice_ndv");
    EXPECT_FALSE(store->whole_table_ndv_absent(key.table_id));
}
TEST_F(IcebergStoreUnit, NdvReopensUnderNewPinButNeverCrossesIdentityOrVersion) {
    create();
    auto first = pin("first");
    auto file = first;
    file.file = "/input/a.parquet";
    require_ok(store->publish_ndv(file, {0, 7}));
    EXPECT_FALSE(store->publish_ndv(file, {0, 8}));
    EXPECT_FALSE(take(store->lookup_ndv(first)));
    EXPECT_TRUE(store->whole_table_ndv_absent(first.table_id));
    require_ok(store->publish_ndv(first, {10, 42}));
    EXPECT_FALSE(store->whole_table_ndv_absent(first.table_id));
    require_ok(store->finish_read_transaction("first", "analytics", "orders", true));
    EXPECT_FALSE(take(store->lookup_ndv(first)));
    EXPECT_FALSE(store->publish_ndv(first, {10, 42}));
    store.reset();
    store = std::make_unique<SqliteStore>(database, "catalog");
    require_ok(store->Initialize());
    auto key = pin("second");
    EXPECT_FALSE(take(store->lookup_ndv(file)));
    file.transaction_id = key.transaction_id;
    auto reopened = take(store->lookup_ndv(file));
    ASSERT_TRUE(reopened);
    EXPECT_EQ(reopened->value, 7);
    EXPECT_TRUE(reopened->hll_p10.empty());
    std::string registers(1024, 0);
    registers.replace(0, 7, 7, char(1));
    require_ok(store->publish_ndv(file, {0, 7, registers}));
    EXPECT_EQ(take(store->lookup_ndv(file)).value().hll_p10, registers);
    EXPECT_FALSE(store->publish_ndv(file, {0, 7, std::string(1024, 1)}));
    EXPECT_FALSE(store->publish_ndv(file, {0, 7, std::string(1024, 56)}));
    EXPECT_FALSE(store->publish_ndv(file, {0, 7, "short"}));
    sql("UPDATE ice_file_ndv SET hll_digest=printf('%064d', 0)");
    EXPECT_TRUE(take(store->lookup_ndv(file)).value().hll_p10.empty());
    require_ok(store->publish_ndv(file, {0, 7, registers}));
    SqliteStore peer(database, "catalog");
    require_ok(peer.Initialize());
    EXPECT_EQ(take(peer.lookup_ndv(file)).value().hll_p10, registers);
    file.file = "/input/b.parquet";
    EXPECT_FALSE(take(store->lookup_ndv(file)));
    auto saved = take(store->lookup_ndv(key));
    ASSERT_TRUE(saved);
    EXPECT_EQ(saved->value, 42);
    EXPECT_EQ(saved->nulls, 10);
    for (auto member : {&SqliteStore::NdvKey::transaction_id, &SqliteStore::NdvKey::table_id,
                        &SqliteStore::NdvKey::metadata, &SqliteStore::NdvKey::version}) {
        auto changed = key;
        changed.*member += "-other";
        EXPECT_FALSE(take(store->lookup_ndv(changed)));
    }
    for (auto member : {&SqliteStore::NdvKey::snapshot, &SqliteStore::NdvKey::rows}) {
        auto changed = key;
        ++(changed.*member);
        EXPECT_FALSE(take(store->lookup_ndv(changed)));
    }
    for (auto member : {&SqliteStore::NdvKey::schema_id, &SqliteStore::NdvKey::field_id}) {
        auto changed = key;
        ++(changed.*member);
        EXPECT_FALSE(take(store->lookup_ndv(changed)));
    }
    SqliteStore other(database, "peer");
    require_ok(other.Initialize());
    EXPECT_FALSE(take(other.lookup_ndv(key)));
    EXPECT_FALSE(other.publish_ndv(key, {10, 42}));
}
TEST_F(IcebergStoreUnit, NdvConflictAndFailedInsertPreserveCommittedValues) {
    create();
    auto key = pin("scan");
    for (const auto &bad : {SqliteStore::NdvCounts{-1, 1}, {101, 0}, {0, -1}, {90, 11}, {99, 0}})
        EXPECT_FALSE(store->publish_ndv(key, bad));
    sql("CREATE TRIGGER fail_stats AFTER INSERT ON ice_ndv BEGIN SELECT RAISE(ABORT,'cache fault'); END");
    EXPECT_FALSE(store->publish_ndv(key, {10, 42}));
    EXPECT_FALSE(take(store->lookup_ndv(key)));
    sql("DROP TRIGGER fail_stats");
    require_ok(store->publish_ndv(key, {10, 42}));
    SqliteStore peer(database, "catalog");
    require_ok(peer.Initialize());
    require_ok(peer.publish_ndv(key, {10, 42}));
    EXPECT_FALSE(peer.publish_ndv(key, {10, 43}));
    EXPECT_FALSE(peer.publish_ndv(key, {11, 42}));
    auto saved = take(peer.lookup_ndv(key));
    ASSERT_TRUE(saved);
    EXPECT_EQ(saved->value, 42);
    EXPECT_EQ(saved->nulls, 10);
    ++key.field_id;
    require_ok(peer.publish_ndv(key, {100, 0}));
    auto zero = take(store->lookup_ndv(key));
    ASSERT_TRUE(zero);
    EXPECT_EQ(zero->value, 0);
}
TEST_F(IcebergStoreUnit, NdvRetirementRollsBackWithReceiptAndFencesLatePublish) {
    create();
    auto old = pin("before");
    auto file = old;
    file.file = "/input/a.parquet";
    require_ok(store->publish_ndv(file, {0, 7}));
    require_ok(store->publish_ndv(old, {10, 42}));
    auto next = update();
    committing(next);
    SqliteStore writer(database, "catalog", next);
    require_ok(writer.Initialize());
    auto advance = [&] { return writer.UpdateTableMetadataLocation("analytics", "orders", "/metadata/v2",
                                                                 old.metadata, old.metadata); };
    sql("CREATE TRIGGER fail_receipt BEFORE INSERT ON ice_commits BEGIN SELECT RAISE(ABORT,'receipt fault'); END");
    EXPECT_FALSE(advance());
    EXPECT_FALSE(store->whole_table_ndv_absent(old.table_id));
    EXPECT_TRUE(take(store->lookup_ndv(old)));
    EXPECT_TRUE(take(store->lookup_ndv(file)));
    sql("DROP TRIGGER fail_receipt");
    EXPECT_EQ(take(advance()), 1);
    EXPECT_TRUE(store->whole_table_ndv_absent(old.table_id));
    EXPECT_FALSE(take(store->lookup_ndv(old)));
    EXPECT_FALSE(store->publish_ndv(old, {10, 42}));
    EXPECT_FALSE(store->publish_ndv(file, {0, 7}));
    auto fresh = pin("after");
    auto next_file = fresh;
    next_file.file = file.file;
    EXPECT_FALSE(take(store->lookup_ndv(next_file)));
    require_ok(store->publish_ndv(next_file, {0, 8}));
    EXPECT_FALSE(take(store->lookup_ndv(fresh)));
    require_ok(store->publish_ndv(fresh, {10, 51}));
    EXPECT_FALSE(store->publish_ndv(old, {10, 42}));
    auto current = take(store->lookup_ndv(fresh));
    ASSERT_TRUE(current);
    EXPECT_EQ(current->value, 51);
}
TEST_F(IcebergStoreUnit, NdvDropRetiresEvenWithLiveHistoricalReader) {
    create();
    auto key = pin("reader");
    auto file = key;
    file.file = "/input/a.parquet";
    require_ok(store->publish_ndv(file, {0, 7}));
    require_ok(store->publish_ndv(key, {10, 42}));
    store->drop_context = SqliteStore::Drop{"drop", "catalog", "analytics", "orders", "table-id",
                                           key.metadata, "drop-payload", "purge", "", ""};
    EXPECT_EQ(take(store->DeleteTable("analytics", "orders")), 1);
    EXPECT_FALSE(take(store->lookup_ndv(key)));
    EXPECT_FALSE(store->publish_ndv(key, {10, 42}));
    EXPECT_TRUE(take(store->is_pinned(key.metadata)));
    sql("CREATE TEMP TABLE empty_cache(n INTEGER CHECK(n=0));"
        "INSERT INTO empty_cache SELECT count(*) FROM ice_ndv;"
        "INSERT INTO empty_cache SELECT count(*) FROM ice_file_ndv");
}
TEST_F(IcebergStoreUnit, NamespacePropertiesKeepNullAndEmptyDistinctAndCatalogsIsolated) {
    require_ok(store->InsertNamespaceProperty("z", "null", {})); require_ok(store->InsertNamespaceProperty("a", "empty", std::string_view{""}));
    EXPECT_EQ(take(store->ListNamespaceNames()), (std::vector<std::string>{"a", "z"}));
    const auto nulls = take(store->GetNamespaceProperties("z")); ASSERT_EQ(nulls.size(), 1u); EXPECT_FALSE(nulls[0].value);
    const auto empty = take(store->GetNamespaceProperties("a")); ASSERT_EQ(empty.size(), 1u); ASSERT_TRUE(empty[0].value); EXPECT_TRUE(empty[0].value->empty());
    EXPECT_FALSE(store->InsertNamespaceProperty("a", "empty", "other"));
    SqliteStore other(database, "other"); require_ok(other.Initialize()); EXPECT_TRUE(take(other.ListNamespaceNames()).empty());
    require_ok(store->DeleteNamespaceProperty("a", "empty")); EXPECT_TRUE(take(store->GetNamespaceProperties("a")).empty());
    EXPECT_EQ(take(store->DeleteNamespace("z")), 1); EXPECT_EQ(take(store->DeleteNamespace("z")), 0);
}
TEST_F(IcebergStoreUnit, TransactionsRollbackBothReturnedFailureAndThrownExceptionAndRejectNestedEntry) {
    const auto status = store->RunInTransaction([&]() -> iceberg::Status {
        require_ok(store->InsertNamespaceProperty("rollback", "key", "value"));
        return iceberg::InvalidArgument("injected failure");
    });
    EXPECT_FALSE(status); EXPECT_TRUE(take(store->ListNamespaceNames()).empty());
    EXPECT_THROW(store->RunInTransaction([&]() -> iceberg::Status {
        require_ok(store->InsertNamespaceProperty("throw", "key", "value")); throw std::runtime_error("injected throw");
    }), std::runtime_error);
    EXPECT_TRUE(take(store->ListNamespaceNames()).empty());
    require_ok(store->RunInTransaction([&]() -> iceberg::Status {
        EXPECT_FALSE(store->RunInTransaction([] { return iceberg::Status{}; }));
        return store->InsertNamespaceProperty("committed", "key", "value");
    }));
    EXPECT_EQ(take(store->ListNamespaceNames()), (std::vector<std::string>{"committed"}));
}
TEST_F(IcebergStoreUnit, WriteStateMachineRejectsSkippedStatesAndBindsCompleteIdentity) {
    EXPECT_FALSE(store->write_state(context)); EXPECT_FALSE(store->mark_committing(context));
    preparing(context); EXPECT_EQ(take(store->write_state(context)), "preparing");
    EXPECT_FALSE(store->mark_committing(context));
    auto changed = context; changed.payload = "other"; EXPECT_FALSE(store->begin_write(changed));
    changed = context; changed.table_id = "other"; EXPECT_FALSE(store->begin_write(changed));
    changed = context; changed.ns = "other"; EXPECT_FALSE(store->begin_write(changed));
    changed = context; changed.table = "other"; EXPECT_FALSE(store->begin_write(changed));
    require_ok(store->seal_write(context, "0\n")); EXPECT_EQ(take(store->write_state(context)), "ready");
    require_ok(store->seal_write(context, "0\n")); EXPECT_FALSE(store->seal_write(context, "different"));
    require_ok(store->mark_committing(context)); require_ok(store->mark_committing(context));
    const auto abort = store->abort_write(context); ASSERT_FALSE(abort); EXPECT_EQ(abort.error().kind, iceberg::ErrorKind::kCommitStateUnknown);
    EXPECT_EQ(take(store->write_state(context)), "committing");
}
TEST_F(IcebergStoreUnit, AbortedWriteDoesNotReviveOrAcquireObjectsAndSealCompactionUsesExactOldRecord) {
    preparing(context); require_ok(store->seal_write(context, "0\n")); require_ok(store->abort_write(context)); require_ok(store->abort_write(context));
    require_ok(store->begin_write(context)); EXPECT_EQ(take(store->write_state(context)), "aborted");
    EXPECT_FALSE(store->seal_write(context, "0\n")); EXPECT_FALSE(store->mark_committing(context)); EXPECT_FALSE(store->reserve_object(context, "/late"));
    EXPECT_FALSE(store->compact_terminal_seal(context, "wrong", "summary"));
    require_ok(store->compact_terminal_seal(context, "0\n", "summary")); EXPECT_EQ(take(store->seal_record(context)), "summary");
    SqliteStore reopened(database, "catalog", context); require_ok(reopened.Initialize()); EXPECT_EQ(take(reopened.write_state(context)), "aborted");
}
TEST_F(IcebergStoreUnit, PublicationRequiresExplicitCommittingIdentityAndRecordsImmutableReceipt) {
    EXPECT_FALSE(store->InsertTable("analytics", "orders", "/metadata/v1"));
    preparing(context); EXPECT_FALSE(store->InsertTable("analytics", "orders", "/metadata/v1"));
    require_ok(store->seal_write(context, "0\n")); require_ok(store->mark_committing(context));
    std::vector<bool> observed; store->publication_observer = [&](bool durable) { observed.push_back(durable); };
    require_ok(store->InsertTable("analytics", "orders", "/metadata/v1")); EXPECT_EQ(observed, (std::vector<bool>{false, true}));
    EXPECT_EQ(take(store->write_state(context)), "committed"); EXPECT_EQ(take(store->table_identity("analytics", "orders")), "table-id");
    const auto receipt = take(store->receipt(context)); ASSERT_TRUE(receipt); EXPECT_EQ(receipt->table_id, "table-id"); EXPECT_EQ(receipt->metadata_location, "/metadata/v1");
    EXPECT_FALSE(store->InsertTable("analytics", "orders", "/metadata/v2")); EXPECT_FALSE(store->abort_write(context));
    auto changed = context; changed.payload = "other"; EXPECT_FALSE(store->receipt(changed));
    EXPECT_EQ(take(store->GetTableMetadataLocation("analytics", "orders")), "/metadata/v1");
}
TEST_F(IcebergStoreUnit, FailedPublicationRollsBackHeadReceiptAndWriteStateAndCanRetry) {
    committing(context);
    sql("CREATE TRIGGER fail_commit BEFORE INSERT ON ice_commits BEGIN SELECT RAISE(ABORT,'commit receipt failed'); END");
    EXPECT_FALSE(store->InsertTable("analytics", "orders", "/metadata/v1"));
    EXPECT_FALSE(take(store->GetTableMetadataLocation("analytics", "orders"))); EXPECT_FALSE(take(store->receipt(context)));
    EXPECT_EQ(take(store->write_state(context)), "committing");
    sql("DROP TRIGGER fail_commit"); require_ok(store->InsertTable("analytics", "orders", "/metadata/v1"));
    EXPECT_EQ(take(store->write_state(context)), "committed");
}
TEST_F(IcebergStoreUnit, HeadCasDoesNotPublishReceiptForStaleBaseAndKeepsHistoricalIdentity) {
    create(); const auto next = update(); SqliteStore writer(database, "catalog", next); require_ok(writer.Initialize());
    committing(next);
    EXPECT_EQ(take(writer.UpdateTableMetadataLocation("analytics", "orders", "/metadata/v2", "/metadata/v1", "/stale")), 0);
    EXPECT_FALSE(take(writer.receipt(next))); EXPECT_EQ(take(writer.write_state(next)), "committing");
    EXPECT_EQ(take(writer.UpdateTableMetadataLocation("analytics", "orders", "/metadata/v2", "/metadata/v1", "/metadata/v1")), 1);
    EXPECT_EQ(take(store->GetTableMetadataLocation("analytics", "orders")), "/metadata/v2");
    EXPECT_EQ(take(store->table_versions("analytics", "orders")), (std::vector<std::string>{"/metadata/v1", "/metadata/v2"}));
    EXPECT_EQ(take(store->revision_by_id("table-id", "/metadata/v1")), 1); EXPECT_EQ(take(store->revision_by_id("table-id", "/metadata/v2")), 2);
    EXPECT_EQ(take(store->metadata_identity("analytics", "orders", "/metadata/v1")), "table-id");
    const auto old = take(store->receipt(context)); ASSERT_TRUE(old); EXPECT_EQ(old->metadata_location, "/metadata/v1");
}
TEST_F(IcebergStoreUnit, HistoricalReadsStayScopedToTheTableAcrossCatalogUpgrade) {
    create();
    // Reopen a populated pre-index catalog. Interleaved receipts of other
    // tables must not affect this table's revision numbers or pin selection.
    store.reset();
    sql("DROP INDEX ice_commits_table; DROP INDEX ice_commits_metadata;"
        "WITH RECURSIVE history(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM history WHERE n<4096) "
        "INSERT INTO ice_commits SELECT 'catalog','op-'||n,'payload','other-'||(n%64),"
        "'analytics','other_'||(n%64),'/other/'||n FROM history;"
        "INSERT INTO ice_commits VALUES('peer','operation','payload','table-id','analytics','orders','/metadata/v1')");
    store = std::make_unique<SqliteStore>(database, "catalog");
    require_ok(store->InitializeSchema());
    require_ok(store->Initialize());
    const auto next = update();
    committing(next);
    SqliteStore writer(database, "catalog", next);
    require_ok(writer.Initialize());
    ASSERT_EQ(take(writer.UpdateTableMetadataLocation("analytics", "orders", "/metadata/v2",
                                                     "/metadata/v1", "/metadata/v1")), 1);
    EXPECT_EQ(take(store->table_versions("analytics", "orders")),
              (std::vector<std::string>{"/metadata/v1", "/metadata/v2"}));
    EXPECT_EQ(take(store->revision_by_id("table-id", "/metadata/v1")), 1);
    EXPECT_EQ(take(store->revision_by_id("table-id", "/other/1")), 0);
    const auto unrelated = store->metadata_identity("analytics", "orders", "/other/1");
    ASSERT_FALSE(unrelated);
    EXPECT_EQ(unrelated.error().kind, iceberg::ErrorKind::kNotFound);
    const auto missing = store->begin_read_transaction("missing", "analytics", "orders", 3, "table-id");
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error().kind, iceberg::ErrorKind::kNotFound);
    const auto unresolved = store->read_identity("missing");
    ASSERT_FALSE(unresolved);
    EXPECT_EQ(unresolved.error().kind, iceberg::ErrorKind::kValidationFailed);

    // Record diagnostics only. No timing threshold participates in correctness.
    using Clock = std::chrono::steady_clock;
    for (int i = 0; i < 10; ++i) {
        const auto id = "history-" + std::to_string(i);
        const auto start = Clock::now();
        const auto location = take(store->begin_read_transaction(id, "analytics", "orders", 2, "table-id"));
        const auto acquired = Clock::now();
        const auto table_id = take(store->metadata_identity("analytics", "orders", location));
        const auto revision = take(store->revision_by_id(table_id, location));
        const auto described = Clock::now();
        EXPECT_EQ(location, "/metadata/v2");
        EXPECT_EQ(table_id, "table-id");
        EXPECT_EQ(revision, 2);
        EXPECT_EQ(take(store->read_identity(id)).revision, 2);
        require_ok(store->finish_read_transaction(id, "analytics", "orders", true));
        if (i == 0) continue;
        using Ns = std::chrono::nanoseconds;
        RecordProperty("acquire_ns_" + std::to_string(i),
                       std::to_string(std::chrono::duration_cast<Ns>(acquired - start).count()));
        RecordProperty("identity_ns_" + std::to_string(i),
                       std::to_string(std::chrono::duration_cast<Ns>(described - acquired).count()));
    }
    EXPECT_FALSE(take(store->is_pinned("/metadata/v2")));
    // Verify installation on upgrade without forcing production query plans.
    sql("SELECT 1 FROM ice_commits INDEXED BY ice_commits_table LIMIT 1;"
        "SELECT 1 FROM ice_commits INDEXED BY ice_commits_metadata LIMIT 1");
}
TEST_F(IcebergStoreUnit, MetadataIdentityRejectsConflictingTableIdsForTheSameVersion) {
    create();
    sql("INSERT INTO ice_commits VALUES('catalog','other-ns','payload','another-id','sales','orders','/metadata/v1')");
    EXPECT_EQ(take(store->metadata_identity("analytics", "orders", "/metadata/v1")), "table-id");
    sql("INSERT INTO ice_commits VALUES('catalog','old','payload','old-id','analytics','orders','/metadata/v1')");
    const auto ambiguous = store->metadata_identity("analytics", "orders", "/metadata/v1");
    ASSERT_FALSE(ambiguous);
    EXPECT_EQ(ambiguous.error().kind, iceberg::ErrorKind::kValidationFailed);
    EXPECT_EQ(take(store->revision_by_id("table-id", "/metadata/v1")), 1);
}
TEST_F(IcebergStoreUnit, CommitResultRequiresReceiptAndRemainsImmutableAfterReopen) {
    EXPECT_FALSE(store->save_commit_result(context, "result")); EXPECT_FALSE(take(store->commit_result(context)));
    create(); require_ok(store->save_commit_result(context, "result")); require_ok(store->save_commit_result(context, "result"));
    EXPECT_FALSE(store->save_commit_result(context, "changed")); EXPECT_EQ(take(store->commit_result(context)), "result");
    SqliteStore reopened(database, "catalog", context); require_ok(reopened.Initialize()); EXPECT_EQ(take(reopened.commit_result(context)), "result");
}
TEST_F(IcebergStoreUnit, ReadPinsFixHistoricalIdentityUntilMatchingTerminalActionAndCannotBeReused) {
    create(); EXPECT_EQ(take(store->begin_read_transaction("read", "analytics", "orders", 1, "table-id")), "/metadata/v1");
    EXPECT_TRUE(take(store->is_pinned("/metadata/v1"))); const auto identity = take(store->read_identity("read"));
    EXPECT_EQ(identity.table_id, "table-id"); EXPECT_EQ(identity.metadata, "/metadata/v1"); EXPECT_EQ(identity.revision, 1);
    EXPECT_EQ(take(store->begin_read_transaction("read", "analytics", "orders", 1, "table-id")), "/metadata/v1");
    EXPECT_FALSE(store->begin_read_transaction("read", "analytics", "orders", 2, "table-id"));
    EXPECT_FALSE(store->begin_read_transaction("read", "analytics", "orders", 1, "other"));
    EXPECT_FALSE(store->finish_read_transaction("read", "wrong", "orders", true)); EXPECT_TRUE(take(store->is_pinned("/metadata/v1")));
    require_ok(store->finish_read_transaction("read", "analytics", "orders", true)); require_ok(store->finish_read_transaction("read", "analytics", "orders", true));
    EXPECT_FALSE(take(store->is_pinned("/metadata/v1"))); EXPECT_FALSE(store->finish_read_transaction("read", "analytics", "orders", false));
    require_ok(store->compact_finished_read_pins()); EXPECT_FALSE(store->begin_read_transaction("read", "analytics", "orders"));
}
TEST_F(IcebergStoreUnit, CancelBeforeAcquirePersistsFenceWithoutInventingReadIdentity) {
    create(); EXPECT_FALSE(store->finish_read_transaction("unknown", "analytics", "orders", false));
    require_ok(store->finish_read_transaction("cancelled", "analytics", "orders", false, true));
    require_ok(store->finish_read_transaction("cancelled", "analytics", "orders", false, true));
    EXPECT_FALSE(store->read_identity("cancelled")); EXPECT_FALSE(store->begin_read_transaction("cancelled", "analytics", "orders"));
    EXPECT_FALSE(take(store->is_pinned("/metadata/v1")));
    SqliteStore reopened(database, "catalog"); require_ok(reopened.Initialize()); EXPECT_FALSE(reopened.begin_read_transaction("cancelled", "analytics", "orders"));
}
TEST_F(IcebergStoreUnit, ObjectsHaveSingleOwnerAndImmutablePublicationEvidence) {
    preparing(context); require_ok(store->reserve_object(context, "/file")); require_ok(store->reserve_object(context, "/file"));
    const auto other = update(); preparing(other); EXPECT_FALSE(store->reserve_object(other, "/file")); EXPECT_FALSE(store->acknowledge_object(other, "/file", 8, "digest"));
    require_ok(store->acknowledge_object(context, "/file", 8, "digest", "identity:17"));
    require_ok(store->acknowledge_object(context, "/file", 8, "digest", "identity:17"));
    EXPECT_FALSE(store->acknowledge_object(context, "/file", 9, "digest")); EXPECT_FALSE(store->acknowledge_object(context, "/file", 8, "changed")); EXPECT_FALSE(store->acknowledge_object(context, "/file", 8, "digest", "identity:18"));
    const auto files = take(store->objects(context)); ASSERT_EQ(files.size(), 1u); EXPECT_EQ(files[0].path, "/file"); EXPECT_EQ(files[0].bytes, 8); EXPECT_EQ(files[0].sha256, "digest"); EXPECT_EQ(files[0].gc_identity, "identity:17");
}
TEST_F(IcebergStoreUnit, ViewHeadsUseIdentityAndMetadataCasAndExcludeTablesFromSameName) {
    require_ok(store->InsertNamespaceProperty("analytics", "exists", "true"));
    EXPECT_FALSE(take(store->LoadViewHead("analytics", "view")));
    require_ok(store->PublishViewHead("analytics", "view", {"view-id", "/view/v1"}));
    EXPECT_FALSE(store->PublishViewHead("analytics", "view", {"view-id", "/view/v2"}));
    EXPECT_FALSE(store->PublishViewHead("analytics", "view", {"wrong-id", "/view/v2"}, "/view/v1"));
    EXPECT_FALSE(store->PublishViewHead("analytics", "view", {"view-id", "/view/v2"}, "/stale"));
    require_ok(store->PublishViewHead("analytics", "view", {"view-id", "/view/v2"}, "/view/v1"));
    const auto head = take(store->LoadViewHead("analytics", "view")); ASSERT_TRUE(head); EXPECT_EQ(head->view_id, "view-id"); EXPECT_EQ(head->metadata_location, "/view/v2");
    EXPECT_FALSE(store->DeleteNamespace("analytics"));
    create(); EXPECT_FALSE(store->PublishViewHead("analytics", "orders", {"other-view", "/view/v3"}));
    EXPECT_EQ(take(store->GetTableMetadataLocation("analytics", "orders")), "/metadata/v1");
    EXPECT_FALSE(store->PublishViewHead("missing", "view", {"id", "/metadata"}));
}
TEST_F(IcebergStoreUnit, RewriteCheckConsumptionUsesExactGenerationAndProbeQualificationQueuesMaintenance) {
    create(); auto checks = take(store->data_rewrite_checks("analytics", "", 1)); ASSERT_EQ(checks.size(), 1u);
    EXPECT_EQ(checks[0].table_id, "table-id"); EXPECT_EQ(checks[0].base, "/metadata/v1");
    EXPECT_EQ(take(store->count_data_rewrite_checks("analytics", "")), 1u); EXPECT_FALSE(store->data_rewrite_checks("analytics", "", 0)); EXPECT_FALSE(store->data_rewrite_checks("analytics", "", 129));
    auto stale = checks[0]; stale.base = "/stale"; require_ok(store->finish_data_rewrite_check(stale)); EXPECT_EQ(take(store->count_data_rewrite_checks("analytics", "orders")), 1u);
    require_ok(store->finish_data_rewrite_check(checks[0])); EXPECT_EQ(take(store->count_data_rewrite_checks("analytics", "")), 0u);
    auto probes = take(store->rewrite_probes()); ASSERT_EQ(probes.size(), 1u); require_ok(store->retry_rewrite_probe(probes[0]));
    require_ok(store->finish_rewrite_probe(probes[0], true)); EXPECT_TRUE(take(store->rewrite_probes()).empty());
    const auto jobs = take(store->maintenance_jobs()); ASSERT_EQ(jobs.size(), 1u); EXPECT_EQ(jobs[0].state, "queued"); EXPECT_EQ(jobs[0].base, "/metadata/v1");
}
TEST_F(IcebergStoreUnit, AttemptOwnershipTransfersOnlyAfterDefinitiveBusyAndSealDiscardsClosedLosers) {
    preparing(context); const std::string hash(64, 'a');
    require_ok(store->record_attempt(context, "/winner", "first", -1, ""));
    EXPECT_FALSE(store->record_attempt(context, "/winner", "second", -1, ""));
    require_ok(store->record_attempt(context, "/winner", "second", -1, "", "first"));
    EXPECT_FALSE(store->record_attempt(context, "/winner", "first", 8, hash));
    require_ok(store->record_attempt(context, "/winner", "second", 8, hash));
    require_ok(store->record_attempt(context, "/loser", "worker", -1, "")); require_ok(store->record_attempt(context, "/loser", "worker", 9, hash));
    EXPECT_FALSE(store->seal_write(context, "selected", {"/missing"})); EXPECT_EQ(take(store->write_state(context)), "preparing");
    require_ok(store->seal_write(context, "selected", {"/winner"}));
    const auto pending = take(store->pending_aborted_objects()); ASSERT_EQ(pending.size(), 1u); EXPECT_EQ(pending[0].object.path, "/loser");
    require_ok(store->record_aborted_object_cleanup("/loser", false)); EXPECT_EQ(take(store->pending_aborted_objects()).size(), 1u);
    require_ok(store->record_aborted_object_cleanup("/loser", true)); EXPECT_TRUE(take(store->pending_aborted_objects()).empty());
    EXPECT_FALSE(store->record_attempt(context, "/new", "worker", -1, ""));
}
TEST_F(IcebergStoreUnit, UploadInventoryAndInodeBindingAreImmutableAndAbortRecoveryKeepsVerifiedIdentity) {
    preparing(context); const std::string hash(64, 'a');
    require_ok(store->record_attempt(context, "/root", "worker", -1, ""));
    const std::vector<SqliteStore::Object> files{{"/root/p0", 7, hash}, {"/root/p1", 8, hash}};
    EXPECT_TRUE(take(store->reserve_partition_uploads("/root", "worker", files)));
    EXPECT_TRUE(take(store->reserve_partition_uploads("/root", "worker", files)));
    EXPECT_FALSE(store->record_attempt(context, "/root", "new-worker", -1, "", "worker"));
    auto changed = files; changed[1].bytes = 99; EXPECT_FALSE(store->reserve_partition_uploads("/root", "worker", changed));
    EXPECT_TRUE(take(store->bind_partition_upload_inode("/root", "worker", "/root/p0", "17")));
    EXPECT_TRUE(take(store->bind_partition_upload_inode("/root", "worker", "/root/p0", "17")));
    EXPECT_FALSE(store->bind_partition_upload_inode("/root", "worker", "/root/p0", "18"));
    EXPECT_TRUE(take(store->pending_partition_uploads()).empty()); require_ok(store->abort_write(context, true));
    auto pending = take(store->pending_partition_uploads()); ASSERT_EQ(pending.size(), 2u); EXPECT_EQ(pending[0].inode, "17");
    require_ok(store->progress_partition_upload("/root/p0", "identity:17", false));
    EXPECT_FALSE(store->progress_partition_upload("/root/p0", "identity:18", true));
    require_ok(store->progress_partition_upload("/root/p0", "identity:17", true));
    pending = take(store->pending_partition_uploads()); ASSERT_EQ(pending.size(), 1u); EXPECT_EQ(pending[0].object.path, "/root/p1");
}
TEST_F(IcebergStoreUnit, S3SingleCloseRequiresMatchingIntentWithoutInode) {
    preparing(context);
    const SqliteStore::Object file{"s3://warehouse/data/single.parquet", 7, std::string(64, 'a')};
    require_ok(store->record_attempt(context, file.path, "worker", -1, ""));
    EXPECT_FALSE(store->close_single_file_attempt(context, file, "worker"));
    ASSERT_TRUE(take(store->reserve_partition_uploads(file.path, "worker", {file})));
    auto changed = file;
    changed.sha256.assign(64, 'b');
    EXPECT_FALSE(store->close_single_file_attempt(context, changed, "worker"));
    EXPECT_FALSE(store->close_single_file_attempt(context, file, "other"));
    require_ok(store->close_single_file_attempt(context, file, "worker"));
    require_ok(store->close_single_file_attempt(context, file, "worker"));
    const auto objects = take(store->objects(context));
    ASSERT_EQ(objects.size(), 1u);
    EXPECT_EQ(objects.front().sha256, file.sha256);
    EXPECT_EQ(objects.front().bytes, file.bytes);
}
TEST_F(IcebergStoreUnit, S3PartitionCloseRequiresAllRegisteredFilesWithoutInodes) {
    preparing(context);
    const std::string root = "s3://warehouse/data/attempt-file-0.parquet";
    const std::vector<SqliteStore::Object> files{
        {root, 7, std::string(64, 'a')}, {"s3://warehouse/data/attempt-file-1.parquet", 8, std::string(64, 'b')}};
    require_ok(store->record_attempt(context, root, "worker", -1, ""));
    EXPECT_FALSE(store->close_partition_attempt(context, root, "worker", files));
    ASSERT_TRUE(take(store->reserve_partition_uploads(root, "worker", files)));
    EXPECT_FALSE(store->close_partition_attempt(context, root, "worker", {files.front()}));
    require_ok(store->close_partition_attempt(context, root, "worker", files));
    require_ok(store->validate_partition_attempt(context, root, 2));
}
TEST_F(IcebergStoreUnit, PartitionCloseRequiresWholeRegisteredInventoryAndFailureDoesNotPublishPartialFiles) {
    preparing(context); const std::string hash(64, 'a'); require_ok(store->record_attempt(context, "/root", "worker", -1, ""));
    const std::vector<SqliteStore::Object> files{{"/root/p0", 7, hash}, {"/root/p1", 8, hash}};
    EXPECT_TRUE(take(store->reserve_partition_uploads("/root", "worker", files)));
    auto changed = files; changed[1].sha256.assign(64, 'b'); EXPECT_FALSE(store->close_partition_attempt(context, "/root", "worker", changed));
    EXPECT_EQ(take(store->objects(context)).size(), 1u); EXPECT_FALSE(store->validate_partition_attempt(context, "/root", 2));
    require_ok(store->close_partition_attempt(context, "/root", "worker", files)); require_ok(store->close_partition_attempt(context, "/root", "worker", files));
    require_ok(store->validate_partition_attempt(context, "/root", 2)); EXPECT_FALSE(store->validate_partition_attempt(context, "/root", 1));
    EXPECT_EQ(take(store->objects(context)).size(), 3u); EXPECT_TRUE(take(store->pending_partition_uploads()).empty());
}
TEST_F(IcebergStoreUnit, DropFencesPendingWritesAndDoesNotForgetReadersOrImmutableReceipts) {
    preparing(context); require_ok(store->reserve_object(context, "/data")); require_ok(store->acknowledge_object(context, "/data", 7, std::string(64, 'a'))); create();
    const auto pending = update(); preparing(pending);
    store->drop_context = SqliteStore::Drop{"drop", "catalog", "analytics", "orders", "table-id", "/metadata/v1", "drop-payload", "purge", "", ""};
    EXPECT_FALSE(store->DeleteTable("analytics", "orders")); EXPECT_TRUE(take(store->TableExists("analytics", "orders")));
    require_ok(store->abort_write(pending)); take(store->begin_read_transaction("read", "analytics", "orders"));
    EXPECT_EQ(take(store->DeleteTable("analytics", "orders")), 1); EXPECT_FALSE(take(store->TableExists("analytics", "orders")));
    const auto job = take(store->drop_job("drop")); ASSERT_TRUE(job); EXPECT_EQ(job->state, "waiting_readers"); EXPECT_TRUE(take(store->drop_readers(*job)));
    EXPECT_TRUE(take(store->receipt(context)).has_value()); EXPECT_FALSE(store->stage_drop_paths(*job, {"/unknown"}));
    require_ok(store->finish_read_transaction("read", "analytics", "orders", false)); EXPECT_FALSE(take(store->drop_readers(*job)));
    require_ok(store->seal_drop_plan(*job, {"/data"})); auto objects = take(store->drop_objects(*job)); ASSERT_EQ(objects.size(), 1u); EXPECT_EQ(objects[0].path, "/data");
    require_ok(store->retry_drop_object(*job, "/data", "storage unavailable")); EXPECT_EQ(take(store->drop_objects(*job)).size(), 1u);
    require_ok(store->complete_drop(*job)); EXPECT_EQ(take(store->pending_drops()).size(), 1u);
    require_ok(store->finish_drop_object(*job, "/data")); require_ok(store->complete_drop(*job)); EXPECT_TRUE(take(store->pending_drops()).empty());
    const auto done = take(store->drop_job("drop")); ASSERT_TRUE(done);
    EXPECT_EQ(done->state, "done");
}
TEST_F(IcebergStoreUnit, SqlDropAbortBeforeAdmissionPreventsLateIrreversibleDirectoryChange) {
    create(); EXPECT_TRUE(take(store->sql_drop_aborted("drop", true))); EXPECT_TRUE(take(store->sql_drop_aborted("drop")));
    store->drop_context = SqliteStore::Drop{"drop", "catalog", "analytics", "orders", "table-id", "/metadata/v1", "payload", "retain", "", ""};
    EXPECT_FALSE(store->DeleteTable("analytics", "orders")); EXPECT_TRUE(take(store->TableExists("analytics", "orders"))); EXPECT_FALSE(take(store->drop_job("drop")));
    EXPECT_FALSE(store->RenameTable("analytics", "orders", "analytics", "renamed"));
}
TEST_F(IcebergStoreUnit, GcGenerationRequiresPublishedPlanAndConfirmedOwnershipBeforePermanentFence) {
    preparing(context); require_ok(store->reserve_object(context, "/data")); require_ok(store->acknowledge_object(context, "/data", 7, std::string(64, 'a'))); create();
    const auto maintenance = update("expire"); SqliteStore writer(database, "catalog", maintenance); require_ok(writer.Initialize());
    require_ok(writer.enqueue_maintenance(maintenance, "/metadata/v1")); require_ok(writer.seal_write(maintenance, "0\n")); require_ok(writer.mark_committing(maintenance));
    require_ok(writer.seal_gc_generation(maintenance, "/metadata/v2", {"/data", "/unknown"}, {"/metadata/v1"}));
    EXPECT_TRUE(take(writer.gc_objects("expire")).empty()); EXPECT_FALSE(writer.fence_gc("expire", "/data"));
    EXPECT_EQ(take(writer.UpdateTableMetadataLocation("analytics", "orders", "/metadata/v2", "/metadata/v1", "/metadata/v1")), 1);
    EXPECT_FALSE(take(writer.version_readable("/metadata/v1"))); EXPECT_EQ(take(writer.gc_objects("expire")).size(), 2u);
    EXPECT_FALSE(writer.fence_gc("expire", "/unknown")); require_ok(writer.fence_gc("expire", "/data"));
    const auto late = update("late"); preparing(late); EXPECT_FALSE(store->reserve_object(late, "/data"));
    require_ok(writer.finish_gc_object("expire", "/data")); require_ok(writer.checkpoint_gc("expire", "/data"));
    const auto published_jobs = take(writer.maintenance_jobs()); ASSERT_EQ(published_jobs.size(), 1u);
    EXPECT_EQ(published_jobs[0].state, "published");
    require_ok(writer.finish_gc_object("expire", "/unknown")); require_ok(writer.checkpoint_gc("expire", "/unknown")); EXPECT_TRUE(take(writer.maintenance_jobs()).empty());
    const auto done_jobs = take(writer.maintenance_jobs(false)); ASSERT_EQ(done_jobs.size(), 1u);
    EXPECT_EQ(done_jobs[0].state, "done");
}
TEST_F(IcebergStoreUnit, SchemaClientReceiptsPreserveBinaryPayloadAndBoundPendingBudgetUntilAcknowledged) {
    SqliteStore::SchemaClient client{"schema-op", "origin", "mapping", "source", std::string("binary\0request", 14), "", "payload"};
    require_ok(store->prepare_schema_client(nullptr, client)); require_ok(store->prepare_schema_client(nullptr, client));
    auto rows = take(store->schema_clients("origin", "")); ASSERT_EQ(rows.size(), 1u); EXPECT_EQ(rows[0].request, client.request); EXPECT_EQ(rows[0].payload, "payload");
    auto changed = client; changed.source = "other"; EXPECT_FALSE(store->prepare_schema_client(nullptr, changed));
    require_ok(store->acknowledge_schema_client("origin", "schema-op")); EXPECT_TRUE(take(store->schema_clients("origin", "")).empty()); EXPECT_EQ(take(store->schema_clients("origin", "schema-op")).size(), 1u);
    auto oversized = client; oversized.operation = "oversized"; oversized.request.assign(256 * 1024, 'x'); EXPECT_FALSE(store->prepare_schema_client(nullptr, oversized));
    EXPECT_TRUE(take(store->schema_clients("origin", "")).empty());
}
TEST_F(IcebergStoreUnit, DefaultAndExplicitEmptySchemaClientFiltersReturnOnlyPendingOriginReceipts) {
    SqliteStore::SchemaClient pending{"pending", "origin", "mapping", "source", "request", "", "payload"};
    auto acknowledged = pending; acknowledged.operation = "acknowledged";
    auto foreign = pending; foreign.operation = "foreign"; foreign.origin = "other-origin";
    require_ok(store->prepare_schema_client(nullptr, pending));
    require_ok(store->prepare_schema_client(nullptr, acknowledged));
    require_ok(store->prepare_schema_client(nullptr, foreign));
    require_ok(store->acknowledge_schema_client("origin", "acknowledged"));
    // Omitted, null-backed and non-null-backed empty views are the same text filter.
    for (const auto operation : {std::string_view{}, std::string_view{""}}) {
        const auto rows = take(store->schema_clients("origin", operation));
        ASSERT_EQ(rows.size(), 1u); EXPECT_EQ(rows[0].operation, "pending");
        EXPECT_TRUE(rows[0].base.empty());
    }
    const auto rows = take(store->schema_clients("origin"));
    ASSERT_EQ(rows.size(), 1u); EXPECT_EQ(rows[0].operation, "pending");
    const auto historical = take(store->schema_clients("origin", "acknowledged"));
    ASSERT_EQ(historical.size(), 1u); EXPECT_EQ(historical[0].operation, "acknowledged");
    EXPECT_TRUE(take(store->schema_clients("origin", "missing")).empty());
    EXPECT_TRUE(take(store->schema_clients("origin", "foreign")).empty());
    require_ok(store->acknowledge_schema_client("origin", "pending"));
    EXPECT_TRUE(take(store->schema_clients("origin")).empty());
    const auto other = take(store->schema_clients("other-origin"));
    ASSERT_EQ(other.size(), 1u); EXPECT_EQ(other[0].operation, "foreign");
}
TEST_F(IcebergStoreUnit, QueryOnlyReaderNeverMutatesExistingStoreState) {
    create(); SqliteStore reader(database, "catalog"); require_ok(reader.Initialize()); require_ok(reader.enable_query_only());
    EXPECT_EQ(take(reader.table_identity("analytics", "orders")), "table-id");
    EXPECT_FALSE(reader.InsertNamespaceProperty("other", "key", "value")); EXPECT_EQ(take(reader.GetTableMetadataLocation("analytics", "orders")), "/metadata/v1");
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
