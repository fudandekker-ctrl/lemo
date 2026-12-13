#include "gtest_runner.hpp"
#include "../../transaction/src/iceberg/view_publication_operations.hpp"
namespace {
using namespace lemo::metadata;
struct FakeWarehouse {
    std::vector<std::string> *events;
    std::string location, bytes;
    bool fail = false;
    void publish_bytes(const std::string &uri, std::string_view value) {
        events->push_back("write"); location = uri; bytes = value;
        if (fail) throw std::runtime_error("publication uncertain");
    }
};
struct FakeViewStore {
    std::vector<std::string> *events;
    std::optional<SqliteStore::ViewHead> head;
    bool table_exists = false, namespace_exists = true, unknown = false, install = true;
    int loads = 0;
    iceberg::Result<std::optional<SqliteStore::ViewHead>> LoadViewHead(std::string_view ns, std::string_view name) {
        EXPECT_EQ(ns, "analytics"); EXPECT_EQ(name, "view"); ++loads; events->push_back("load"); return head;
    }
    iceberg::Result<bool> TableExists(std::string_view ns, std::string_view name) { EXPECT_EQ(ns, "analytics"); EXPECT_EQ(name, "view"); events->push_back("table"); return table_exists; }
    iceberg::Result<std::vector<iceberg::sql::NamespaceProperty>> GetNamespaceProperties(std::string_view ns) {
        EXPECT_EQ(ns, "analytics"); events->push_back("namespace");
        return namespace_exists ? std::vector<iceberg::sql::NamespaceProperty>{{"exists", "true"}} : std::vector<iceberg::sql::NamespaceProperty>{};
    }
    iceberg::Status PublishViewHead(std::string_view ns, std::string_view name, const SqliteStore::ViewHead &next, std::optional<std::string_view> expected) {
        EXPECT_EQ(ns, "analytics"); EXPECT_EQ(name, "view"); events->push_back("head");
        if (expected) { EXPECT_EQ(*expected, "/old"); }
        if (install) head = next;
        return unknown ? iceberg::CommitStateUnknown("CAS unknown") : iceberg::Status{};
    }
};
class ViewPublicationUnit : public ::testing::Test {
protected:
    std::vector<std::string> events;
    FakeWarehouse warehouse{&events};
    FakeViewStore store{&events};
    ViewMetadata metadata() {
        auto result = ViewMetadata::Create("view-id", "/warehouse/view", iceberg::Schema({}),
            {"postgresql", "select 1", {}, {}, {}, 1234});
        if (!result) throw std::runtime_error(result.error().message); return std::move(*result);
    }
    iceberg::Status commit(std::optional<std::string_view> expected = {}) {
        return view_publication_detail::commit_view_definition(warehouse, store, "analytics", "view", "/new", metadata(), expected);
    }
};
TEST_F(ViewPublicationUnit, CreateChecksVacancyAndNamespaceThenWritesBeforePublishingHead) {
    ASSERT_TRUE(commit()); EXPECT_EQ(events, (std::vector<std::string>{"load", "table", "namespace", "write", "head"}));
    EXPECT_EQ(warehouse.location, "/new"); EXPECT_FALSE(warehouse.bytes.empty()); ASSERT_TRUE(store.head); EXPECT_EQ(store.head->view_id, "view-id"); EXPECT_EQ(store.head->metadata_location, "/new");
    const auto parsed = ViewMetadata::Parse(warehouse.bytes); ASSERT_TRUE(parsed); EXPECT_EQ(parsed->uuid(), "view-id");
}
TEST_F(ViewPublicationUnit, ExistingTableOrViewAndMissingNamespaceNeverWriteBytes) {
    store.table_exists = true; EXPECT_FALSE(commit()); EXPECT_TRUE(warehouse.bytes.empty());
    store.table_exists = false; store.head = SqliteStore::ViewHead{"other", "/existing"}; EXPECT_FALSE(commit()); EXPECT_TRUE(warehouse.bytes.empty());
    store.head.reset(); store.namespace_exists = false; EXPECT_FALSE(commit()); EXPECT_TRUE(warehouse.bytes.empty());
}
TEST_F(ViewPublicationUnit, ReplaceRequiresSameViewIdentityAndExactMetadataBeforeWrite) {
    store.head = SqliteStore::ViewHead{"other", "/old"}; EXPECT_FALSE(commit("/old")); EXPECT_TRUE(warehouse.bytes.empty());
    store.head = SqliteStore::ViewHead{"view-id", "/stale"}; EXPECT_FALSE(commit("/old")); EXPECT_TRUE(warehouse.bytes.empty());
    store.head = SqliteStore::ViewHead{"view-id", "/old"}; events.clear(); ASSERT_TRUE(commit("/old")); EXPECT_EQ(events, (std::vector<std::string>{"load", "write", "head"}));
}
TEST_F(ViewPublicationUnit, UncertainObjectPublicationNeverAttemptsHeadUpdateOrDeletesBytes) {
    warehouse.fail = true; const auto result = commit(); ASSERT_FALSE(result); EXPECT_EQ(result.error().kind, iceberg::ErrorKind::kIOError); EXPECT_EQ(result.error().message, "publication uncertain"); ASSERT_FALSE(events.empty()); EXPECT_EQ(events.back(), "write"); EXPECT_FALSE(store.head); EXPECT_FALSE(warehouse.bytes.empty());
}
TEST_F(ViewPublicationUnit, UnknownHeadCasResolvesOnlyExactDurablyInstalledIdentityAndLocation) {
    store.unknown = true; ASSERT_TRUE(commit()); EXPECT_EQ(store.loads, 2); ASSERT_FALSE(events.empty()); EXPECT_EQ(events.back(), "load"); EXPECT_FALSE(warehouse.bytes.empty());
}
TEST_F(ViewPublicationUnit, UnknownHeadWithoutMatchingInstalledResultStaysUnknownAndKeepsObject) {
    store.unknown = true; store.install = false; const auto result = commit(); ASSERT_FALSE(result); EXPECT_EQ(result.error().kind, iceberg::ErrorKind::kCommitStateUnknown); EXPECT_EQ(store.loads, 2); EXPECT_FALSE(warehouse.bytes.empty()); EXPECT_FALSE(store.head);
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
