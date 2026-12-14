#include "catalog_sqlite_fixture.hpp"
#include "../src/catalog_manager.hpp"
#include <set>
namespace {
using namespace lemo::metadata;
class CatalogManagement : public lemo::test::CatalogSqliteFixture {
protected:
    void SetUp() override {
        CatalogSqliteFixture::SetUp();
        if (HasFatalFailure()) return;
        // Controlled Store schema collaborator; no Iceberg/transaction service.
        sql("CREATE TABLE ice_namespaces(catalog TEXT,ns TEXT,key TEXT,value TEXT,PRIMARY KEY(catalog,ns,key));"
            "CREATE TABLE ice_tables(catalog TEXT,ns TEXT); CREATE TABLE ice_views(catalog TEXT,ns TEXT);"
            "CREATE TABLE ice_operations(catalog TEXT,ns TEXT); CREATE TABLE ice_reads(catalog TEXT,ns TEXT)");
    }
};
TEST_F(CatalogManagement, BootstrapAndReopenPreserveDurableIdentityAndManagedFlag) {
    CatalogManager manager(database);
    const auto local = manager.get("local"); EXPECT_FALSE(local.id.empty()); EXPECT_TRUE(local.managed); EXPECT_EQ(local.configuration_version, 1);
    const auto external = manager.create("external", false); EXPECT_FALSE(external.managed); EXPECT_NE(external.id, local.id);
    CatalogManager reopened(database); EXPECT_EQ(reopened.get("local").id, local.id); EXPECT_EQ(reopened.get("external").id, external.id); EXPECT_FALSE(reopened.get("external").managed); EXPECT_EQ(reopened.list().size(), 2u);
}
TEST_F(CatalogManagement, NamesRejectIllegalInputsWithoutReplacingExistingCatalog) {
    CatalogManager manager(database);
    const auto local = manager.get("local");
    for (const auto &name : {std::string{}, std::string(129, 'x'), std::string("with space"), std::string("quote'"), std::string("slash/path"), std::string("nul\0name", 8)}) {
        EXPECT_THROW(manager.create(name), std::runtime_error);
    }
    EXPECT_EQ(manager.list().size(), 1u); EXPECT_EQ(manager.get("local").id, local.id);
    EXPECT_NO_THROW(manager.create(std::string(128, 'x')));
    EXPECT_THROW(manager.create("local"), std::runtime_error);
    EXPECT_THROW(manager.get("missing"), std::out_of_range);
}
TEST_F(CatalogManagement, RenameRetainsIdentityIncrementsConfigurationAndRebuildsNameIndex) {
    CatalogManager manager(database); const auto original = manager.create("old");
    manager.rename("old", "new"); const auto changed = manager.get("new");
    EXPECT_EQ(changed.id, original.id); EXPECT_EQ(changed.configuration_version, 2); EXPECT_EQ(changed.managed, original.managed);
    EXPECT_THROW(manager.get("old"), std::out_of_range);
    CatalogManager reopened(database); EXPECT_EQ(reopened.get("new").id, original.id); EXPECT_EQ(reopened.get("new").configuration_version, 2);
    EXPECT_THROW(reopened.rename("new", "local"), std::runtime_error); EXPECT_EQ(reopened.get("new").configuration_version, 2);
}
TEST_F(CatalogManagement, DirectDropCannotRemoveLastCatalogAndPreservesOthers) {
    CatalogManager manager(database); const auto local = manager.get("local");
    EXPECT_THROW(manager.drop("local"), std::runtime_error);
    manager.create("other"); manager.drop("other");
    EXPECT_EQ(manager.list().size(), 1u); EXPECT_EQ(manager.get("local").id, local.id); EXPECT_THROW(manager.get("other"), std::out_of_range);
}
TEST_F(CatalogManagement, ManagementReceiptReplaysOriginalSuccessAndRejectsPayloadReuse) {
    CatalogManager manager(database);
    EXPECT_TRUE(manager.manage("operation", "payload", "catalog-create", "managed", "", {}));
    const auto created = manager.get("managed");
    EXPECT_TRUE(manager.manage("operation", "payload", "catalog-create", "managed", "", {}));
    EXPECT_EQ(manager.get("managed").id, created.id);
    EXPECT_FALSE(manager.manage("operation", "different", "catalog-create", "other", "", {}));
    EXPECT_THROW(manager.get("other"), std::out_of_range);
    CatalogManager reopened(database); EXPECT_TRUE(reopened.manage("operation", "payload", "catalog-create", "managed", "", {})); EXPECT_EQ(reopened.get("managed").id, created.id);
}
TEST_F(CatalogManagement, NamespaceCreateReplaceAndDropKeepPropertiesAndExistenceSeparate) {
    CatalogManager manager(database);
    EXPECT_TRUE(manager.manage("create-ns", "create", "namespace-create", "local", "analytics", {{"z", "last"}, {"a", "first"}}));
    auto ns = manager.describe_namespace("local", "analytics");
    EXPECT_EQ(ns.catalog.id, manager.get("local").id); EXPECT_EQ(ns.name, "analytics"); EXPECT_EQ(ns.properties, (std::map<std::string, std::string>{{"a", "first"}, {"z", "last"}}));
    EXPECT_EQ(manager.namespaces("local").size(), 1u);
    EXPECT_THROW(manager.manage("duplicate", "duplicate", "namespace-create", "local", "analytics", {}), std::logic_error);
    EXPECT_TRUE(manager.manage("replace", "replace", "namespace-replace", "local", "analytics", {}));
    EXPECT_TRUE(manager.describe_namespace("local", "analytics").properties.empty());
    EXPECT_TRUE(manager.manage("drop", "drop", "namespace-drop", "local", "analytics", {}));
    EXPECT_THROW(manager.describe_namespace("local", "analytics"), std::out_of_range); EXPECT_TRUE(manager.namespaces("local").empty());
    EXPECT_TRUE(manager.manage("drop", "drop", "namespace-drop", "local", "analytics", {}));
}
TEST_F(CatalogManagement, FailedNamespacePropertyInsertRollsBackReplacementAndReceipt) {
    CatalogManager manager(database);
    manager.manage("create", "create", "namespace-create", "local", "analytics", {{"old", "value"}});
    // The marker is inserted before caller properties. Its duplicate fails late.
    EXPECT_THROW(manager.manage("replace", "replace", "namespace-replace", "local", "analytics", {{"a", "first"}, {"exists", "bad"}}), CatalogStorageError);
    const auto expected = std::map<std::string, std::string>{{"old", "value"}};
    EXPECT_EQ(manager.describe_namespace("local", "analytics").properties, expected);
    CatalogManager reopened(database); EXPECT_EQ(reopened.describe_namespace("local", "analytics").properties, expected);
    EXPECT_TRUE(reopened.manage("replace", "replacement-fixed", "namespace-replace", "local", "analytics", {{"new", "value"}}));
    EXPECT_EQ(reopened.describe_namespace("local", "analytics").properties, (std::map<std::string, std::string>{{"new", "value"}}));
}
TEST_F(CatalogManagement, ReceiptInsertFailureRollsBackCatalogMutationAndAllowsRetry) {
    CatalogManager manager(database);
    sql("CREATE TRIGGER fail_receipt BEFORE INSERT ON ice_management BEGIN SELECT RAISE(ABORT,'receipt failed'); END");
    EXPECT_THROW(manager.manage("create", "payload", "catalog-create", "new", "", {}), CatalogStorageError);
    EXPECT_THROW(manager.get("new"), std::out_of_range); EXPECT_EQ(manager.list().size(), 1u);
    CatalogManager reopened(database); EXPECT_THROW(reopened.get("new"), std::out_of_range);
    sql("DROP TRIGGER fail_receipt"); EXPECT_TRUE(reopened.manage("create", "payload", "catalog-create", "new", "", {}));
    EXPECT_EQ(reopened.list().size(), 2u);
}
TEST_F(CatalogManagement, ManagementRenameAndDropFenceEveryKindOfRetainedEvidence) {
    CatalogManager manager(database);
    const std::vector<std::string> tables{"ice_namespaces", "ice_tables", "ice_views", "ice_operations", "ice_reads"};
    for (size_t i = 0; i < tables.size(); ++i) {
        SCOPED_TRACE(tables[i]);
        const auto name = "catalog" + std::to_string(i); const auto object = manager.create(name);
        if (i == 0) sql("INSERT INTO ice_namespaces VALUES('" + object.id + "','analytics','exists','true')");
        else sql("INSERT INTO " + tables[i] + " VALUES('" + object.id + "','analytics')");
        EXPECT_THROW(manager.manage("rename" + std::to_string(i), "rename", "catalog-rename", name, "replacement", {}), std::logic_error);
        EXPECT_THROW(manager.manage("drop" + std::to_string(i), "drop", "catalog-drop", name, "", {}), std::logic_error);
        EXPECT_EQ(manager.get(name).id, object.id); EXPECT_EQ(manager.get(name).configuration_version, 1);
        sql("DELETE FROM " + tables[i]);
    }
    EXPECT_THROW(manager.get("replacement"), std::out_of_range);
}
TEST_F(CatalogManagement, NamespaceDropFencesTablesViewsWritesAndReadsAndCanRetryAfterRelease) {
    CatalogManager manager(database); const auto id = manager.get("local").id;
    manager.manage("create", "create", "namespace-create", "local", "analytics", {});
    for (const auto &table : {"ice_tables", "ice_views", "ice_operations", "ice_reads"}) {
        SCOPED_TRACE(table); sql(std::string("INSERT INTO ") + table + " VALUES('" + id + "','analytics')");
        EXPECT_THROW(manager.manage("drop", "drop", "namespace-drop", "local", "analytics", {}), std::logic_error);
        EXPECT_EQ(manager.describe_namespace("local", "analytics").name, "analytics"); sql(std::string("DELETE FROM ") + table);
    }
    EXPECT_TRUE(manager.manage("drop", "drop", "namespace-drop", "local", "analytics", {}));
    EXPECT_TRUE(manager.namespaces("local").empty());
}
TEST_F(CatalogManagement, ManagementRenameReplayDoesNotIncrementVersionTwiceAndDropKeepsLastGuard) {
    CatalogManager manager(database); const auto object = manager.create("old");
    EXPECT_TRUE(manager.manage("rename", "rename", "catalog-rename", "old", "new", {}));
    EXPECT_TRUE(manager.manage("rename", "rename", "catalog-rename", "old", "new", {}));
    EXPECT_EQ(manager.get("new").id, object.id); EXPECT_EQ(manager.get("new").configuration_version, 2);
    EXPECT_TRUE(manager.manage("drop", "drop", "catalog-drop", "new", "", {}));
    EXPECT_TRUE(manager.manage("drop", "drop", "catalog-drop", "new", "", {}));
    EXPECT_THROW(manager.manage("last", "last", "catalog-drop", "local", "", {}), std::logic_error);
    EXPECT_EQ(manager.list().size(), 1u);
}
TEST_F(CatalogManagement, StorageOpenAndUnknownManagementFailuresAreExplicit) {
    EXPECT_THROW(CatalogManager(root / "missing" / "catalog.sqlite"), CatalogStorageError);
    CatalogManager manager(database);
    EXPECT_THROW(manager.manage("bad", "payload", "unknown", "local", "missing", {}), std::out_of_range);
    manager.manage("ns", "ns", "namespace-create", "local", "analytics", {});
    EXPECT_THROW(manager.manage("bad", "payload", "unknown", "local", "analytics", {}), std::invalid_argument);
    EXPECT_EQ(manager.describe_namespace("local", "analytics").name, "analytics");
}
} // namespace
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
