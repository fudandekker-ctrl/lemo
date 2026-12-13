#include "gtest_runner.hpp"
#include "lemo/catalog/catalog.hpp"
#include <iostream>
#include <cstdlib>
#include <unistd.h>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class Action> void conflict(Action action) {
    try { action(); } catch (const lemo::CatalogConflict &) { return; }
    throw std::runtime_error("expected CatalogConflict");
}
lemo::CatalogCommit request(const std::string &id) {
    return {id, "table-" + id, "name_" + id, 0, "s3://warehouse/" + id + "/metadata.json",
        {{1, "id", {}, false}}};
}
}
static int run_case(int argc, char **argv, const std::filesystem::path &root) {
    try {
        require(argc == 2, "expected a write intent case");
        std::filesystem::create_directories(root);
        const auto database = root / "catalog.sqlite";
        lemo::CatalogStore store(database);
        const std::string name = argv[1];
        const auto write = request("owner");
        if (name == "abort-restart") {
            require(store.abort_write(write) == lemo::WriteState::Aborted, "early abort failed");
            lemo::CatalogStore reopened(database);
            require(reopened.begin_write(write) == lemo::WriteState::Aborted,
                "restart lost abort-before-begin fence");
            conflict([&] { (void)reopened.commit(write); });
            require(!reopened.committed(write.request_id) &&
                reopened.write_state(write.request_id) == lemo::WriteState::Aborted,
                "rejected commit changed the aborted receipt");
        } else if (name == "reservation-rollback") {
            const auto foreign = request("foreign");
            store.begin_write(write);
            store.begin_write(foreign);
            store.reserve_files(foreign.request_id, {"s3://warehouse/z-conflict"});
            conflict([&] { store.reserve_files(write.request_id,
                {"s3://warehouse/a-first", "s3://warehouse/z-conflict"}); });
            require(store.owned_files(write.request_id).empty(),
                "failed batch reservation leaked an earlier object");
            store.reserve_files(foreign.request_id, {"s3://warehouse/a-first"});
            require(store.owned_files(foreign.request_id).size() == 2,
                "failed batch prevented another owner reserving the object");
        } else if (name == "payload-conflict") {
            store.begin_write(write);
            auto changed = write;
            changed.metadata_uri += ".other";
            conflict([&] { store.begin_write(changed); });
            conflict([&] { store.abort_write(changed); });
            lemo::CatalogStore reopened(database);
            const auto saved = reopened.write_request(write.request_id);
            require(saved && saved->metadata_uri == write.metadata_uri &&
                reopened.write_state(write.request_id) == lemo::WriteState::Prepared,
                "payload conflict changed the durable intent");
        } else {
            throw std::runtime_error("unknown write intent case");
        }
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}


static int run_contract_scenario(int argc, char **argv) {
    std::filesystem::path root;
    try {
        auto pattern = (std::filesystem::temp_directory_path() / "lemo-write-intent-XXXXXX").string();
        const auto created = mkdtemp(pattern.data());
        if (!created) throw std::runtime_error("test directory creation failed");
        root = created;
        if (run_case(argc, argv, root) != 0) {
            std::cerr << "Catalog fixture retained: " << root << '\n';
            return 1;
        }
        std::filesystem::remove_all(root);
        std::cout << "PASS " << argv[1] << '\n';
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        if (!root.empty()) std::cerr << "Catalog fixture retained: " << root << '\n';
        return 1;
    }

}

TEST(CatalogWriteIntentTest, abort_restart) {
    char program[] = "catalog_write_intent_test";
    char scenario[] = "abort-restart";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(CatalogWriteIntentTest, payload_conflict) {
    char program[] = "catalog_write_intent_test";
    char scenario[] = "payload-conflict";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(CatalogWriteIntentTest, reservation_rollback) {
    char program[] = "catalog_write_intent_test";
    char scenario[] = "reservation-rollback";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
