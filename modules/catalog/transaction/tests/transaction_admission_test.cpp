#include "gtest_runner.hpp"
#include "lemo/catalog/catalog_client.hpp"
#include "lemo/transaction/internal.hpp"
#include <iostream>
#include <cstdlib>
#include <unistd.h>

static int run_case(int argc, char **argv, const std::filesystem::path &root) {
    try {
        if (argc != 2) throw std::runtime_error("expected transaction admission case");
        lemo::CatalogClient client({"127.0.0.1", 1}, 100);
        lemo::InternalTransaction transaction(client, root);
        lemo::InternalWrite write;
        write.operation = "operation";
        write.query = "query";
        write.base.schema = {{1, "id", {}, false}};
        const std::string name = argv[1];
        std::string expected;
        if (name == "identity") {
            write.operation = "../escape";
            expected = "invalid operation/query identity";
        } else if (name == "mode") {
            write.mode = static_cast<lemo::InternalWriteMode>(99);
            expected = "invalid write mode";
        } else if (name == "revision") {
            write.base.revision = INT64_MAX;
            expected = "invalid base revision";
        } else throw std::runtime_error("unknown transaction admission case");
        for (const bool publication : {false, true}) {
            bool rejected = false;
            try {
                if (publication) transaction.prepare_for_commit(write);
                else transaction.prepare(write);
            } catch (const std::invalid_argument &error) {
                rejected = std::string(error.what()) == "internal transaction: " + expected;
            }
            if (!rejected || !std::filesystem::is_empty(root / "operations"))
                throw std::runtime_error("invalid transaction created an operation or abandonment record");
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
        auto pattern = (std::filesystem::temp_directory_path() / "lemo-transaction-admission-XXXXXX").string();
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

TEST(TransactionAdmissionTest, identity) {
    char program[] = "transaction_admission_test";
    char scenario[] = "identity";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(TransactionAdmissionTest, mode) {
    char program[] = "transaction_admission_test";
    char scenario[] = "mode";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(TransactionAdmissionTest, revision) {
    char program[] = "transaction_admission_test";
    char scenario[] = "revision";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
