#include "gtest_runner.hpp"
#include "../src/parameter_spellings.hpp"
#include <iostream>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
static int run_contract_scenario(int argc, char **argv) {
    try {
        require(argc == 2, "expected parameter spelling case");
        using lemo::application_detail::ParameterSpellings;
        const std::string name = argv[1];
        ParameterSpellings master("master");
        if (name == "alias-conflict") {
            for (const bool modern_first : {false, true}) {
                ParameterSpellings parser("master");
                const std::string modern = "--task-execution-timeout-ms", old = "--task-timeout-ms";
                require(parser.parse(modern_first ? modern : old) == modern, "parameter alias did not normalize");
                bool rejected = false;
                try { (void)parser.parse(modern_first ? old : modern); }
                catch (const std::invalid_argument &error) {
                    rejected = std::string(error.what()).find("duplicate parameter") != std::string::npos;
                }
                require(rejected, "mixed aliases bypassed duplicate detection");
            }
        } else if (name == "repeatable") {
            require(master.parse("--query-optimizer-rule") == "--query-optimizer-rule" &&
                master.parse("--native-optimizer-rule") == "--query-optimizer-rule",
                "repeatable rule aliases were rejected");
        } else if (name == "role-isolation") {
            ParameterSpellings worker("worker");
            const std::string master_option = "--task-execution-timeout-ms";
            require(worker.parse(master_option) == master_option &&
                worker.parse(master_option) == master_option,
                "another role's option entered this role's duplicate ledger");
            require(master.parse(master_option) == "--task-execution-timeout-ms",
                "other parser changed the master ledger");
        } else if (name == "unknown") {
            require(master.parse("--unknown-option") == "--unknown-option" &&
                master.parse("--unknown-option") == "--unknown-option",
                "unknown parameter was consumed or recorded as known");
        } else throw std::runtime_error("unknown parameter spelling case");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(ParameterSpellingsTest, alias_conflict) {
    char program[] = "parameter_spellings_test";
    char scenario[] = "alias-conflict";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(ParameterSpellingsTest, repeatable) {
    char program[] = "parameter_spellings_test";
    char scenario[] = "repeatable";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(ParameterSpellingsTest, role_isolation) {
    char program[] = "parameter_spellings_test";
    char scenario[] = "role-isolation";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(ParameterSpellingsTest, unknown) {
    char program[] = "parameter_spellings_test";
    char scenario[] = "unknown";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(ParameterSpellingsTest, EveryDeclaredAliasNormalizesAndRetainsItsRepetitionPolicy) {
    using lemo::application_detail::ParameterSpellings;
    const std::set<std::string> repeatable{"--frontend-role", "--shared-table", "--object-table",
        "--catalog-table", "--internal-table", "--managed-namespace", "--native-optimizer-rule", "--aqe-rule"};
    for (const auto &entry : lemo::cli_parameter_names) {
        SCOPED_TRACE(std::string(entry.role) + " " + entry.name);
        ParameterSpellings parser(entry.role);
        EXPECT_EQ(parser.parse(entry.name), entry.name);
        if (repeatable.count(entry.old_name)) {
            EXPECT_EQ(parser.parse(entry.old_name), entry.name);
            EXPECT_EQ(parser.parse(entry.name), entry.name);
        } else {
            EXPECT_THROW(parser.parse(entry.old_name), std::invalid_argument);
            EXPECT_THROW(parser.parse(entry.name), std::invalid_argument);
        }
    }
}
TEST(ParameterSpellingsTest, RejectionDoesNotConsumeAnotherOptionOrAnotherParser) {
    lemo::application_detail::ParameterSpellings first("master"), second("master");
    EXPECT_EQ(first.parse("--master-advertise-host"), "--master-advertise-host");
    EXPECT_THROW(first.parse("--advertise-host"), std::invalid_argument);
    EXPECT_EQ(first.parse("--master-metadata-endpoint"), "--master-metadata-endpoint");
    EXPECT_EQ(second.parse("--advertise-host"), "--master-advertise-host");
    EXPECT_EQ(first.parse(""), ""); EXPECT_EQ(first.parse(""), "");
}
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
