#include "gtest_runner.hpp"
#include "../src/admin_commands.hpp"
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <optional>
#include <cstdlib>
#include <unistd.h>
#include <csignal>
#include <iostream>
#include <vector>
namespace {
namespace fs = std::filesystem;
std::string executable;
struct Environment {
    std::string name; std::optional<std::string> previous;
    Environment(std::string key, const std::string &value, bool clear = false) : name(std::move(key)) {
        const auto old = getenv(name.c_str()); if (old) previous = old;
        if (clear) unsetenv(name.c_str()); else setenv(name.c_str(), value.c_str(), 1);
    }
    ~Environment() { if (previous) setenv(name.c_str(), previous->c_str(), 1); else unsetenv(name.c_str()); }
};
class OpenTableCommand : public testing::Test {
protected:
    fs::path root;
    std::unique_ptr<Environment> legacy;
    void SetUp() override {
        legacy = std::make_unique<Environment>("LEMO_STORAGE_HUDI_BRIDGE_PATH", "", true);
        auto pattern = (fs::temp_directory_path() / "lemo-application-ut-XXXXXX").string();
        const auto made = mkdtemp(pattern.data()); ASSERT_NE(made, nullptr); root = made;
    }
    void TearDown() override { if (!HasFailure()) fs::remove_all(root); }
    bool invoke(std::vector<std::string> arguments) {
        std::vector<char *> argv; for (auto &value : arguments) argv.push_back(value.data());
        return lemo::run_open_table_admin(static_cast<int>(argv.size()), argv.data());
    }
};
struct Command { const char *name; const char *operation; bool create; };
class OpenTableOperation : public OpenTableCommand, public testing::WithParamInterface<Command> {};
TEST_P(OpenTableOperation, PreservesLiteralArgumentsAndSendsOneCommitWithoutShell) {
    Environment bridge("LEMO_STORAGE_HUDI_BRIDGE_PATH", executable);
    Environment record("LEMO_APPLICATION_BRIDGE_RECORD", (root / "record").string());
    const auto table = root / "table space '$;";
    const auto input = root / "receipt or schema '";
    std::vector<std::string> args{"lemo", GetParam().name, table.string(), input.string()};
    if (GetParam().create) args.push_back("record_key");
    ASSERT_TRUE(invoke(args));
    std::ifstream stream(root / "record"); std::vector<std::string> actual; std::string value;
    while (stream >> std::quoted(value)) actual.push_back(value);
    std::vector<std::string> expected{GetParam().operation, fs::absolute(table).string(), fs::absolute(input).string()};
    if (GetParam().create) expected.push_back("record_key");
    expected.push_back("commit\n");
    EXPECT_EQ(actual, expected);
    EXPECT_FALSE(fs::exists(table)); EXPECT_FALSE(fs::exists(input));
}
INSTANTIATE_TEST_SUITE_P(Commands, OpenTableOperation, testing::Values(
    Command{"hudi-create", "create", true}, Command{"hudi-read", "read", false},
    Command{"hudi-status", "status", false}, Command{"hudi-resume", "resume", false},
    Command{"hudi-abort", "abort", false}), [](const auto &info) { return info.param.operation; });
TEST_F(OpenTableCommand, UnknownAndWrongArityDoNotStartTheBridge) {
    Environment bridge("LEMO_STORAGE_HUDI_BRIDGE_PATH", "/missing-test-bridge");
    EXPECT_FALSE(invoke({"lemo"})); EXPECT_FALSE(invoke({"lemo", "other-command"}));
    EXPECT_THROW(invoke({"lemo", "hudi-create", "table"}), std::invalid_argument);
    EXPECT_THROW(invoke({"lemo", "hudi-read", "table"}), std::invalid_argument);
    EXPECT_TRUE(fs::is_empty(root));
}
TEST_F(OpenTableCommand, FailedBridgeDoesNotReplayOrRemoveCallerOwnedInputs) {
    Environment bridge("LEMO_STORAGE_HUDI_BRIDGE_PATH", executable);
    Environment record("LEMO_APPLICATION_BRIDGE_RECORD", (root / "record").string());
    Environment failure("LEMO_APPLICATION_BRIDGE_FAILURE", "exit");
    { std::ofstream file(root / "input"); file << "keep"; }
    EXPECT_THROW(invoke({"lemo", "hudi-status", (root / "table").string(), (root / "input").string()}), std::invalid_argument);
    std::ifstream input(root / "input"); std::string text; input >> text; EXPECT_EQ(text, "keep");
    std::ifstream stream(root / "record"); unsigned commits = 0; std::string value;
    while (stream >> std::quoted(value)) if (value == "commit\n") ++commits;
    EXPECT_EQ(commits, 1u);
}
TEST_F(OpenTableCommand, SignalledBridgeIsNotTreatedAsSuccess) {
    Environment bridge("LEMO_STORAGE_HUDI_BRIDGE_PATH", executable);
    Environment record("LEMO_APPLICATION_BRIDGE_RECORD", (root / "record").string());
    Environment failure("LEMO_APPLICATION_BRIDGE_FAILURE", "signal");
    EXPECT_THROW(invoke({"lemo", "hudi-read", "table", "receipt"}), std::invalid_argument);
    EXPECT_TRUE(fs::is_regular_file(root / "record"));
}
TEST_F(OpenTableCommand, MissingOrNonExecutableBridgeIsRejected) {
    Environment bridge("LEMO_STORAGE_HUDI_BRIDGE_PATH", (root / "missing").string());
    EXPECT_THROW(invoke({"lemo", "hudi-read", "table", "receipt"}), std::invalid_argument);
    { std::ofstream file(root / "missing"); file << "not executable"; }
    EXPECT_THROW(invoke({"lemo", "hudi-read", "table", "receipt"}), std::invalid_argument);
}
int bridge_worker(int argc, char **argv) {
    std::ofstream stream(getenv("LEMO_APPLICATION_BRIDGE_RECORD"), std::ios::app);
    for (int i = 1; i < argc; ++i) stream << std::quoted(std::string(argv[i])) << '\n';
    const std::string control((std::istreambuf_iterator<char>(std::cin)), {});
    stream << std::quoted(control) << '\n'; stream.close();
    const auto failure = getenv("LEMO_APPLICATION_BRIDGE_FAILURE");
    if (failure && std::string(failure) == "signal") raise(SIGTERM);
    return failure ? 9 : 0;
}
}
int main(int argc, char **argv) {
    if (argc > 1 && getenv("LEMO_APPLICATION_BRIDGE_RECORD") &&
        (std::string(argv[1]) == "create" || std::string(argv[1]) == "read" || std::string(argv[1]) == "status" ||
         std::string(argv[1]) == "resume" || std::string(argv[1]) == "abort")) return bridge_worker(argc, argv);
    executable = fs::absolute(argv[0]).string();
    lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS();
}
