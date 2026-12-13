#include "gtest_runner.hpp"
#include "shared_fixture_channel.hpp"

#include <cerrno>
#include <cstring>
#include <spawn.h>
#include <stdexcept>
#include <string>
#include <sys/wait.h>

extern char **environ;

namespace {

class IntegrationScenario : public testing::Test {
public:
    IntegrationScenario(std::string name, char **command, int skip_code, bool &skipped)
        : name_(std::move(name)), command_(command), skip_code_(skip_code), skipped_(skipped) {}

private:
    void TestBody() override {
        if (lemo::test::shared_it_case(name_)) return;
        pid_t child = -1;
        const int error = posix_spawn(&child, command_[0], nullptr, nullptr, command_, environ);
        ASSERT_EQ(error, 0) << std::strerror(error);

        int status = 0;
        pid_t waited;
        do {
            waited = waitpid(child, &status, 0);
        } while (waited == -1 && errno == EINTR);

        ASSERT_EQ(waited, child) << std::strerror(errno);
        ASSERT_TRUE(WIFEXITED(status)) << "Scenario terminated by signal " << WTERMSIG(status);
        const int exit_code = WEXITSTATUS(status);
        if (exit_code == skip_code_) {
            skipped_ = true;
            GTEST_SKIP() << "Scenario requested CTest skip. See the command output.";
        }
        EXPECT_EQ(exit_code, 0) << "See the CTest output for scenario assertions";
    }

    std::string name_;
    char **command_;
    int skip_code_;
    bool &skipped_;
};

} // namespace

int main(int argc, char **argv) {
    // Only pass the harness flags to GoogleTest. The child keeps its original argv.
    int separator = 1;
    while (separator < argc && std::strcmp(argv[separator], "--") != 0) {
        ++separator;
    }
    if (separator < 3 || separator + 1 >= argc) {
        return 1;
    }
    char **command = argv + separator + 1;
    const std::string name = argv[1];
    const int skip_code = std::stoi(argv[2]);
    bool skipped = false;
    testing::RegisterTest("Integration", name.c_str(), nullptr, nullptr, __FILE__, __LINE__,
        [&]() -> IntegrationScenario * { return new IntegrationScenario(name, command, skip_code, skipped); });
    int framework_argc = separator - 2;
    argv[2] = argv[0];
    lemo::test::initialize_googletest(framework_argc, argv + 2);
    const int result = RUN_ALL_TESTS();
    return skipped && result == 0 ? skip_code : result;
}
