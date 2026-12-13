#include "gtest_runner.hpp"

#include <cerrno>
#include <cstring>
#include <spawn.h>
#include <sys/wait.h>

extern char **environ;

namespace {
char **driver_arguments = nullptr;

TEST(MembershipWire, PythonClientRegistrationReportsAndReconnect) {
    pid_t child = -1;
    const int spawn_error = posix_spawn(
        &child, driver_arguments[0], nullptr, nullptr, driver_arguments, environ);
    ASSERT_EQ(spawn_error, 0) << std::strerror(spawn_error);

    int status = 0;
    pid_t waited;
    do {
        waited = waitpid(child, &status, 0);
    } while (waited == -1 && errno == EINTR);

    ASSERT_EQ(waited, child) << std::strerror(errno);
    ASSERT_TRUE(WIFEXITED(status)) << "Python membership client terminated abnormally";
    EXPECT_EQ(WEXITSTATUS(status), 0) << "See the CTest output for the Python client assertions";
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    if (argc != 4) {
        return 1;
    }
    driver_arguments = argv + 1;
    return RUN_ALL_TESTS();
}
