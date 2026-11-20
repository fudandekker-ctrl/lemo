#include "lemo/common/environment.hpp"
#include "lemo/cli/open_table_execution.hpp"
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <spawn.h>
#include <stdexcept>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

extern char **environ;
namespace lemo {
namespace {
namespace fs = std::filesystem;
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument(message);
}
void bridge(std::vector<std::string> args) {
    const auto configured = lemo::get_environment("LEMO_STORAGE_HUDI_BRIDGE_PATH");
    std::string executable = configured ? configured : LEMO_STORAGE_HUDI_BRIDGE_PATH;
    require(fs::is_regular_file(executable), "provision Hudi first: scripts/bootstrap_hudi.py --java-home JDK17");
    args.insert(args.begin(), executable);
    std::vector<char *> argv;
    for (auto &arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    // A regular input file avoids pipe/SIGPIPE and keeps commit on the live
    // native client. Queries never start Maven, Python, or a shell command.
    const auto input = fs::temp_directory_path() / "lemo-hudi-control-XXXXXX";
    auto name = input.string(); int fd = mkstemp(name.data());
    require(fd >= 0, "cannot create native client control");
    fs::remove(name);
    const auto written = ::write(fd, "commit\n", 7);
    if (written != 7 || lseek(fd, 0, SEEK_SET) != 0) {
        close(fd); throw std::runtime_error("cannot prepare native commit command");
    }
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_adddup2(&actions, fd, STDIN_FILENO);
    if (fd != STDIN_FILENO) posix_spawn_file_actions_addclose(&actions, fd);
    pid_t child = 0;
    const auto error = posix_spawn(&child, executable.c_str(), &actions, nullptr, argv.data(), environ);
    posix_spawn_file_actions_destroy(&actions); close(fd);
    require(error == 0, "cannot start Hudi bridge: " + std::string(std::strerror(error)));
    int status = 0; pid_t waited;
    do { waited = waitpid(child, &status, 0); } while (waited < 0 && errno == EINTR);
    require(waited == child && WIFEXITED(status) && WEXITSTATUS(status) == 0,
            "Hudi bridge failed; retain input/operation and use hudi-status before retry");
}
}
bool run_open_table_admin(int argc, char **argv) {
    if (argc < 2) return false;
    const std::string command = argv[1];
    if (command == "hudi-create") {
        require(argc == 5, "hudi-create TABLE SCHEMA.avsc RECORD_KEY");
        bridge({"create", std::filesystem::absolute(argv[2]).string(), std::filesystem::absolute(argv[3]).string(), argv[4]}); return true;
    }
    if (command != "hudi-read" && command != "hudi-status" && command != "hudi-resume" && command != "hudi-abort") return false;
    require(argc == 4, command + " TABLE RECEIPT_OR_OPERATION_DIRECTORY");
    bridge({command.substr(5), std::filesystem::absolute(argv[2]).string(), std::filesystem::absolute(argv[3]).string()}); return true;
}
} // namespace lemo
