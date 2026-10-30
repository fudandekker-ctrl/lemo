#include "cspark/cli/open_table_execution.hpp"
#include "cspark/protocol/remote_task.hpp"
#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <spawn.h>
#include <thread>
#include <chrono>
#include <signal.h>
#include <sstream>
#include <set>
#include <stdexcept>
#include <sys/wait.h>
#include <unistd.h>

extern char **environ;
namespace cspark {
namespace {
namespace fs = std::filesystem;
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument(message);
}
void bridge(std::vector<std::string> args, const std::atomic<bool> *stop = nullptr) {
    const auto configured = std::getenv("CSPARK_HUDI_BRIDGE");
    std::string executable = configured ? configured : CSPARK_HUDI_BRIDGE;
    require(fs::is_regular_file(executable), "provision Hudi first: scripts/bootstrap_hudi.py --java-home JDK17");
    args.insert(args.begin(), executable);
    std::vector<char *> argv;
    for (auto &arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    // A regular input file avoids pipe/SIGPIPE and keeps commit on the live
    // native client. Queries never start Maven, Python, or a shell command.
    const auto input = fs::temp_directory_path() / "cspark-hudi-control-XXXXXX";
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
    do {
        waited = waitpid(child, &status, stop ? WNOHANG : 0);
        if (waited == 0) {
            if (stop->load()) { kill(child, SIGKILL); do { waited = waitpid(child, &status, 0); } while (waited < 0 && errno == EINTR); break; }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    } while (waited == 0 || (waited < 0 && errno == EINTR));
    require(waited == child && WIFEXITED(status) && WEXITSTATUS(status) == 0,
            "Hudi bridge failed; retain input/operation and use hudi-status before retry");
}
}
void write_native_table(const fs::path &source, const TaskIdentity &identity, const std::string &context, const std::atomic<bool> *stop) {
    std::istringstream in(context); std::string connector, epoch; unsigned version;
    require(bool(in >> connector >> version >> std::quoted(epoch)) && connector == "hudi-cow" && version == 1, "unsupported native write context");
    in >> std::ws; require(in.eof() && fs::path(epoch).is_absolute(), "invalid native write epoch");
    bridge({"distributed-attempt", epoch, remote_task_key(identity), source.string()}, stop);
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
} // namespace cspark
