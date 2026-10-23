#include "cspark/cli/open_table_execution.hpp"
#include "cspark/catalog/metadata_client.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/table/table.hpp"
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <spawn.h>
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
fs::path absolute(const std::string &value) { return fs::absolute(value).lexically_normal(); }
void bridge(std::vector<std::string> args) {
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
    do { waited = waitpid(child, &status, 0); } while (waited < 0 && errno == EINTR);
    require(waited == child && WIFEXITED(status) && WEXITSTATUS(status) == 0,
            "Hudi bridge failed; retain input/operation and use hudi-status before retry");
}
TableDefinition hudi_source(const fs::path &table, const fs::path &receipt) {
    bridge({"read", table.string(), receipt.string()});
    std::ifstream in(receipt.string() + ".wire");
    std::string magic; unsigned version = 0;
    require(bool(in >> magic >> version) && magic == "CSPARK_HUDI_READ" && version == 1, "invalid Hudi read response");
    TableDefinition source; source.schema = metadata_schema(in);
    size_t count = 0; require(bool(in >> count) && count <= 10000, "invalid Hudi source count");
    for (size_t i = 0; i < count; ++i) {
        std::string file; require(bool(in >> std::quoted(file)), "truncated Hudi file list");
        const auto path = absolute(file);
        require(path == fs::path(file) && fs::is_regular_file(path), "invalid Hudi source file");
        source.files.push_back(path);
    }
    in >> std::ws; require(in.eof(), "trailing Hudi source data");
    source.empty_source = source.files.empty();
    // The connector receipt owns instant semantics. Do not fabricate an Iceberg
    // SourceSnapshot; the exact definition below is shared by compile and lower.
    return source;
}
}
bool run_open_table_cli(int argc, char **argv) {
    if (argc < 2) return false;
    const std::string command = argv[1];
    if (command == "hudi-create") {
        require(argc == 5, "hudi-create TABLE SCHEMA.avsc RECORD_KEY");
        bridge({"create", absolute(argv[2]).string(), absolute(argv[3]).string(), argv[4]}); return true;
    }
    if (command == "hudi-read" || command == "hudi-status" || command == "hudi-resume" || command == "hudi-abort") {
        require(argc == 4, command + " TABLE RECEIPT_OR_OPERATION_DIRECTORY");
        bridge({command.substr(5), absolute(argv[2]).string(), absolute(argv[3]).string()}); return true;
    }
    if (command != "file-sql" && command != "hudi-sql") return false;
    require(argc >= 5 && (argc - 3) % 2 == 0,
            "file-sql|hudi-sql NEW_JOB --sql SELECT --worker HOST:PORT [--input FILE --alias t --output NEW_FILE | --table HUDI_TABLE --read-receipt FILE --write bulk-insert --operation ID]");
    const auto job = absolute(argv[2]);
    std::string sql, alias = "t", mode, operation;
    fs::path table, output, receipt = job.string() + ".source";
    std::vector<fs::path> inputs; std::vector<Endpoint> workers;
    for (int i = 3; i < argc; i += 2) {
        const std::string option = argv[i], value = argv[i + 1];
        if (option == "--sql") sql = value;
        else if (option == "--alias") alias = value;
        else if (option == "--input") inputs.push_back(absolute(value));
        else if (option == "--worker") workers.push_back(Endpoint::parse(value));
        else if (option == "--table") table = absolute(value);
        else if (option == "--output") output = absolute(value);
        else if (option == "--read-receipt") receipt = absolute(value);
        else if (option == "--write") mode = value;
        else if (option == "--operation") operation = value;
        else throw std::invalid_argument("unknown open table option: " + option);
    }
    require(!fs::exists(job) && !sql.empty() && !alias.empty() && !workers.empty(), "new job, SQL, alias and Workers required");
    const bool hudi = command == "hudi-sql";
    require(hudi ? (!table.empty() && output.empty() && (mode.empty() || mode == "bulk-insert") && mode.empty() == operation.empty()) :
        (table.empty() && mode.empty() && operation.empty() && !inputs.empty()), "unsupported table/write options");
    require(output.empty() || !fs::exists(output), "file output already exists; no overwrite/transaction implied");
    auto source = inputs.empty() ? hudi_source(table, receipt) : discover_parquet_table(inputs);
    TableCatalog tables{{alias, source}};
    const auto plan = compile_sql(sql, tables, 2);
    NetworkCoordinator coordinator(job, workers);
    const auto result = coordinator.execute(plan);
    if (!mode.empty()) {
        const auto dir = job / "hudi-operation";
        bridge({"write", table.string(), dir.string(), operation, result.string()});
        std::cout << "operation_directory=" << dir << '\n';
    } else if (!output.empty()) {
        publish_local_file(result, output);
        std::cout << "output=" << output << '\n';
    }
    std::cout << "result=" << result << '\n';
    return true;
}
}
