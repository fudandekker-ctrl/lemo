#include "cspark/frontend/sql.hpp"
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <spawn.h>
#include <sstream>
#include <iomanip>
#include <stdexcept>
#include <sys/wait.h>
#include <unistd.h>

extern char **environ;
namespace cspark {
namespace fs = std::filesystem;
namespace {
[[noreturn]] void fail(const std::string &message) {
    throw std::invalid_argument("PG frontend: " + message);
}
struct Workspace {
    fs::path path;
    Workspace() {
        auto pattern = (fs::temp_directory_path() / "cspark-pg-XXXXXX").string();
        std::vector<char> buffer(pattern.begin(), pattern.end()); buffer.push_back('\0');
        const auto created = mkdtemp(buffer.data());
        if (!created) fail("cannot create private workspace");
        path = created;
    }
    ~Workspace() { std::error_code error; fs::remove_all(path, error); }
};
void write(const fs::path &path, const std::string &text) {
    std::ofstream out(path); out << text;
    if (!out) fail("cannot write compilation input");
}
}
BoundPlan bind_sql_private_for_debug(const std::string &sql, const TableCatalog &tables) {
    if (sql.empty() || sql.size() > 65536 || sql.find('\0') != std::string::npos) fail("invalid SQL length or embedded NUL");
    if (tables.empty() || tables.size() > 2) fail("requires one or two registered sources");
    std::ostringstream bindings;
    bindings << "CSPARK_SOURCE_BINDINGS 1\nsources " << tables.size() << '\n';
    for (const auto &entry : tables) {
        BoundPlan seed; seed.source_name = entry.first; seed.source_schema = entry.second.schema; seed.snapshot = entry.second.snapshot;
        BoundPlanNode scan; scan.id = 1; scan.kind = BoundNodeKind::Scan;
        BoundPlanNode project; project.id = 2; project.input = 1; project.kind = BoundNodeKind::Project;
        uint32_t id = 0;
        for (const auto &field : seed.source_schema) {
            auto output = field; output.id = ++id;
            PlanExpression expression; expression.type = field.type; expression.field_id = field.id;
            project.outputs.push_back({output, expression});
        }
        seed.nodes = {scan, project};
        bindings << "source " << std::quoted(encode_bound_plan(seed)) << '\n';
    }
    Workspace workspace;
    write(workspace.path / "source.bound", bindings.str());
    write(workspace.path / "query.sql", sql);
    const auto override_deps = std::getenv("CSPARK_PG_FRONTEND_DEPS");
    std::vector<std::string> command{CSPARK_PYTHON, CSPARK_PG_DRIVER,
        "--seed", (workspace.path / "source.bound").string(), "--sql", (workspace.path / "query.sql").string(),
        "--deps", override_deps ? override_deps : CSPARK_PG_DEPS,
        "--run", (workspace.path / "planner").string(), "--output", (workspace.path / "plan.bound").string()};
    std::vector<char *> args;
    for (auto &arg : command) args.push_back(arg.data());
    args.push_back(nullptr);
    pid_t pid;
    const int error = posix_spawn(&pid, args[0], nullptr, nullptr, args.data(), environ);
    if (error) fail("cannot launch planner: " + std::string(std::strerror(error)));
    int status = 0;
    while (waitpid(pid, &status, 0) < 0) if (errno != EINTR) fail("cannot wait for planner");
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
        fail("compilation failed; see PG diagnostic above (no legacy fallback)");
    auto result = read_bound_plan(workspace.path / "plan.bound");
    // The private planner may select a registered source or use it twice in a
    // self Join, but cannot replace its Schema or fixed snapshot identity.
    const auto check = [&](const std::string &name, const Schema &schema, const std::optional<SourceSnapshot> &snapshot) {
        const auto entry = tables.find(name);
        if (entry == tables.end() || entry->second.schema != schema || bool(snapshot) != bool(entry->second.snapshot))
            fail("planner changed source identity or schema");
        if (snapshot) {
            const auto &actual = *entry->second.snapshot;
            if (snapshot->table_id != actual.table_id || snapshot->catalog_revision != actual.catalog_revision ||
                snapshot->metadata_uri != actual.metadata_uri || snapshot->snapshot_id != actual.snapshot_id)
                fail("planner changed fixed source snapshot");
        }
    };
    if (result.relational) for (const auto &relation : result.relational->relations)
        check(relation.table, relation.definition.schema, relation.definition.snapshot);
    else check(result.source_name, result.source_schema, result.snapshot);
    return result;
}
} // namespace cspark
