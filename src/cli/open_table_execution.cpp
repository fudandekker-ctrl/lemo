#include "cspark/cli/open_table_execution.hpp"
#include "cspark/catalog/metadata_client.hpp"
#include "cspark/cli/sql_execution.hpp"
#include "cspark/cli/historical_execution.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/table/table.hpp"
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
fs::path absolute(const std::string &value) { return fs::absolute(value).lexically_normal(); }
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
TableDefinition hudi_source(const fs::path &table, const fs::path &receipt, Schema &physical) {
    bridge({"read", table.string(), receipt.string()});
    std::ifstream in(receipt.string() + ".wire");
    std::string magic; unsigned version = 0;
    require(bool(in >> magic >> version) && magic == "CSPARK_HUDI_READ" && (version == 1 || version == 2), "invalid Hudi read response");
    TableDefinition source; source.schema = metadata_schema(in);
    physical = version == 2 ? metadata_schema(in) : source.schema;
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
void bind_hudi_scan(ExecutionPlan &plan, const TableDefinition &source, Schema physical) {
    if (source.empty_source || physical == source.schema) return;
    // Stable logical IDs belong to SQL. Physical IDs are port-local and may
    // include Hudi metadata. Keep their conversion in this connector entry.
    for (const auto &field : source.schema) {
        auto found = std::find_if(physical.begin(), physical.end(), [&](const auto &p) { return p.name == field.name; });
        require(found != physical.end() && found->type == field.type, "Hudi physical column differs from logical schema");
        found->nullable = field.nullable;
    }
    const std::set<fs::path> files(source.files.begin(), source.files.end());
    for (auto &stage : plan.stages) {
        require(bool(stage.local_plan), "direct Hudi scan requires typed local plans");
        auto &local = *stage.local_plan;
        std::set<uint32_t> ports;
        for (const auto &task : stage.tasks) for (const auto &port : task.input_ports) {
            if (port.kind != PartitionReadKind::Source) continue;
            for (auto index : port.inputs) {
                const auto &input = task.inputs.at(index);
                require(!input.producer && input.uri.empty() && files.count(input.file), "unexpected Hudi source binding");
            }
            ports.insert(port.port);
        }
        if (ports.empty()) continue;
        for (auto &port : local.inputs) if (ports.count(port.id)) {
            require(port.schema == source.schema, "stale Hudi logical input schema"); port.schema = physical;
        }
        uint32_t next = 0;
        for (const auto &node : local.nodes) { require(node.id < UINT32_MAX, "local node identity exhausted"); next = std::max(next, node.id + 1); }
        std::vector<LocalPlanNode> scans;
        for (auto &node : local.nodes) if (node.kind == LocalNodeKind::Input && ports.count(node.input_port)) {
            auto scan = node; scan.id = next++; scan.schema = physical; scans.push_back(scan);
            node.kind = LocalNodeKind::Project; node.input_port = 0; node.children = {scan.id};
            for (const auto &field : node.schema) {
                const auto found = std::find_if(physical.begin(), physical.end(), [&](const auto &p) { return p.name == field.name; });
                node.expressions.push_back(std::make_shared<const BoundExpression>(BoundExpression{
                    ExpressionKind::Column, found->type, found->nullable, 0, found->id, {}, found->name, 0, {}}));
            }
        }
        local.nodes.insert(local.nodes.end(), scans.begin(), scans.end());
    }
    validate_plan(plan);
}
}
void write_native_table(const fs::path &source, const TaskIdentity &identity, const std::string &context, const std::atomic<bool> *stop) {
    std::istringstream in(context); std::string connector, epoch; unsigned version;
    require(bool(in >> connector >> version >> std::quoted(epoch)) && connector == "hudi-cow" && version == 1, "unsupported native write context");
    in >> std::ws; require(in.eof() && fs::path(epoch).is_absolute(), "invalid native write epoch");
    bridge({"distributed-attempt", epoch, remote_task_key(identity), source.string()}, stop);
}

bool run_open_table_cli(int argc, char **argv) {
    if (argc < 2) return false;
    const std::string command = argv[1];
    if (command == "hudi-dispatch") {
        require(argc >= 6, "hudi-dispatch EPOCH INPUT WORKER WORKER...");
        const auto epoch = absolute(argv[2]), input = absolute(argv[3]);
        auto source = discover_parquet_table({input});
        LocalPlan identity; identity.inputs = {{0,source.schema}};
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::SmallInt)identity.version=21;
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::Float)identity.version=22;
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::Blob)throw std::invalid_argument("Hudi dispatch of BLOB is not supported yet");
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::Timestamp)throw std::invalid_argument("Hudi dispatch of TIMESTAMP is not supported yet");
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::Time)throw std::invalid_argument("Hudi dispatch of TIME is not supported yet");
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::TinyInt)throw std::invalid_argument("Hudi dispatch of TINYINT is not supported yet");
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::UTinyInt)throw std::invalid_argument("Hudi dispatch of UTINYINT is not supported yet");
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::USmallInt)throw std::invalid_argument("Hudi dispatch of USMALLINT is not supported yet");
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::UInteger)throw std::invalid_argument("Hudi dispatch of UINTEGER is not supported yet");
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::UBigInt)throw std::invalid_argument("Hudi dispatch of UBIGINT is not supported yet");
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::TimestampTz)throw std::invalid_argument("Hudi dispatch of TIMESTAMP WITH TIME ZONE is not supported yet");
        for(const auto &field:source.schema)if(field.type.kind==TypeKind::Uuid)throw std::invalid_argument("Hudi dispatch of UUID is not supported yet");
        LocalPlanNode scan; scan.schema = source.schema; identity.nodes = {scan}; identity.outputs = {{0,0,true}};
        DatasetGraph data; data.result_dataset = 3;
        data.datasets = {{1,source.schema,source},{2,source.schema,{}},{3,source.schema,{}}};
        data.operators = {{0,identity,{{1,0,DataDistribution::Preserve,0}},{{0,2}}},
            {1,identity,{{2,0,DataDistribution::Hash,source.schema.front().id}},{{0,3}}}};
        auto plan = compile_rdd_graph(plan_rdds(data,2));
        plan_table_output(plan,source.schema);
        std::vector<Endpoint> workers; for (int i = 4; i < argc; ++i) workers.push_back(Endpoint::parse(argv[i]));
        NetworkCoordinator coordinator(epoch / "dispatch", workers);
        NativeWriteCallbacks native;
        native.prepare = [&](const TaskIdentity &id) {
            bridge({"distributed-reserve", epoch.string(), remote_task_key(id), std::to_string(id.task_id), std::to_string(id.attempt_id)});
            std::ostringstream out; out << "hudi-cow 1 " << std::quoted(epoch.string()); return out.str();
        };
        native.confirm = [&](const TaskIdentity &id, const std::string &, const ResultManifest &result) {
            require(result.outputs.size() == 1, "incomplete native task result");
            bridge({"distributed-verify", epoch.string(), remote_task_key(id), std::to_string(result.outputs[0].rows)});
        };
        const auto selected = coordinator.execute_table(plan, std::move(native));
        const auto staging = epoch / "selected.tmp";
        { std::ofstream out(staging); for (const auto &m : selected) out << remote_task_key(m.identity) << ' ' << m.outputs.at(0).rows << '\n';
          out.close(); require(bool(out), "cannot persist native selection"); }
        publish_local_file(staging, epoch / "selected.txt"); return true;
    }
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
            "file-sql|hudi-sql NEW_JOB (--sql SELECT | --bound-plan FILE | --historical-bound-plan FILE) --worker HOST:PORT [--input FILE --alias t --output NEW_FILE | --table HUDI_TABLE --read-receipt FILE --write bulk-insert --operation ID]");
    const auto job = absolute(argv[2]);
    std::string sql, alias = "t", mode, operation;
    fs::path table, output, bound_plan, receipt = job.string() + ".source";
    bool historical_plan=false;
    std::vector<fs::path> inputs; std::vector<Endpoint> workers;
    for (int i = 3; i < argc; i += 2) {
        const std::string option = argv[i], value = argv[i + 1];
        if (option == "--sql") sql = value;
        else if (option == "--bound-plan" || option == "--historical-bound-plan") { require(bound_plan.empty(), "duplicate bound plan"); bound_plan = absolute(value);historical_plan=option=="--historical-bound-plan"; }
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
    require(sql.empty() != bound_plan.empty(), "exactly one of --sql, --bound-plan or --historical-bound-plan required");
    require(!fs::exists(job) && !alias.empty() && !workers.empty(), "new job, alias and Workers required");
    const bool hudi = command == "hudi-sql";
    require(hudi ? (!table.empty() && output.empty() && (mode.empty() || mode == "bulk-insert" || mode == "distributed-bulk-insert") && mode.empty() == operation.empty()) :
        (table.empty() && mode.empty() && operation.empty() && !inputs.empty()), "unsupported table/write options");
    require(output.empty() || !fs::exists(output), "file output already exists; no overwrite/transaction implied");
    Schema physical;
    auto source = inputs.empty() ? hudi_source(table, receipt, physical) : discover_parquet_table(inputs);
    TableCatalog tables{{alias, source}};
    bool native_layout=false;
    auto plan = [&] {
        if(historical_plan)return compile_historical_saved_plan(read_bound_plan(bound_plan),tables,2).plan;
        if(physical.empty() || physical==source.schema)
            return bound_plan.empty()?compile_sql(sql,tables,2):compile_entry_plan(read_bound_plan(bound_plan),tables,2);
        auto query=bound_plan.empty()?bind_sql(sql,tables):read_bound_plan(bound_plan);
        if(!query.native_query)return compile_entry_plan(query,tables,2);
        NativeSourceLayout layout;layout.physical_schema=physical;
        for(const auto &field:source.schema) {
            const auto found=std::find_if(layout.physical_schema.begin(),layout.physical_schema.end(),[&](const auto &value){return value.name==field.name;});
            require(found!=layout.physical_schema.end() && found->type==field.type,"Hudi physical column differs from logical schema");
            found->nullable=field.nullable;
            layout.logical_to_physical.push_back(static_cast<uint32_t>(found-layout.physical_schema.begin()));
        }
        auto options=native_entry_options();
        options.source_layout=[alias,source,layout](const std::string &name,const TableDefinition &fixed)->std::optional<NativeSourceLayout> {
            require(name==alias && fixed.schema==source.schema && fixed.files==source.files,"stale Hudi source layout binding");
            return layout;
        };
        native_layout=true;
        return compile_native_entry(query,tables,2,options);
    }();
    if (!physical.empty() && !native_layout) bind_hudi_scan(plan, source, physical);
    NetworkCoordinator coordinator(job, workers);
    const auto result = coordinator.execute(plan);
    if (!mode.empty()) {
        const auto dir = job / "hudi-operation";
        if (mode == "distributed-bulk-insert") {
            std::vector<std::string> args{"write-distributed", table.string(), dir.string(), operation, result.string(), absolute(argv[0]).string()};
            for (const auto &worker : workers) args.push_back(worker.str());
            bridge(std::move(args));
        } else bridge({"write", table.string(), dir.string(), operation, result.string()});
        std::cout << "operation_directory=" << dir << '\n';
    } else if (!output.empty()) {
        publish_local_file(result, output);
        std::cout << "output=" << output << '\n';
    }
    std::cout << "result=" << result << '\n';
    return true;
}
}
