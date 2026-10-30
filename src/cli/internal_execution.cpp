#include "cspark/cli/sql_execution.hpp"
#include "cspark/cli/historical_execution.hpp"
#include "cspark/cli/internal_execution.hpp"
#include "cspark/transaction/internal.hpp"
#include "cspark/frontend/sql.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/catalog/metadata_client.hpp"
#include "cspark/table/table.hpp"
#include <algorithm>
#include <charconv>
#include <fstream>
#include <iostream>

namespace cspark {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(message);
}
int64_t revision(const std::string &s) {
    int64_t n = 0;
    auto p = std::from_chars(s.data(), s.data() + s.size(), n);
    require(p.ec == std::errc{} && p.ptr == s.data() + s.size() && n > 0, "invalid internal revision");
    return n;
}
} // namespace
void append_internal_table_sink(ExecutionPlan &plan, const Schema &schema) {
    plan_table_output(plan, schema);
}
namespace {
void print(const CatalogSnapshot &s) {
    std::cout << "committed table=" << s.table_id << " revision=" << s.revision << " metadata=" << s.metadata_uri << '\n';
}
}
bool run_internal_cli(int argc, char **argv) {
    if (argc < 2 || std::string(argv[1]).rfind("internal-", 0) != 0) return false;
    const std::string command = argv[1];
    require(argc >= 5, "internal command requires ENDPOINT WAREHOUSE and arguments");
    CatalogClient catalog(Endpoint::parse(argv[2]));
    InternalTransaction tx(catalog, argv[3]);
    if (command == "internal-create") {
        require(argc == 7, "internal-create ENDPOINT WAREHOUSE TABLE OPERATION SCHEMA_FILE");
        std::ifstream in(argv[6]);
        auto schema = metadata_schema(in);
        in >> std::ws; require(in.eof(), "trailing schema data");
        InternalWrite w{argv[5], argv[5], InternalWriteMode::Create,
                        {std::string("internal-") + argv[5], argv[4], 0, "", schema}, {}};
        tx.prepare(w); print(tx.commit(w.operation));
        return true;
    }
    if (command == "internal-resume" || command == "internal-status" ||
        command == "internal-abort" || command == "internal-reclaim") {
        require(argc == 5, "internal-resume|status|abort|reclaim ENDPOINT WAREHOUSE OPERATION");
        if (command == "internal-resume") print(tx.commit(argv[4]));
        else if (command == "internal-abort") { tx.abort(argv[4]); std::cout << "aborted\n"; }
        else if (command == "internal-reclaim") std::cout << "removed=" << tx.reclaim(argv[4]) << '\n';
        else {
            const auto state = tx.status(argv[4]);
            std::cout << (!state ? "absent" : *state == WriteState::Prepared ? "prepared" :
                         *state == WriteState::Committed ? "committed" : "aborted") << '\n';
        }
        return true;
    }
    require(command == "internal-sql", "unknown internal command");
    require(argc >= 11 && (argc - 5) % 2 == 0,
            "internal-sql ENDPOINT WAREHOUSE NEW_JOB --table TABLE (--sql SELECT | --bound-plan FILE | --historical-bound-plan FILE) --worker HOST:PORT "
            "[--write append|overwrite --operation ID --input FILE --revision N --alias NAME]");
    std::string table, sql, mode, operation, alias = "t";
    fs::path bound_plan;
    bool historical_plan=false;
    std::optional<int64_t> fixed;
    std::vector<Endpoint> workers;
    std::vector<fs::path> inputs;
    for (int i = 5; i < argc; i += 2) {
        const std::string key = argv[i], value = argv[i + 1];
        if (key == "--table" && table.empty()) table = value;
        else if (key == "--sql" && sql.empty()) sql = value;
        else if ((key == "--bound-plan" || key == "--historical-bound-plan") && bound_plan.empty()) {bound_plan = fs::absolute(value).lexically_normal();historical_plan=key=="--historical-bound-plan";}
        else if (key == "--alias") alias = value;
        else if (key == "--worker") workers.push_back(Endpoint::parse(value));
        else if (key == "--input") inputs.push_back(fs::absolute(value).lexically_normal());
        else if (key == "--write" && mode.empty()) mode = value;
        else if (key == "--operation" && operation.empty()) operation = value;
        else if (key == "--revision" && !fixed) fixed = revision(value);
        else throw std::invalid_argument("unknown or repeated internal SQL option: " + key);
    }
    require(sql.empty() != bound_plan.empty(), "exactly one of --sql, --bound-plan or --historical-bound-plan required");
    require(!table.empty() && !workers.empty(), "table and Workers required");
    require(mode.empty() || mode == "append" || mode == "overwrite", "invalid internal write mode");
    require(mode.empty() == operation.empty(), "write requires operation ID");
    require(inputs.empty() || !mode.empty(), "explicit input requires write mode");
    const auto base = catalog.load(table, fixed);
    const auto pinned = InternalTableFormat{}.plan(base, LocalFileIO{});
    const auto source = inputs.empty() ? pinned.table : discover_parquet_table(inputs);
    TableCatalog sources{{alias, source}};
    const auto bound=bound_plan.empty()?bind_sql(sql,sources):read_bound_plan(bound_plan);
    auto plan = historical_plan?compile_historical_saved_plan(bound,sources,2).plan:compile_entry_plan(bound,sources,2);
    const auto job = fs::absolute(argv[4]).lexically_normal();
    require(!fs::exists(job), "job already exists; use internal-resume for a prepared transaction");
    NetworkCoordinator coordinator(job, workers);
    if (mode.empty()) {
        const auto result = coordinator.execute(plan);
        std::cout << "result=" << result.string() << '\n';
        return true;
    }
    append_internal_table_sink(plan, base.schema);
    InternalWrite w{operation, coordinator.query_id(), mode == "append" ? InternalWriteMode::Append :
                    InternalWriteMode::Overwrite, base, {}};
    for (const auto &m : coordinator.execute_table(plan)) {
        // One terminal file per logical Task; multiple outputs require a later contract extension.
        require(m.outputs.size() == 1, "internal terminal Task must publish one Parquet file");
        const auto &f = m.outputs.front();
        const auto digest = fingerprint_local_file(f.path);
        require(digest.bytes == f.bytes, "selected output changed");
        w.selected.push_back({m.identity, {f.path.string(), f.rows, digest}});
    }
    tx.prepare(w);
    print(tx.commit(operation));
    return true;
}
} // namespace cspark
