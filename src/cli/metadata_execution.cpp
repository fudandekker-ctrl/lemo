#include "cspark/cli/sql_execution.hpp"
#include "cspark/cli/historical_execution.hpp"
#include "cspark/cli/metadata_execution.hpp"
#include "cspark/catalog/metadata_client.hpp"
#include "cspark/frontend/sql.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/table/table.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <iomanip>
#include <fstream>
#include <sstream>
#include <iostream>
#include <algorithm>
namespace cspark {
namespace fs = std::filesystem;
namespace {
void require(bool ok, const std::string &s) {
    if (!ok)
        throw std::invalid_argument(s);
}
MetadataTable parse_table(const std::string &s) {
    return resolve_metadata_table(s);
}
TableDefinition definition(const MetadataRead &r) {
    TableDefinition t;
    t.schema = r.schema;
    for (const auto &p : r.files)
        t.files.emplace_back(p);
    t.empty_source = t.files.empty();
    t.snapshot = SourceSnapshot{r.table_id, r.revision, r.metadata, r.snapshot};
    return t;
}
void save(const fs::path &p, const std::string &s) {
    const auto staging = fs::path(p.string() + ".staging");
    std::ofstream out(staging, std::ios::binary);
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out << s;
    out.close();
    publish_local_file(staging, p);
}
} // namespace
bool run_metadata_cli(int argc, char **argv) {
    if (argc < 2 || std::string(argv[1]).rfind("metadata-", 0) != 0)
        return false;
    const std::string command = argv[1];
    require(argc >= 4, "metadata command requires endpoint and arguments");
    MetadataClient client(Endpoint::parse(argv[2]));
    if (command == "metadata-catalog") {
        const std::string action = argv[3];
        if (action == "list") {
            require(argc == 4, "metadata-catalog ENDPOINT list");
            for (const auto &c : client.list_catalogs()) {
                metadata_catalog(std::cout, c); std::cout << '\n';
            }
        } else if (action == "describe" || action == "describe-v2") {
            require(argc == 5, "metadata-catalog ENDPOINT describe|describe-v2 NAME");
            if (action == "describe-v2") metadata_catalog_description(std::cout, client.describe_catalog_v2(argv[4]));
            else metadata_catalog(std::cout, client.describe_catalog(argv[4]));
            std::cout << '\n';
        } else if (action == "attach") {
            require(argc == 8, "metadata-catalog ENDPOINT attach NAME CONNECTOR WAREHOUSE OPERATION");
            client.attach_catalog(argv[4], argv[5], argv[6], argv[7]); std::cout << "ok\n";
        } else if (action == "detach") {
            require(argc == 6, "metadata-catalog ENDPOINT detach NAME OPERATION");
            client.detach_catalog(argv[4], argv[5]); std::cout << "ok\n";
        } else if (action == "refresh") {
            require(argc == 5, "metadata-catalog ENDPOINT refresh NAME");
            client.refresh_catalog(argv[4]); std::cout << "ok\n";
        } else {
            require(action == "create" || action == "rename" || action == "drop", "unknown catalog action");
            require(argc == (action == "rename" ? 7 : 6),
                    "metadata-catalog ENDPOINT create|drop NAME OPERATION; rename NAME NEW_NAME OPERATION");
            if (action == "create") client.create_catalog(argv[4], argv[5]);
            else if (action == "drop") client.drop_catalog(argv[4], argv[5]);
            else client.rename_catalog(argv[4], argv[5], argv[6]);
            std::cout << "ok\n";
        }
        return true;
    }
    if (command == "metadata-namespace") {
        const std::string action = argv[3];
        require(argc >= 5, "metadata-namespace ENDPOINT ACTION CATALOG [NAMESPACE OPERATION key=value...]");
        if (action == "list") {
            require(argc == 5, "namespace list requires CATALOG");
            for (const auto &n : client.list_namespaces(argv[4])) {
                metadata_namespace(std::cout, n); std::cout << '\n';
            }
        } else if (action == "describe") {
            require(argc == 6, "namespace describe requires CATALOG NAMESPACE");
            metadata_namespace(std::cout, client.describe_namespace(argv[4], argv[5])); std::cout << '\n';
        } else {
            require(action == "create" || action == "replace" || action == "drop", "unknown namespace action");
            require(argc >= 7 && (action != "drop" || argc == 7), "namespace mutation requires CATALOG NAMESPACE OPERATION");
            MetadataProperties properties;
            for (int n = 7; n < argc; ++n) {
                std::string pair = argv[n]; auto equal = pair.find('=');
                require(equal != pair.npos && properties.emplace(pair.substr(0, equal), pair.substr(equal + 1)).second,
                        "expected unique key=value properties");
            }
            if (action == "create") client.create_namespace(argv[4], argv[5], argv[6], properties);
            else if (action == "replace") client.replace_namespace_properties(argv[4], argv[5], argv[6], properties);
            else client.drop_namespace(argv[4], argv[5], argv[6]);
            std::cout << "ok\n";
        }
        return true;
    }
    if (command == "metadata-tables") {
        require(argc == 5, "metadata-tables ENDPOINT CATALOG NAMESPACE");
        for (const auto &t : client.list_tables(argv[3], argv[4])) {
            metadata_table(std::cout, t); std::cout << '\n';
        }
        return true;
    }
    if (command == "metadata-describe" || command == "metadata-describe-v2" || command == "metadata-exists") {
        require(argc == 4, "metadata-describe|metadata-describe-v2|metadata-exists ENDPOINT [CATALOG.][NAMESPACE.]TABLE");
        auto t = parse_table(argv[3]);
        if (command == "metadata-exists") std::cout << client.table_exists(t) << '\n';
        else if (command == "metadata-describe-v2") {
            metadata_table_description(std::cout, client.describe_table_v2(t)); std::cout << '\n';
        }
        else { metadata_table_info(std::cout, client.describe_table(t)); std::cout << '\n'; }
        return true;
    }
    if(command=="metadata-rpc") {
        require(argc==4,"metadata-rpc ENDPOINT LOCAL_COMMAND");
        std::istringstream in(argv[3]);std::string verb;in>>verb;
        const auto text=[&]{std::string value;require(bool(in>>std::quoted(value)),"missing local command value");return value;};
        const auto end=[&]{in>>std::ws;require(in.eof(),"trailing local command data");};
        if(verb=="create") {auto table=metadata_table(in);auto op=text();auto schema=metadata_schema(in);end();metadata_read(std::cout,client.create(table,op,schema));}
        else if(verb=="acquire" || verb=="release") {
            auto table=metadata_table(in);auto id=text();int64_t revision=0;
            if(verb=="acquire"){require(bool(in>>revision),"missing revision");end();metadata_read(std::cout,client.acquire(table,id,revision));}
            else {end();client.release(table,id);std::cout<<"ok";}
        } else {
            auto write=metadata_write(in);
            if(verb=="seal"){auto files=metadata_files(in);end();client.seal(write,files);std::cout<<"ok";}
            else {end();
                if(verb=="begin"){client.begin(write);std::cout<<"ok";}
                else if(verb=="commit")metadata_read(std::cout,client.commit(write));
                else if(verb=="status")std::cout<<client.status(write);
                else if(verb=="abort"){client.abort(write);std::cout<<"aborted";}
                else if(verb=="reclaim"){client.reclaim(write);std::cout<<"aborted";}
                else throw std::invalid_argument("unknown local metadata command");
            }
        }
        std::cout<<'\n';return true;
    }
    if (command == "metadata-create") {
        require(argc == 6, "metadata-create ENDPOINT CATALOG.NS.TABLE OPERATION SCHEMA_FILE");
        std::ifstream in(argv[5]);
        auto schema = metadata_schema(in);
        in >> std::ws;
        require(in.eof(), "trailing schema data");
        auto r = client.create(parse_table(argv[3]), argv[4], schema);
        std::cout << "committed table=" << r.table_id << " metadata=" << r.metadata << '\n';
        return true;
    }
    const auto job = fs::absolute(argv[3]).lexically_normal();
    if (command == "metadata-resume" || command == "metadata-abort" || command == "metadata-reclaim") {
        require(argc == 4, "recovery requires original job directory");
        std::ifstream in(job / "metadata-write.txt");
        auto write = metadata_write(in);
        in >> std::ws;
        require(in.eof(), "invalid recovery write");
        if (command == "metadata-abort") {
            client.abort(write);
            std::cout << "aborted\n";
            return true;
        }
        if (command == "metadata-reclaim") {
            client.reclaim(write);
            std::cout << "reclaimed acknowledged aborted objects\n";
            return true;
        }
        auto state = client.status(write);
        if (state == "preparing") {
            std::ifstream selected(job / "metadata-selected.txt");
            auto files = metadata_files(selected);
            selected >> std::ws;
            require(selected.eof(),
                    "selected handoff unavailable; computation is never implicitly restarted");
            client.seal(write, files);
        }
        auto result = client.commit(write);
        std::cout << "committed metadata=" << result.metadata << '\n';
        return true;
    }
    require(command == "metadata-sql", "unknown metadata command");
    require(argc >= 8 && (argc - 4) % 2 == 0,
            "metadata-sql ENDPOINT NEW_JOB --table CATALOG.NS.TABLE (--sql SELECT | --bound-plan FILE | --historical-bound-plan FILE) [--input FILE --alias NAME "
            "--write append|overwrite --request-id ID --worker HOST:PORT]");
    MetadataTable table;
    std::string sql, alias = "t", mode, operation;
    fs::path bound_path;
    bool historical_plan=false;
    std::vector<Endpoint> workers;
    std::vector<fs::path> inputs;
    for (int i = 4; i < argc; i += 2) {
        std::string k = argv[i], v = argv[i + 1];
        if (k == "--table")
            table = parse_table(v);
        else if (k == "--sql")
            sql = v;
        else if ((k == "--bound-plan" || k == "--historical-bound-plan") && bound_path.empty()) {
            bound_path = fs::absolute(v);historical_plan=k=="--historical-bound-plan";
        }
        else if (k == "--alias")
            alias = v;
        else if (k == "--write")
            mode = v;
        else if (k == "--request-id")
            operation = v;
        else if (k == "--worker")
            workers.push_back(Endpoint::parse(v));
        else if (k == "--input")
            inputs.emplace_back(fs::absolute(v));
        else
            throw std::invalid_argument("unknown metadata SQL option");
    }
    require(sql.empty() != bound_path.empty(), "exactly one of --sql, --bound-plan or --historical-bound-plan required");
    require(!table.name.empty() && !workers.empty(),
            "table, SQL and at least one Worker required");
    require(mode.empty() || mode == "append" || mode == "overwrite", "invalid write mode");
    require(mode.empty() == operation.empty(), "write requires operation ID");
    require(!fs::exists(job), "job directory already exists; use metadata-resume");
    const std::string read_id = "cli-" + job.filename().string() + "-" +
                                std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
    auto read = client.acquire(table, read_id);
    struct Release {
        MetadataClient &client;
        MetadataTable t;
        std::string id;
        ~Release() {
            try {
                client.release(t, id);
            } catch (...) {
            }
        }
    } release{client, table, read_id};
    auto source = inputs.empty() ? definition(read) : discover_parquet_table(inputs);
    TableCatalog sources{{alias, source}};
    auto bound = bound_path.empty() ? bind_sql(sql, sources) : read_bound_plan(bound_path);
    auto plan = historical_plan?compile_historical_saved_plan(bound,sources,2).plan:compile_entry_plan(bound,sources,2);
    if (mode.empty()) {
        NetworkCoordinator coordinator(job, workers);
        std::cout << "result=" << coordinator.execute(plan) << '\n';
        return true;
    }
    plan_table_output(plan, read.schema);
    NetworkCoordinator coordinator(job, workers);
    MetadataWrite write{table,         operation,           coordinator.query_id(), read.table_id,
                        read.metadata, mode == "overwrite", read.schema_id,         read.schema};
    std::ostringstream saved;
    metadata_write(saved, write);
    save(job / "metadata-write.txt", saved.str());
    client.begin(write);
    auto manifests = coordinator.execute_table(plan);
    std::vector<MetadataFile> files;
    for (const auto &m : manifests)
        for (const auto &f : m.outputs) {
            auto digest = fingerprint_local_file(f.path);
            require(digest.bytes == f.bytes, "selected output size changed");
            files.push_back({m.identity.query_id, m.identity.stage_id, m.identity.task_id,
                             m.identity.attempt_id, f.path.string(), f.rows, f.bytes, digest.sha256});
        }
    std::ostringstream selected;
    metadata_files(selected, files);
    save(job / "metadata-selected.txt", selected.str());
    client.seal(write, files);
    auto result = client.commit(write);
    std::cout << "committed metadata=" << result.metadata << " snapshot=" << result.snapshot << '\n';
    return true;
}
} // namespace cspark
