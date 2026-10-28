#include "cspark/cli/internal_execution.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/optimizer_feedback.hpp"
#include "cluster.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/master/local_scheduler.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/master/attempt_checkpoint.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/frontend/sql.hpp"
#include "cspark/plan/bound_plan.hpp"
#include "cspark/table/table.hpp"
#include "cspark/catalog/catalog_service.hpp"
#include "cspark/table/scan.hpp"
#include "cspark/transaction/append.hpp"
#include "cspark/cli/insert_execution.hpp"
#include "cspark/cli/metadata_execution.hpp"
#include "cspark/cli/open_table_execution.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/transaction/file_publication.hpp"
#include "cspark/storage/s3_write.hpp"

#include <chrono>
#include <cstdlib>
#include <charconv>
#include <algorithm>
#include <map>
#include <fstream>
#include <filesystem>
#include <iostream>
#include <string>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;
using cspark::DuckDBExecutor;
using cspark::sql_string;

namespace {
constexpr int partitions = 2;
std::unique_ptr<cspark::FileIO> read_file_io(const std::string &storage, const fs::path &extensions) {
    if (storage == "s3") return std::make_unique<cspark::S3FileIO>(extensions);
    if (storage == "hdfs") {
        const auto env = [](const char *name) {
            const auto value = std::getenv(name); return std::string(value ? value : "");
        };
        return std::make_unique<cspark::HdfsFileIO>(extensions, env("CSPARK_HDFS_ENDPOINT"),
            env("CSPARK_HDFS_AUTHORITY"), env("CSPARK_HDFS_USER"));
    }
    return std::make_unique<cspark::LocalFileIO>();
}


std::string scan(const std::vector<fs::path> &paths) {
    std::string sql = "read_parquet([";
    for (size_t i = 0; i < paths.size(); ++i) {
        if (i) sql += ",";
        sql += sql_string(fs::absolute(paths[i]).string());
    }
    return sql + "])";
}

void copy(DuckDBExecutor &executor, const std::string &select, const fs::path &path) {
    executor.query("COPY (" + select + ") TO " + sql_string(path.string()) + " (FORMAT PARQUET)");
}

cspark::TaskSpec make_task(const fs::path &job, cspark::TaskOperation operation, uint32_t task,
                          const std::vector<cspark::TaskInput> &inputs, uint32_t attempt = 0) {
    cspark::TaskSpec spec;
    const bool partial = operation == cspark::TaskOperation::PartialSum;
    spec.identity = {job.filename().string(), partial ? 0U : 1U, task, attempt};
    spec.operation = operation;
    spec.inputs = inputs;
    spec.legacy.partition_count = partitions;
    spec.legacy.output_partition = partial ? 0 : task;
    spec.legacy.local_sql = partial ?
        "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS partial_sum FROM input GROUP BY user_id" :
        "SELECT user_id, SUM(partial_sum) AS total FROM input GROUP BY user_id";
    spec.output_directory = job / cspark::task_name(spec.identity);
    return spec;
}

std::vector<cspark::ResultManifest> run_stage(const fs::path &executable,
                                             const std::vector<cspark::TaskSpec> &specs) {
    cspark::LocalScheduler scheduler(executable);
    return scheduler.run(specs);
}

fs::path aggregate(const fs::path &executable, const fs::path &job, const std::vector<fs::path> &inputs) {
    const auto plan = cspark::aggregate_plan(inputs);
    const auto order = cspark::validate_plan(plan);
    for (const auto &input : inputs) {
        if (!fs::is_regular_file(input)) throw std::runtime_error("missing input: " + input.string());
    }
    fs::create_directories(job.parent_path());
    if (!fs::create_directory(job)) throw std::runtime_error("job directory must not already exist");
    const auto started = std::chrono::steady_clock::now();
    { std::ofstream out(job / "plan.txt"); out << cspark::describe_plan(plan);
      if (!out) throw std::runtime_error("cannot save local plan"); }
    std::map<uint32_t, std::vector<cspark::ResultManifest>> completed;
    uintmax_t shuffle_bytes = 0;
    for (auto id : order) {
        const auto &stage = *std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &item) { return item.id == id; });
        std::vector<cspark::TaskSpec> tasks;
        for (const auto &task : stage.tasks) {
            const cspark::TaskIdentity identity{job.filename().string(), id, task.id, 0};
            auto spec = cspark::plan_task_spec(plan, stage, task, identity, job / cspark::task_name(identity));
            spec.inputs.clear();
            for (const auto &input : task.inputs) {
                if (input.empty || !input.uri.empty()) spec.inputs.push_back({{}, 0, input.uri, input.empty});
                else if (!input.producer) spec.inputs.push_back({input.file, fs::file_size(input.file)});
                else {
                    const auto ref = *input.producer;
                    const auto &producers = completed.at(ref.stage_id);
                    const auto &producer = *std::find_if(producers.begin(), producers.end(),
                        [&](const auto &item) { return item.identity.task_id == ref.task_id; });
                    const auto &file = *std::find_if(producer.outputs.begin(), producer.outputs.end(),
                        [&](const auto &item) { return item.partition == ref.partition && item.port == ref.port; });
                    spec.inputs.push_back({file.path, file.bytes});
                }
                spec.inputs.back().range = input.range;
            }
            tasks.push_back(std::move(spec));
        }
        auto selected = run_stage(executable, tasks);
        if (id != plan.result_stage) for (const auto &result : selected)
            for (const auto &output : result.outputs) shuffle_bytes += output.bytes;
        completed.emplace(id, std::move(selected));
    }
    const auto &reduce_results = completed.at(plan.result_stage);
    std::vector<fs::path> results;
    for (const auto &result : reduce_results) {
        for (const auto &output : result.outputs) if (output.port == plan.result_port) results.push_back(output.path);
    }
    DuckDBExecutor coordinator((job / "coordinator-spill").string());
    const auto temporary = job / "result.tmp.parquet";
    const auto final = job / "result.parquet";
    copy(coordinator, "SELECT * FROM " + scan(results), temporary);
    fs::rename(temporary, final);
    const auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
    std::cout << "query=" << job.filename().string() << " shuffle_bytes=" << shuffle_bytes
              << " elapsed_seconds=" << seconds << " result=" << final << '\n';
    return final;
}

int64_t scalar(DuckDBExecutor &executor, const std::string &sql) {
    int64_t value = -1;
    executor.query(sql, [&](duckdb_data_chunk chunk) {
        value = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0)));
        return true;
    });
    return value;
}

void verify(DuckDBExecutor &executor, const std::vector<fs::path> &inputs, const fs::path &result) {
    const auto expected = "SELECT user_id, CAST(SUM(amount) AS DECIMAL(38,0)) AS total FROM " +
                          scan(inputs) + " GROUP BY user_id";
    const auto actual = "SELECT user_id, total FROM " + scan({result});
    const auto mismatch = scalar(executor, "SELECT COUNT(*)::BIGINT FROM ((" + expected + " EXCEPT ALL " + actual +
                                ") UNION ALL (" + actual + " EXCEPT ALL " + expected + ")) AS differences");
    if (mismatch != 0) throw std::runtime_error("distributed result differs from single DuckDB baseline");
}

void self_test(const fs::path &executable, const fs::path &root) {
    if (!fs::create_directory(root)) throw std::runtime_error("self-test root must be fresh");
    DuckDBExecutor fixture((root / "fixture-spill").string());
    struct Case { std::string name; std::string left; std::string right; };
    const std::vector<Case> cases = {
        {"null-negative-boundary",
         "VALUES (1::BIGINT,10::BIGINT),(2,20),(NULL,4),(3,NULL),(-1,7),(-9223372036854775808,2)",
         "VALUES (1::BIGINT,30::BIGINT),(2,-5),(NULL,6),(3,NULL),(-1,8),(-9223372036854775808,3)"},
        {"empty", "SELECT 1::BIGINT, 1::BIGINT WHERE false", "SELECT 1::BIGINT, 1::BIGINT WHERE false"},
        {"empty-partition", "VALUES (0::BIGINT,1::BIGINT)", "VALUES (2::BIGINT,3::BIGINT)"},
        {"wide-sum", "VALUES (1::BIGINT,9223372036854775807::BIGINT),(1,9223372036854775807)",
         "VALUES (1::BIGINT,-9223372036854775807::BIGINT),(2,9007199254740993)"},
        {"skew", "SELECT (i % 3)::BIGINT, 1::BIGINT FROM range(100000) t(i)",
         "SELECT (i % 3)::BIGINT, 2::BIGINT FROM range(100000) t(i)"}
    };
    for (const auto &test : cases) {
        const auto folder = root / test.name;
        fs::create_directory(folder);
        const std::vector<fs::path> inputs = {folder / "a.parquet", folder / "b.parquet"};
        copy(fixture, "SELECT col0 AS user_id, col1 AS amount FROM (" + test.left + ") AS t(col0,col1)", inputs[0]);
        copy(fixture, "SELECT col0 AS user_id, col1 AS amount FROM (" + test.right + ") AS t(col0,col1)", inputs[1]);
        const auto output = aggregate(executable, folder / "query-0", inputs);
        verify(fixture, inputs, output);
        std::cout << "PASS " << test.name << '\n';
    }
    // A valid first map and invalid second map must not publish a final result.
    const auto invalid = root / "invalid.parquet";
    copy(fixture, "SELECT 1.5::DOUBLE AS user_id, 1::BIGINT AS amount", invalid);
    bool rejected = false;
    try { aggregate(executable, root / "failed-query", {root / "skew/a.parquet", invalid}); }
    catch (const std::exception &) { rejected = true; }
    if (!rejected || fs::exists(root / "failed-query/result.parquet")) {
        throw std::runtime_error("failed worker published a final result");
    }
    std::cout << "PASS worker failure propagation\n";
    rejected = false;
    try { aggregate(executable, root / "skew/query-0", {root / "skew/a.parquet", root / "skew/b.parquet"}); }
    catch (const std::exception &) { rejected = true; }
    if (!rejected) throw std::runtime_error("existing job directory was accepted");
    rejected = false;
    try { aggregate(executable, root / "missing-query", {root / "missing.parquet", invalid}); }
    catch (const std::exception &) { rejected = true; }
    if (!rejected || fs::exists(root / "missing-query")) throw std::runtime_error("missing input was accepted");
    std::cout << "PASS existing output and missing input rejection\n";

    // Exercise attempt selection through serialized tasks and real child processes.
    const auto job = root / "attempt-selection";
    fs::create_directory(job);
    const auto first = root / "skew/a.parquet";
    const auto second = root / "skew/b.parquet";
    const auto stale = make_task(job, cspark::TaskOperation::PartialSum, 0, {{second, fs::file_size(second)}});
    run_stage(executable, {stale});
    const auto current = make_task(job, cspark::TaskOperation::PartialSum, 0, {{first, fs::file_size(first)}}, 1);
    const auto other = make_task(job, cspark::TaskOperation::PartialSum, 1, {{second, fs::file_size(second)}});
    const auto selected = run_stage(executable, {current, other});
    copy(fixture, "SELECT 0::BIGINT AS user_id, 999999::DECIMAL(38,0) AS partial_sum",
         current.output_directory / "unlisted.parquet");
    std::vector<cspark::TaskSpec> reducers;
    for (int partition = 0; partition < partitions; ++partition) {
        reducers.push_back(make_task(job, cspark::TaskOperation::FinalSum, partition,
                                    cspark::select_partition(selected, partition)));
    }
    const auto reduced = run_stage(executable, reducers);
    std::vector<fs::path> files;
    for (const auto &manifest : reduced) {
        for (const auto &file : manifest.outputs) files.push_back(file.path);
    }
    const auto combined = job / "selected-result.parquet";
    copy(fixture, "SELECT * FROM " + scan(files), combined);
    verify(fixture, {first, second}, combined);
    std::cout << "PASS multiprocess selected attempt excludes stale and unlisted files\n";
}
void run_sql_cli(int argc, char **argv) {
    const bool explain = std::string(argv[1]) == "explain";
    const bool insert = std::string(argv[1]) == "insert";
    const int start = explain ? 2 : 3;
    cspark::TableCatalog tables;
    std::optional<cspark::Endpoint> catalog_endpoint;
    std::vector<std::string> catalog_tables, external_tables;
    std::string storage = "local";
    fs::path extension_directory = fs::path(argv[0]).parent_path().parent_path() / ".deps/duckdb_extensions";
    std::vector<cspark::Endpoint> workers;
    cspark::NetworkOptions options;
    std::string sql, request_id, s3_prefix;
    fs::path write_directory, bound_plan_path;
    int64_t snapshot_id = 0, timestamp_ms = 0;
    const auto positive = [](const std::string &value) {
        int64_t number = 0;
        const auto parsed = std::from_chars(value.data(), value.data() + value.size(), number);
        if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || number <= 0)
            throw std::invalid_argument("write identity requires positive integer");
        return number;
    };
    uint32_t count = 2;
    cspark::JoinStrategy strategy = cspark::JoinStrategy::Auto;
    cspark::ScanPlanningOptions scan;
    cspark::RelationalOptimizerOptions optimizer;
    bool count_set = false, host_set = false, sql_set = false, strategy_set = false;
    bool analyze_statistics = false;
    for (int i = start; i < argc; i += 2) {
        if (i + 1 >= argc) throw std::invalid_argument("missing option value");
        const std::string key = argv[i], value = argv[i + 1];
        if (key == "--catalog" && !catalog_endpoint) catalog_endpoint = cspark::Endpoint::parse(value);
        else if (key == "--catalog-table") catalog_tables.push_back(value);
        else if (!insert && key == "--external-iceberg") external_tables.push_back(value);
        else if (insert && key == "--request-id" && request_id.empty() && !value.empty()) request_id = value;
        else if (insert && key == "--snapshot-id" && !snapshot_id) snapshot_id = positive(value);
        else if (insert && key == "--timestamp-ms" && !timestamp_ms) timestamp_ms = positive(value);
        else if (insert && key == "--write-directory" && write_directory.empty() && !value.empty()) write_directory = fs::absolute(value).lexically_normal();
        else if (insert && key == "--s3-prefix" && s3_prefix.empty() && !value.empty()) s3_prefix = value;
        else if (key == "--optimizer-rule") {
            const auto equal=value.find('=');
            if(equal==std::string::npos || (value.substr(equal+1)!="on" && value.substr(equal+1)!="off"))throw std::invalid_argument("--optimizer-rule requires NAME=on|off");
            cspark::set_optimizer_rule(optimizer,value.substr(0,equal),value.substr(equal+1)=="on");
        }
        else if (key == "--projection-normalization") {
            if(value!="on" && value!="off")throw std::invalid_argument("--projection-normalization requires on or off");
            optimizer.projection_normalization=value=="on";
        }
        else if (key == "--aqe-rule") {
            const auto equal = value.find('=');
            if (equal == std::string::npos || (value.substr(equal+1) != "on" && value.substr(equal+1) != "off"))
                throw std::invalid_argument("--aqe-rule requires NAME=on|off");
            cspark::set_adaptive_rule(options.aqe_rules, value.substr(0,equal), value.substr(equal+1)=="on");
        }
        else if (key == "--aqe") {
            if (value != "on" && value != "off") throw std::invalid_argument("--aqe requires on or off");
            options.aqe_enabled = value == "on";
        }
        else if (key == "--analyze-statistics") {
            if (value != "on" && value != "off") throw std::invalid_argument("--analyze-statistics requires on or off");
            analyze_statistics = value == "on";
        }
        else if (key == "--extensions") extension_directory = value;
        else if (key == "--scan-max-bytes" || key == "--scan-open-cost-bytes" || key == "--scan-min-partitions") {
            uint64_t bytes = 0; const auto parsed = std::from_chars(value.data(), value.data()+value.size(), bytes);
            if (parsed.ec != std::errc{} || parsed.ptr != value.data()+value.size() || (key == "--scan-min-partitions" && bytes > 10000))
                throw std::invalid_argument("invalid scan planning option: "+key);
            if (key == "--scan-max-bytes") scan.max_partition_bytes = bytes;
            else if (key == "--scan-open-cost-bytes") scan.open_cost_bytes = bytes;
            else scan.minimum_partitions = static_cast<uint32_t>(bytes);
        }
        else if (key == "--join-strategy" && !strategy_set && (value == "shuffle" || value == "broadcast-right" || value == "auto")) {
            strategy_set = true;
            strategy = value == "shuffle" ? cspark::JoinStrategy::Shuffle : value == "broadcast-right" ? cspark::JoinStrategy::BroadcastRight : cspark::JoinStrategy::Auto;
        }
        else if (key == "--storage" && (value == "local" || value == "s3" || value == "hdfs")) storage = value;
        else if (key == "--table") {
            const auto equal = value.find('=');
            if (equal == std::string::npos || equal == 0 || equal + 1 == value.size())
                throw std::invalid_argument("table registration requires name=file");
            tables[value.substr(0, equal)].files.push_back(value.substr(equal + 1));
        } else if (!insert && key == "--bound-plan" && bound_plan_path.empty() && !value.empty()) { bound_plan_path = value; }
        else if (key == "--sql" && !sql_set) { sql = value; sql_set = true; }
        else if (key == "--worker" && !explain) workers.push_back(cspark::Endpoint::parse(value));
        else if (key == "--advertise-host" && !explain && !host_set) { options.advertise_host = value; host_set = true; }
        else if (key == "--partitions" && !count_set) {
            const auto parsed = std::from_chars(value.data(), value.data() + value.size(), count);
            if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || count == 0 || count > 10000)
                throw std::invalid_argument("partitions must be an integer in 1..10000");
            count_set = true;
        } else throw std::invalid_argument("unknown, repeated, or inapplicable SQL option: " + key);
    }
    scan.validate();
    if (insert) {
        if (storage == "hdfs") throw std::invalid_argument("HDFS INSERT is not supported");
        throw std::invalid_argument("Legacy INSERT CLI is unsupported; use resident PG INSERT SELECT for registered internal tables");
    }
    std::optional<cspark::BoundPlan> public_plan;
    if (!bound_plan_path.empty()) {
        if (sql_set) throw std::invalid_argument("--bound-plan forbids --sql");
        public_plan = cspark::read_bound_plan(bound_plan_path);
    }
    const auto fixed_source = [&](const std::string &name) {
        cspark::TableDefinition result;
        if (!public_plan) throw std::invalid_argument("fixed source requires a bound plan");
        if (const auto *relations = cspark::bound_relations(*public_plan)) {
            bool found = false;
            for (const auto &relation : *relations) if (relation.table == name) {
                if (found) {
                    const auto &a = result.snapshot, &b = relation.definition.snapshot;
                    if (result.schema != relation.definition.schema || bool(a) != bool(b) ||
                        (a && (a->table_id != b->table_id || a->catalog_revision != b->catalog_revision ||
                               a->metadata_uri != b->metadata_uri || a->snapshot_id != b->snapshot_id)))
                        throw std::invalid_argument("inconsistent repeated fixed source");
                }
                result = relation.definition; found = true;
            }
            if (!found) throw std::invalid_argument("unmatched fixed source");
        } else {
            if (name != public_plan->source_name) throw std::invalid_argument("unmatched fixed source");
            result.schema = public_plan->source_schema; result.snapshot = public_plan->snapshot;
        }
        if (!result.snapshot) throw std::invalid_argument("fixed Catalog source requires snapshot");
        return result;
    };
    if (analyze_statistics && tables.empty()) throw std::invalid_argument("--analyze-statistics on requires a local --table source");
    for (auto &entry : tables) entry.second = cspark::discover_parquet_table(entry.second.files, analyze_statistics);
    if (!catalog_tables.empty() && !catalog_endpoint) throw std::invalid_argument("--catalog-table requires --catalog");
    if (catalog_endpoint) {
        cspark::CatalogClient catalog(*catalog_endpoint);
        auto io = read_file_io(storage, extension_directory);
        cspark::IcebergTableFormat format(extension_directory);
        cspark::ScanPlanner planner(catalog, format, *io);
        for (const auto &registration : catalog_tables) {
            const auto equal = registration.find('=');
            const auto name = registration.substr(0, equal);
            const auto catalog_name = equal == std::string::npos ? name : registration.substr(equal + 1);
            if (name.empty() || catalog_name.empty()) throw std::invalid_argument("empty Catalog registration");
            if (tables.count(name)) throw std::invalid_argument("duplicate table registration: " + name);
            std::optional<int64_t> revision;
            if (public_plan) {
                revision = fixed_source(name).snapshot->catalog_revision;
            }
            tables.emplace(name, planner.pin(catalog_name, revision).table);
        }
    }
    for (const auto &name : external_tables) {
        if (!public_plan || tables.count(name))
            throw std::invalid_argument("external Iceberg requires a matching pinned bound plan and unique source");
        const auto source = fixed_source(name);
        const auto &binding = *source.snapshot;
        // External authority is read-only. This revision identifies the mount,
        // not an upstream Catalog transaction; UUID/metadata/snapshot pin the data.
        auto io = read_file_io(storage, extension_directory);
        cspark::IcebergTableFormat format(extension_directory);
        cspark::CatalogSnapshot snapshot{binding.table_id, name, binding.catalog_revision,
                                         binding.metadata_uri, source.schema};
        tables.emplace(name, format.plan(snapshot, *io).table);
    }
    const auto compiled = [&] {
        if (public_plan) {
            std::cout << cspark::encode_bound_plan(*public_plan);
            return cspark::compile_feedback_query(*public_plan, tables, count, strategy, scan, optimizer);
        }
        const auto logical = cspark::bind_sql(sql, tables);
        std::cout << cspark::encode_bound_plan(logical);
        return cspark::compile_feedback_query(logical, tables, count, strategy, scan, optimizer);
    }();
    const auto &plan = compiled.plan;
    std::cout << cspark::describe_plan(plan);
    if (!explain) {
        cspark::NetworkCoordinator coordinator(argv[2], workers, options, {}, {}, compiled.feedback);
        const auto result = coordinator.execute(plan);
        std::cout << "result=" << result << '\n';
    }
}

void run_plan_cli(int argc, char **argv) {
    const bool join = std::string(argv[1]) == "run-join";
    uint32_t count = 2;
    bool count_set = false, host_set = false;
    std::vector<fs::path> left, right;
    std::vector<cspark::Endpoint> workers;
    cspark::NetworkOptions options;
    for (int i = 3; i < argc; i += 2) {
        if (i + 1 >= argc) throw std::invalid_argument("missing value for " + std::string(argv[i]));
        const std::string key = argv[i], value = argv[i + 1];
        if ((key == "--input" && !join) || (key == "--left" && join)) left.emplace_back(value);
        else if (key == "--right" && join) right.emplace_back(value);
        else if (key == "--worker") workers.push_back(cspark::Endpoint::parse(value));
        else if (key == "--partitions" && !count_set) {
            const auto parsed = std::from_chars(value.data(), value.data() + value.size(), count);
            if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || count == 0 || count > 10000)
                throw std::invalid_argument("partitions must be an integer in 1..10000");
            count_set = true;
        } else if (key == "--advertise-host" && !host_set) {
            options.advertise_host = value; host_set = true;
        } else throw std::invalid_argument("unknown, repeated, or inapplicable option: " + key);
    }
    const auto plan = join ? cspark::inner_join_plan(left, right, count) : cspark::aggregate_plan(left, count);
    std::cout << cspark::describe_plan(plan);
    cspark::NetworkCoordinator coordinator(argv[2], workers, options);
    std::cout << "result=" << coordinator.execute(plan) << '\n';
}
} // namespace

int main(int argc, char **argv) {
    try {
        const auto executable = fs::canonical(argv[0]);
        if (cspark::run_open_table_cli(argc, argv)) return 0;
        if (cspark::run_metadata_cli(argc, argv)) return 0;
        if (cspark::run_internal_cli(argc, argv)) return 0;
        if (run_cluster_cli(argc, argv)) return 0;
        if (argc >= 3 && std::string(argv[1]) == "worker-resources") {
            cspark::NetworkClient client(cspark::Endpoint::parse(argv[2]),3000);
            const auto incarnation=client.health();
            if(argc==3) { std::cout << cspark::encode_worker_resource_status(client.resources(incarnation)) << '\n'; return 0; }
            if(argc!=11) throw std::invalid_argument("usage: worker-resources HOST:PORT REVISION REQUEST_ID MODE SLOTS THREADS MEMORY_BYTES SPILL_BYTES|default PARTIAL_0_OR_1");
            const auto number=[](const char *value) {
                std::string text(value); if(text.empty() || text.find_first_not_of("0123456789")!=std::string::npos)throw std::invalid_argument("invalid resource number");
                size_t used=0;auto result=std::stoull(text,&used);if(used!=text.size())throw std::invalid_argument("invalid resource number");return result;
            };
            cspark::WorkerResourceConfig config;config.mode=argv[5];
            auto slots=number(argv[6]);if(slots>64)throw std::invalid_argument("invalid slots");config.slots=slots;
            config.threads=number(argv[7]);config.memory_bytes=number(argv[8]);
            if(std::string(argv[9])!="default")config.max_temp_bytes=number(argv[9]);
            auto partial=number(argv[10]);if(partial>1)throw std::invalid_argument("invalid partial flag");config.process_partial=partial;
            std::cout << cspark::encode_worker_resource_status(client.configure_resources(incarnation,number(argv[3]),argv[4],config)) << '\n';return 0;
        }
        if (argc == 3 && std::string(argv[1]) == "worker-stats") {
            cspark::NetworkClient client(cspark::Endpoint::parse(argv[2]), 3000);
            const auto incarnation = client.health();
            const auto stats = client.stats();
            const auto timings = client.timings();
            if (client.health() != incarnation) throw std::runtime_error("Worker restarted during statistics read");
            std::cout << "{\"incarnation\":" << std::quoted(incarnation)
                      << ",\"files_sent\":" << stats.files_sent << ",\"bytes_sent\":" << stats.bytes_sent
                      << ",\"executions\":" << stats.executions
                      << ",\"completed_attempts\":" << timings.completed_attempts << ",\"total_ns\":" << timings.total_ns
                      << ",\"input_fetch_ns\":" << timings.input_fetch_ns << ",\"task_execute_ns\":" << timings.task_execute_ns
                      << ",\"publication_ns\":" << timings.publication_ns
                      << ",\"source_fetch_ns\":" << timings.source_fetch_ns << ",\"exchange_fetch_ns\":" << timings.exchange_fetch_ns
                      << ",\"unknown_fetch_ns\":" << timings.unknown_fetch_ns << ",\"source_bytes\":" << timings.source_bytes
                      << ",\"exchange_bytes\":" << timings.exchange_bytes << ",\"unknown_bytes\":" << timings.unknown_bytes
                      << ",\"process_user_ns\":" << timings.process_user_ns << ",\"process_system_ns\":" << timings.process_system_ns
                      << ",\"process_cpu_available\":" << (timings.process_cpu_available ? "true" : "false") << "}\n";
        } else if (argc >= 5 && (std::string(argv[1]) == "resume-query" || std::string(argv[1]) == "resume-table-handoff" || std::string(argv[1]) == "resume-remote-handoff")) {
            std::vector<cspark::Endpoint> workers;
            for (int i = 4; i < argc; ++i) workers.push_back(cspark::Endpoint::parse(argv[i]));
            if (std::string(argv[1]) == "resume-remote-handoff") {
                const auto directory = fs::absolute(argv[2]).lexically_normal();
                const auto outputs = cspark::NetworkCoordinator::resume_table_remote(directory, argv[3], workers,
                    [&](const cspark::ExecutionPlan &plan) {
                        return cspark::insert_publication_callbacks(cspark::read_insert_context(directory, argv[3], plan), plan);
                    });
                std::cout << "handoff-published=" << directory / "table-output/selected-remote.txt"
                          << " files=" << outputs.size() << '\n';
            } else if (std::string(argv[1]) == "resume-table-handoff") {
                const auto outputs = cspark::NetworkCoordinator::resume_table(argv[2], argv[3], workers);
                std::cout << "handoff-published=" << fs::absolute(argv[2]).lexically_normal() / "table-output/selected.txt"
                          << " files=" << outputs.size() << '\n';
            } else {
                const auto result = cspark::NetworkCoordinator::resume(argv[2], argv[3], workers);
                std::cout << "result=" << result << '\n';
            }
        } else if (argc == 4 && std::string(argv[1]) == "commit-recovered-insert") {
            const auto result = cspark::commit_recovered_insert(fs::absolute(argv[2]).lexically_normal(), argv[3]);
            std::cout << "committed table=" << result.name << " revision=" << result.revision << '\n';
        } else if (argc == 4 && std::string(argv[1]) == "recover-publication") {
            const auto directory = fs::absolute(argv[2]).lexically_normal();
            auto checkpoint = cspark::load_coordinator_checkpoint(directory, argv[3]);
            const auto outcome = cspark::resume_query_publication(directory, checkpoint);
            if (!outcome.artifact) throw std::runtime_error(outcome.reason);
            std::cout << (outcome.artifact->table_handoff ? "handoff-published=" : "result-published=")
                      << outcome.artifact->path << '\n';
        } else if (argc >= 2 && std::string(argv[1]) == "explain") {
            run_sql_cli(argc, argv);
        } else if (argc >= 3 && (std::string(argv[1]) == "sql" || std::string(argv[1]) == "insert")) {
            run_sql_cli(argc, argv);
        } else if (argc >= 3 && (std::string(argv[1]) == "run-aggregate" || std::string(argv[1]) == "run-join")) {
            run_plan_cli(argc, argv);
        } else if (argc == 3 && std::string(argv[1]) == "demo-data") {
            const auto directory = fs::absolute(argv[2]).lexically_normal();
            fs::create_directories(directory.parent_path());
            if (!fs::create_directory(directory)) throw std::runtime_error("demo directory must be new");
            DuckDBExecutor executor((directory / "spill").string());
            copy(executor, "SELECT (i%1000)::BIGINT AS user_id, (i%97)::BIGINT AS amount FROM range(100000) t(i)", directory / "a.parquet");
            copy(executor, "SELECT (i%1000)::BIGINT AS user_id, (i%97)::BIGINT AS amount FROM range(100000,200000) t(i)", directory / "b.parquet");
            std::cout << "demo inputs=" << directory << '\n';
        } else if ((argc == 8 && (std::string(argv[1]) == "release-publication" || std::string(argv[1]) == "reconcile-publication")) ||
                   (argc == 9 && (std::string(argv[1]) == "release-previous-publication" || std::string(argv[1]) == "reconcile-previous-publication"))) {
            const auto index = [](const char *argument) {
                const std::string token(argument); uint32_t value = 0;
                const auto parsed = std::from_chars(token.data(), token.data() + token.size(), value);
                if (parsed.ec != std::errc{} || parsed.ptr != token.data() + token.size())
                    throw std::invalid_argument("publication identity requires unsigned 32-bit indices");
                return value;
            };
            const int shift = argc == 9 ? 1 : 0;
            const cspark::TaskIdentity identity{argv[4 + shift], index(argv[5 + shift]), index(argv[6 + shift]), index(argv[7 + shift])};
            cspark::remote_task_key(identity);
            cspark::NetworkClient worker(cspark::Endpoint::parse(argv[2]), 300000);
            const bool recovering = std::string(argv[1]).rfind("reconcile-", 0) == 0;
            if (recovering) {
                if (shift) worker.reconcile_previous_publication(argv[3], argv[4], identity);
                else worker.reconcile_publication(argv[3], identity);
            } else {
                if (shift) worker.release_previous_publication(argv[3], argv[4], identity);
                else worker.release_publication(argv[3], identity);
            }
            std::cout << (recovering ? "reconciled publication=" : "released publication=") << cspark::remote_task_key(identity) << '\n';
        } else if (argc == 4 && std::string(argv[1]) == "reclaim-s3-request") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto result = cspark::reclaim_s3_request(catalog, argv[3]);
            std::cout << "removed=" << result.removed << " already_absent=" << result.already_absent
                << " retained_reservations=" << result.retained_reservations << '\n';
        } else if (argc == 6 && std::string(argv[1]) == "reclaim-s3") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto result = cspark::reclaim_s3(catalog, argv[3], fs::absolute(argv[4]).lexically_normal(), argv[5]);
            std::cout << "removed=" << result.removed << " already_absent=" << result.already_absent
                << " retained_reservations=" << result.retained_reservations << '\n';
        } else if (argc == 5 && std::string(argv[1]) == "reclaim-local") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto result = cspark::reclaim_local(catalog, argv[3], fs::absolute(argv[4]).lexically_normal());
            std::cout << "removed=" << result.removed << " already_absent=" << result.already_absent
                << " retained_reservations=" << result.retained_reservations << '\n';
        } else if (argc == 7 && std::string(argv[1]) == "catalog-export") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const std::string storage(argv[4]);
            if (storage != "local" && storage != "s3" && storage != "hdfs")
                throw std::invalid_argument("invalid storage");
            auto io = read_file_io(storage, argv[5]);
            cspark::IcebergTableFormat format(argv[5]);
            cspark::ScanPlanner planner(catalog, format, *io);
            const auto resolved = planner.pin(argv[3]);
            cspark::BoundPlan plan;
            plan.source_name = argv[6];
            plan.snapshot = resolved.table.snapshot;
            plan.source_schema = resolved.table.schema;
            plan.nodes.push_back({1, cspark::BoundNodeKind::Scan, 0, {}, {}});
            cspark::BoundPlanNode project{2, cspark::BoundNodeKind::Project, 1, {}, {}};
            for (const auto &field : plan.source_schema) {
                cspark::PlanExpression column;
                column.type = field.type; column.field_id = field.id;
                project.outputs.push_back({field, column});
            }
            plan.nodes.push_back(project);
            std::cout << cspark::encode_bound_plan(plan);
        } else if (argc == 6 && std::string(argv[1]) == "catalog-backfill-references") {
            const std::string value(argv[4]); int64_t revision = 0;
            const auto parsed = std::from_chars(value.data(), value.data() + value.size(), revision);
            if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || revision <= 0)
                throw std::invalid_argument("backfill requires positive revision");
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto snapshot = catalog.load(argv[3], revision);
            const auto extensions = fs::absolute(argv[5]).lexically_normal();
            const auto storage = snapshot.metadata_uri.rfind("hdfs://", 0) == 0 ? "hdfs" :
                (snapshot.metadata_uri.rfind("s3://", 0) == 0 ? "s3" : "local");
            auto io = read_file_io(storage, extensions);
            const auto refs = cspark::collect_iceberg_references(snapshot.metadata_uri, snapshot.table_id, extensions, *io);
            catalog.backfill_references(snapshot.table_id, snapshot.revision, snapshot.metadata_uri, refs);
            std::cout << "backfilled revision=" << snapshot.revision << " references=" << refs.size() << '\n';
        } else if ((argc == 11 && (std::string(argv[1]) == "append-local" || std::string(argv[1]) == "overwrite-local")) ||
                   (argc == 12 && (std::string(argv[1]) == "append-s3" || std::string(argv[1]) == "overwrite-s3"))) {
            const auto number = [](const char *raw) {
                const std::string value(raw); int64_t result = 0;
                const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
                if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size() || result <= 0)
                    throw std::invalid_argument("append requires positive revision/snapshot/time");
                return result;
            };
            const auto query = cspark::LocalFileIO().read_metadata(fs::absolute(argv[8]).lexically_normal().string());
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const cspark::LocalAppendRequest request{argv[3], number(argv[4]), argv[5], number(argv[6]), number(argv[7]),
                query, fs::absolute(argv[9]).lexically_normal(), fs::absolute(argv[10]).lexically_normal()};
            const auto result = argc == 12 ? (std::string(argv[1]) == "overwrite-s3" ?
                cspark::overwrite_s3(catalog, request, argv[11]) : cspark::append_s3(catalog, request, argv[11])) :
                (std::string(argv[1]) == "overwrite-local" ? cspark::overwrite_local(catalog, request) : cspark::append_local(catalog, request));
            std::cout << "committed revision=" << result.revision << " metadata=" << result.metadata_uri << '\n';
        } else if (argc == 5 && std::string(argv[1]) == "resume-write") {
            cspark::CatalogClient catalog(cspark::Endpoint::parse(argv[2]));
            const auto result = cspark::resume_table_write(catalog, fs::absolute(argv[3]).lexically_normal(), fs::absolute(argv[4]).lexically_normal());
            std::cout << "committed revision=" << result.revision << " metadata=" << result.metadata_uri << '\n';
        } else if (argc == 5 && std::string(argv[1]) == "catalog-serve") {
            std::string address = argv[2];
            const bool ephemeral = address.size() >= 2 && address.substr(address.size() - 2) == ":0";
            if (ephemeral) address.back() = '1';
            auto endpoint = cspark::Endpoint::parse(address);
            if (ephemeral) endpoint.port = 0;
            cspark::CatalogStore store(fs::absolute(argv[3]));
            cspark::NetworkServer server(endpoint, endpoint.host, argv[4],
                [&store](const std::string &request) { return cspark::handle_catalog_request(store, request); });
            server.start();
            std::cout << "catalog=" << server.endpoint().str() << std::endl;
            server.wait();
        } else if ((argc == 5 || argc == 6) && std::string(argv[1]) == "serve") {
            size_t consumed = 0;
            const auto port = std::stoul(argv[3], &consumed);
            if (port > 65535 || consumed != std::string(argv[3]).size()) throw std::invalid_argument("invalid server port");
            cspark::WorkerServer server({argv[2], static_cast<uint16_t>(port)}, argc == 6 ? argv[5] : argv[2], argv[4],
                [](const fs::path &source, const cspark::RemoteTableWrite &target, const std::atomic<bool> *stop) {
                    cspark::CatalogClient catalog(target.catalog);
                    cspark::publish_reserved_s3_file(catalog, target.request_id, source, target.uri,
                        cspark::fingerprint_local_file(source), stop, source.parent_path() / "uploaded.receipt");
                }, [](const fs::path &source, const cspark::RemoteTableWrite &target) {
                    cspark::CatalogClient catalog(target.catalog);
                    const auto state = catalog.write_state(target.request_id);
                    if (state != cspark::WriteState::Committed && state != cspark::WriteState::Aborted)
                        throw std::runtime_error("publication release requires terminated write");
                    const auto expected = cspark::fingerprint_local_file(source);
                    bool confirmed = false;
                    for (const auto &receipt : catalog.published_files(target.request_id))
                        if (receipt.uri == target.uri) confirmed = receipt.bytes >= 0 &&
                            static_cast<uint64_t>(receipt.bytes) == expected.bytes && receipt.sha256 == expected.sha256;
                    if (!confirmed) throw std::runtime_error("publication release requires matching durable receipt");
                    if (state == cspark::WriteState::Committed) {
                        if (!cspark::verify_s3_receipt(target.uri, expected))
                            throw std::runtime_error("publication release requires matching remote receipt");
                    } else {
                        bool fenced = false;
                        for (const auto &file : catalog.fence_orphan_files(target.request_id))
                            if (file.uri == target.uri && file.bytes >= 0 && static_cast<uint64_t>(file.bytes) == expected.bytes &&
                                file.sha256 == expected.sha256) fenced = true;
                        if (!fenced || !cspark::s3_object_absent(target.uri))
                            throw std::runtime_error("aborted publication release requires fenced absent object");
                    }
                }, [](const fs::path &source, const cspark::RemoteTableWrite &target) {
                    cspark::CatalogClient catalog(target.catalog);
                    cspark::reconcile_reserved_s3_file(catalog, target.request_id, source, target.uri,
                        source.parent_path() / "uploaded.receipt");
                }, cspark::write_native_table);
            server.start();
            std::cout << "worker listening=" << server.endpoint().str() << " root=" << fs::absolute(argv[4]) << std::endl;
            wait_for_worker_shutdown();
        } else if ((argc == 7 || argc == 8) && std::string(argv[1]) == "cluster-join") {
            cspark::NetworkOptions options;
            if (argc == 8) options.advertise_host = argv[7];
            cspark::NetworkCoordinator coordinator(argv[2], {cspark::Endpoint::parse(argv[5]), cspark::Endpoint::parse(argv[6])}, options);
            const auto result = coordinator.inner_join({argv[3]}, {argv[4]});
            std::cout << "network inner join result=" << result << '\n';
        } else if ((argc == 7 || argc == 8) && std::string(argv[1]) == "cluster") {
            cspark::NetworkOptions options;
            if (argc == 8) options.advertise_host = argv[7];
            cspark::NetworkCoordinator coordinator(argv[2], {cspark::Endpoint::parse(argv[5]), cspark::Endpoint::parse(argv[6])}, options);
            const auto result = coordinator.aggregate({argv[3], argv[4]});
            DuckDBExecutor executor((fs::absolute(argv[2]) / "verify-spill").string());
            verify(executor, {argv[3], argv[4]}, result);
            std::cout << "PASS network query single-DuckDB comparison result=" << result << '\n';
        } else if (argc == 3 && std::string(argv[1]) == "self-test") {
            // Each invocation retains its own artifacts and can be repeated safely.
            auto root = fs::absolute(argv[2]) / ("run-" + std::to_string(getpid()));
            fs::create_directories(root.parent_path());
            self_test(executable, root);
        } else if (argc == 5 && std::string(argv[1]) == "aggregate") {
            const auto result = aggregate(executable, fs::absolute(argv[2]).lexically_normal(), {argv[3], argv[4]});
            DuckDBExecutor executor((fs::absolute(argv[2]) / "verify-spill").string());
            verify(executor, {argv[3], argv[4]}, result);
            std::cout << "PASS single-DuckDB comparison\n";
        } else if (argc == 3 && std::string(argv[1]) == "worker") {
            cspark::execute_task(cspark::read_task_spec(argv[2]));
        } else {
            std::cerr << "DuckDB " << DuckDBExecutor::version() << "\nUsage:\n"
                      << "  cspark reclaim-local CATALOG REQUEST_ID WRITE_DIRECTORY\n"
                      << "  cspark catalog-export CATALOG TABLE STORAGE EXTENSIONS SOURCE_NAME\n"
                      << "  cspark catalog-backfill-references CATALOG TABLE REVISION EXTENSIONS\n"
                      << "  cspark release-previous-publication WORKER CURRENT_INCARNATION PREVIOUS_INCARNATION QUERY STAGE TASK ATTEMPT\n"
                      << "  cspark worker-resources HOST:PORT [REVISION REQUEST_ID MODE SLOTS THREADS MEMORY_BYTES SPILL_BYTES|default PARTIAL_0_OR_1]\n"
                      << "  cspark worker-stats HOST:PORT\n"
                      << "  cspark commit-recovered-insert JOB QUERY\n"
                      << "  cspark resume-remote-handoff JOB QUERY WORKER [WORKER ...]\n"
                      << "  cspark resume-table-handoff JOB QUERY WORKER [WORKER ...]\n"
                      << "  cspark resume-query JOB QUERY WORKER [WORKER ...]\n"
                      << "  cspark recover-publication JOB QUERY\n"
                      << "  cspark reconcile-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT\n"
                      << "  cspark reconcile-previous-publication WORKER CURRENT_INCARNATION PREVIOUS_INCARNATION QUERY STAGE TASK ATTEMPT\n"
                      << "  cspark release-publication WORKER INCARNATION QUERY STAGE TASK ATTEMPT\n"
                      << "  cspark reclaim-s3-request CATALOG REQUEST_ID\n"
                      << "  cspark reclaim-s3 CATALOG REQUEST_ID RECOVERY_DIRECTORY S3_PREFIX\n"
                      << "  cspark insert JOB SQL_OPTIONS --request-id ID --snapshot-id N --timestamp-ms N --write-directory DIR [--s3-prefix URI]\n"
                      << "  cspark resume-write CATALOG WRITE_DIRECTORY EXTENSIONS\n"
                      << "  cspark append-s3|overwrite-s3 CATALOG TABLE REVISION REQUEST_ID SNAPSHOT_ID TIMESTAMP_MS SELECT_FILE RECOVERY_DIRECTORY EXTENSIONS S3_PREFIX\n"
                      << "  cspark overwrite-local CATALOG TABLE REVISION REQUEST_ID SNAPSHOT_ID TIMESTAMP_MS SELECT_FILE WRITE_DIRECTORY EXTENSIONS\n"
                      << "  cspark append-local CATALOG TABLE REVISION REQUEST_ID SNAPSHOT_ID TIMESTAMP_MS SELECT_FILE WRITE_DIRECTORY EXTENSIONS\n"
                      << "  cspark catalog-serve IPV4:PORT DATABASE SESSION_DIRECTORY\n"
                      << "  cspark internal-create ENDPOINT WAREHOUSE TABLE OPERATION SCHEMA_FILE\n"
                      << "  cspark internal-sql ENDPOINT WAREHOUSE NEW_JOB --table TABLE --sql SELECT --worker HOST:PORT [--write append|overwrite --operation ID]\n"
                      << "  cspark internal-resume|internal-status|internal-abort|internal-reclaim ENDPOINT WAREHOUSE OPERATION\n"
                      << "  cspark aggregate NEW_JOB_DIRECTORY INPUT_A.parquet INPUT_B.parquet\n"
                      << "  cspark self-test OUTPUT_DIRECTORY\n";
            std::cerr << "  cspark serve BIND_IPV4 PORT WORK_DIRECTORY [ADVERTISE_HOST]\n"
                      << "  cspark demo-data NEW_DIRECTORY\n"
                      << "  cspark explain --table NAME=FILE [--table NAME=FILE ...] --sql SQL [--partitions N] [--analyze-statistics on|off] [--optimizer-rule NAME=on|off] [--aqe on|off] [--aqe-rule NAME=on|off]\n"
                      << "  cspark explain|sql [NEW_JOB_DIRECTORY] --bound-plan FILE --table NAME=FILE|--catalog HOST:PORT --catalog-table NAME|--external-iceberg NAME [--worker HOST:PORT ...]\n"
                      << "  cspark sql NEW_JOB_DIRECTORY --table NAME=FILE [--table NAME=FILE ...] --sql SQL --worker HOST:PORT [--worker HOST:PORT ...] [--partitions N] [--advertise-host HOST]\n"
                      << "  cspark run-aggregate NEW_JOB_DIRECTORY --input FILE [--input FILE ...] --worker HOST:PORT [--worker HOST:PORT ...] [--partitions N] [--advertise-host HOST]\n"
                      << "  cspark run-join NEW_JOB_DIRECTORY --left FILE [--left FILE ...] --right FILE [--right FILE ...] --worker HOST:PORT [--worker HOST:PORT ...] [--partitions N] [--advertise-host HOST]\n"
                      << "  cspark cluster-join NEW_JOB_DIRECTORY LEFT.parquet RIGHT.parquet WORKER_HOST:PORT WORKER_HOST:PORT [COORDINATOR_ADVERTISE_HOST]\n"
                      << "  cspark cluster NEW_JOB_DIRECTORY INPUT_A INPUT_B WORKER_HOST:PORT WORKER_HOST:PORT [COORDINATOR_ADVERTISE_HOST]\n";
            return 2;
        }
        return 0;
    } catch (const std::exception &error) {
        std::cerr << "cspark: " << error.what() << '\n';
        return argc == 3 && std::string(argv[1]) == "worker" ? cspark::worker_task_error_exit_code : 1;
    }
}
