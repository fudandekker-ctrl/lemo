// Manual diagnostic executable; excluded from CTest and default test suites.
#include "../../../../tests/native_fragment_binding_fixture.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/plan/plan.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/worker/block_store.hpp"
#include "lemo/worker/shuffle_io.hpp"
#include "lemo/protocol/log_context.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/transport/server.hpp"
#include "../../../../tests/native_task_plan_fixture.hpp"
#include "../../../cluster/worker/src/shuffle_inputs.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/binder.hpp>
#include <fstream>
#include <sstream>
#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <filesystem>
#include <thread>
#include <atomic>
#include <mutex>
#include <iomanip>
#include <sys/resource.h>
#include <unistd.h>

namespace {
using namespace lemo;
namespace fs=std::filesystem;
std::string read(const fs::path &p) {std::ifstream f(p);if(!f)throw std::runtime_error("missing probe input: "+p.string());return {std::istreambuf_iterator<char>(f),{}};}
uint64_t rss() {std::ifstream f("/proc/self/statm");uint64_t total=0,resident=0;f>>total>>resident;return resident*static_cast<uint64_t>(sysconf(_SC_PAGESIZE));}
std::string env(const char *key,const std::string &fallback={}) {auto v=lemo::get_environment(key);return v?v:fallback;}

void probe_native_shuffle(const fs::path &out) {
    if (!fs::create_directory(out)) throw std::runtime_error("native Shuffle probe requires a fresh directory");
    const ExecutorResources limits{2, 4831838208ULL, 12884901888ULL};
    const auto source = out / "bucket.duckdb";
    const auto rows = "SELECT i % 37 AS k, CASE WHEN i % 19 = 0 THEN NULL "
                      "ELSE repeat(md5((i % 23)::VARCHAR), 16) END AS payload "
                      "FROM range(65536) t(i) WHERE hash(i % 37) % 8 = 3";
    DuckDBExecutor writer((out / "writer-spill").string(), limits);
    writer.query("ATTACH " + sql_string(source.string()) + " AS bucket");
    writer.query("CREATE TABLE bucket.payload AS " + std::string(rows));
    const auto count = writer.query("SELECT * FROM bucket.payload").rows;
    writer.query("CHECKPOINT bucket");
    writer.query("DETACH bucket");
    if (!count || fs::exists(source.string() + ".wal"))
        throw std::runtime_error("native Shuffle file is empty or still has a WAL");

    const auto fingerprint = fingerprint_local_file(source);
    const auto container = out / "container";
    constexpr std::string_view prefix = "shuffle-prefix";
    {
        std::ofstream stream(container, std::ios::binary);
        stream << prefix << read(source) << "shuffle-suffix";
        if (!stream) throw std::runtime_error("cannot write native Shuffle fixture container");
    }
    NetworkServer depot({"127.0.0.1", 0}, "127.0.0.1", out / "depot");
    depot.start();
    depot.publish("native-file", source);
    depot.publish_segment("native-segment", container, prefix.size(), fs::file_size(source));
    RpcClient client(depot.endpoint(), 5000);
    DuckDBExecutor reader((out / "reader-spill").string(), limits);
    for (const auto *key : {"native-file", "native-segment"}) {
        const auto destination = out / (std::string(key) + ".duckdb");
        client.download(key, fs::file_size(source), destination);
        if (fingerprint_local_file(destination).sha256 != fingerprint.sha256)
            throw std::runtime_error("native Shuffle download checksum differs");
        reader.query("ATTACH " + sql_string(destination.string()) + " AS downloaded (READ_ONLY)");
        const auto changed = reader.query("WITH expected AS MATERIALIZED (" + std::string(rows) +
            "), actual AS MATERIALIZED (SELECT * FROM downloaded.payload) "
            "(SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) UNION ALL "
            "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected)").rows;
        if (changed || reader.query("SELECT * FROM downloaded.payload WHERE hash(k) % 8 <> 3").rows)
            throw std::runtime_error("native Shuffle changed rows or bucket assignment");
        reader.query("DETACH downloaded");
    }
    std::cout << "PASS native Shuffle file and segment, rows=" << count
              << ", bytes=" << fs::file_size(source) << ", sha256=" << fingerprint.sha256 << '\n';
}

void probe_worker_native_shuffle(const fs::path &out) {
    if (!fs::create_directory(out)) throw std::runtime_error("native Shuffle probe requires a fresh directory");
    setenv("LEMO_WORKER_SHUFFLE_NATIVE_STORAGE_ENABLED", "1", 1);
    setenv("LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES", "9223372036854775807", 1);
    const ExecutorResources limits{2, 4831838208ULL, 12884901888ULL};
    auto instance = std::make_shared<DuckDBInstance>((out / "writer-spill").string(), limits);
    DuckDBExecutor writer(instance);
    DuckDBExecutor reader((out / "reader-spill").string(), limits);
    const auto input = out / "source.parquet";
    const auto row_count = env("LEMO_DIAGNOSTIC_NATIVE_ROWS", "1048576");
    const auto expected_rows = std::stoull(row_count);
    const auto source_sql = "SELECT i::BIGINT AS k, CASE WHEN i % 19 = 0 THEN NULL "
        "ELSE repeat(md5(i::VARCHAR), 16) END AS payload FROM range(" + std::to_string(expected_rows) + ") t(i)";
    writer.query("COPY (" + source_sql + ") TO " +
                 sql_string(input.string()) + " (FORMAT PARQUET)");
    const LogicalSchema schema{{1, "k", {}, false}, {2, "payload", {LogicalTypeId::Varchar}, true}};
    const auto make_task = [&](const fs::path &path, bool output) {
        const TableDefinition table({path}, schema);
        const auto query = test::scan_query_fixture("shuffle_input", table);
        TaskSpec task;
        task.identity = {"native-format", output ? 1u : 2u, 0, 0};
        task.native_fragment = test::fixed_task_fragment(query, {{"shuffle_input", table}});
        task.inputs = {{path, fs::file_size(path)}};
        task.input_ports = {{task.native_fragment->sources.at(0).port, {0}}};
        task.output_ports = {{0, output ? OutputLayout::Hash : OutputLayout::Single, output ? 32u : 1u, 0, output ? 1u : 0u}};
        task.output_directory = out / (output ? "producer" : "consumer");
        task.sparse_shuffle = output;
        return task;
    };
    const auto producer = make_task(input, true);
    std::vector<std::string> hashes;
    uint64_t peak = 0, spill_peak = 0;
    std::atomic<bool> finished{false};
    std::thread sampler([&] {
        DuckDBExecutor observer(instance);
        while (!finished.load()) {
            try {
                observer.query("SELECT sum(memory_usage_bytes)::UBIGINT, sum(temporary_storage_bytes)::UBIGINT FROM duckdb_memory()",
                    [&](duckdb_data_chunk raw) {
                        auto &chunk = *reinterpret_cast<duckdb::DataChunk *>(raw);
                        peak = std::max(peak, chunk.GetValue(0, 0).GetValue<uint64_t>());
                        spill_peak = std::max(spill_peak, chunk.GetValue(1, 0).GetValue<uint64_t>());
                        return true;
                    });
            } catch (...) {}
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });
    try {
        execute_task(producer, &writer, PartitionWriteMode::Immediate, &hashes);
    } catch (...) {
        finished = true;
        sampler.join();
        throw;
    }
    finished = true;
    sampler.join();
    std::cout << "Native writer peak_bytes=" << peak << ", peak_spill_bytes=" << spill_peak << '\n';
    const auto manifest = read_result_manifest(producer.output_directory / "manifest.txt");
    NetworkServer depot({"127.0.0.1", 0}, "127.0.0.1", out / "depot");
    depot.start();
    RpcClient client(depot.endpoint(), 5000);
    auto store = std::make_shared<worker_detail::ShuffleInputStore>(0, "native-test");
    uint64_t rows = 0, bytes = 0;
    for (const auto &file : manifest.outputs) {
        if (file.format != ShuffleFormat::DuckDB || !file.rows)
            throw std::runtime_error("producer did not emit native buckets");
        const auto id = std::to_string(file.partition);
        depot.publish("bucket-" + id, file.path);
        const auto destination = out / ("download-" + id + ".duckdb");
        client.download("bucket-" + id, file.bytes, destination);
        if (fingerprint_local_file(destination).sha256 != hashes.at(file.partition))
            throw std::runtime_error("native block digest mismatch");
        auto runtime = std::make_shared<worker_detail::ShuffleTaskInputs>(store);
        auto block = std::make_shared<worker_detail::ShuffleInputBlock>();
        block->bytes = file.bytes;
        block->local.file = destination;
        runtime->add(0, block);
        runtime->native_files.insert(0);
        auto consumer = make_task(destination, false);
        consumer.output_directory = out / ("consumer-" + id);
        execute_task(consumer, &reader, PartitionWriteMode::Immediate, nullptr, runtime);
        const auto consumed = read_result_manifest(consumer.output_directory / "manifest.txt");
        const auto actual = "SELECT * FROM read_parquet(" + sql_string(consumed.outputs.at(0).path.string()) + ")";
        const auto expected = "SELECT * FROM read_parquet(" + sql_string(input.string()) + ") WHERE hash(k) % 32 = " + id;
        if (reader.query("WITH e AS (" + expected + "), a AS (" + actual +
            ") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows)
            throw std::runtime_error("native Task consumer row bag differs");
        rows += consumed.outputs.at(0).rows;
        bytes += file.bytes;
        fs::remove(destination);
        fs::remove_all(consumer.output_directory);
    }
    if (rows != expected_rows) throw std::runtime_error("native Task output row count differs");
    std::cout << "PASS worker native Shuffle buckets=32 rows=" << rows << ", output_bytes=" << bytes << '\n';
}

void probe_native_shuffle_buckets(const fs::path &out) {
    if (!fs::create_directory(out)) throw std::runtime_error("native Shuffle probe requires a fresh directory");
    const ExecutorResources limits{2, 4831838208ULL, 12884901888ULL};
    DuckDBExecutor writer((out / "writer-spill").string(), limits);
    DuckDBExecutor reader((out / "reader-spill").string(), limits);
    const auto staging = out / "staging.duckdb";
    writer.query("ATTACH " + sql_string(staging.string()) + " AS staging");
    writer.query(DuckDBPlan{[](duckdb::Connection &connection) {
        auto statements = connection.ExtractStatements(
            "SELECT i % 65536 AS k, count(*) AS n, "
            "CASE WHEN i % 65536 % 19 = 0 THEN NULL ELSE repeat(md5((i % 65536)::VARCHAR),16) END AS payload, "
            "hash(i % 65536) % 32 AS bucket FROM range(262144) t(i) GROUP BY k, payload, bucket");
        duckdb::unique_ptr<duckdb::LogicalOperator> root;
        connection.context->RunFunctionInTransaction([&] {
            auto binder = duckdb::Binder::CreateBinder(*connection.context);
            root = std::move(binder->Bind(*statements.front()).plan);
        });
        return root;
    }, [](duckdb::Connection &connection, duckdb::unique_ptr<duckdb::LogicalOperator> root) {
        return native_create_table_statement(connection,
            "CREATE TABLE staging.rows AS SELECT * FROM lemo_native_write_source()",
            std::move(root), {"k", "n", "payload", "bucket"});
    }});
    writer.query("CREATE TABLE staging.states AS SELECT i % 2 AS k, count_star() EXPORT_STATE AS n "
                 "FROM range(10) t(i) GROUP BY 1");
    writer.query("CHECKPOINT staging");
    writer.query("DETACH staging");
    reader.query("ATTACH " + sql_string(staging.string()) + " AS saved (READ_ONLY)");
    if (reader.query("SELECT 1 WHERE finalize(combine((SELECT n FROM saved.states WHERE k=0), (SELECT n FROM saved.states WHERE k=1))) = 10").rows != 1)
        throw std::runtime_error("persisted aggregate states did not merge to the direct count");
    reader.query("DETACH saved");
    writer.query("ATTACH " + sql_string(staging.string()) + " AS staging");
    writer.query("CHECKPOINT staging");
    NetworkServer depot({"127.0.0.1", 0}, "127.0.0.1", out / "depot");
    depot.start();
    RpcClient client(depot.endpoint(), 5000);
    uint64_t total = 0;
    uint64_t bytes = 0;
    for (int bucket = 0; bucket < 32; ++bucket) {
        const auto id = std::to_string(bucket);
        const auto key = "bucket-" + id;
        const auto source = out / (key + ".duckdb");
        const auto destination = out / ("download-" + id + ".duckdb");
        writer.query("ATTACH " + sql_string(source.string()) + " AS output");
        writer.query("CREATE TABLE output.payload AS SELECT k, n, payload FROM staging.rows WHERE bucket = " + id);
        writer.query("CHECKPOINT output");
        writer.query("DETACH output");
        if (fs::exists(source.string() + ".wal")) throw std::runtime_error("bucket WAL still exists");
        const auto size = fs::file_size(source);
        depot.publish(key, source);
        client.download(key, size, destination);
        if (fingerprint_local_file(source).sha256 != fingerprint_local_file(destination).sha256)
            throw std::runtime_error("bucket checksum differs");
        reader.query("ATTACH " + sql_string(destination.string()) + " AS downloaded (READ_ONLY)");
        const auto expected = "SELECT i AS k, 4::BIGINT AS n, CASE WHEN i % 19 = 0 THEN NULL "
            "ELSE repeat(md5(i::VARCHAR),16) END AS payload FROM range(65536) t(i) WHERE hash(i) % 32 = " + id;
        const auto changed = reader.query("WITH e AS MATERIALIZED (" + expected +
            "), a AS MATERIALIZED (SELECT * FROM downloaded.payload) "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL "
            "(SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows;
        if (changed) throw std::runtime_error("bucket row bag differs");
        total += reader.query("SELECT * FROM downloaded.payload").rows;
        reader.query("DETACH downloaded");
        bytes += size;
    }
    writer.query("DETACH staging");
    if (total != 65536) throw std::runtime_error("incomplete native Shuffle");
    std::cout << "PASS native Shuffle buckets=32, rows=" << total << ", output_bytes=" << bytes
              << ", staging_bytes=" << fs::file_size(staging) << '\n';
}
}
int main() {
    if (const auto output = env("LEMO_DIAGNOSTIC_WORKER_NATIVE_SHUFFLE"); !output.empty()) {
        try {
            probe_worker_native_shuffle(output);
            return 0;
        } catch (const std::exception &error) {
            std::cerr << error.what() << '\n';
            return 1;
        }
    }
    if (const auto buckets = env("LEMO_DIAGNOSTIC_NATIVE_BUCKETS"); !buckets.empty()) {
        try {
            probe_native_shuffle_buckets(buckets);
            return 0;
        } catch (const std::exception &error) {
            std::cerr << error.what() << '\n';
            return 1;
        }
    }
    if (const auto native_shuffle = env("LEMO_DIAGNOSTIC_NATIVE_SHUFFLE"); !native_shuffle.empty()) {
        try {
            probe_native_shuffle(native_shuffle);
            return 0;
        } catch (const std::exception &error) {
            std::cerr << error.what() << '\n';
            return 1;
        }
    }
    const auto path=env("LEMO_DIAGNOSTIC_PLAN");
    if(path.empty()){std::cerr<<"external diagnostic plan not supplied; set LEMO_DIAGNOSTIC_PLAN or select a native Shuffle diagnostic mode\n";return 1;}
    const fs::path out=env("LEMO_DIAGNOSTIC_OUTPUT","/tmp/lemo-allocation-probe");fs::create_directories(out);
    const auto mode=env("LEMO_DIAGNOSTIC_MODE","dump");
    if(env("LEMO_DIAGNOSTIC_PROFILE")=="1" && env("LEMO_DIAGNOSTIC_PROFILE_ACTIVE").empty()) {
        const auto executable=fs::read_symlink("/proc/self/exe").string();
        const auto profile=(out/(mode+"-heaptrack")).string();
        setenv("LEMO_DIAGNOSTIC_PROFILE_ACTIVE","1",1);
        execlp("heaptrack","heaptrack","-r","-o",profile.c_str(),executable.c_str(),nullptr);
        std::cerr<<"cannot start allocation profiler\n";return 1;
    }
    try {
        const auto plan=decode_plan(read(path),"diag");
        const auto sid=static_cast<uint32_t>(std::stoul(env("LEMO_DIAGNOSTIC_STAGE","39")));
        const auto found=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s){return s.id==sid;});
        if(found==plan.stages.end() || found->tasks.empty())throw std::runtime_error("diagnostic Stage missing");
        const auto &stage=*found;const auto fragment=plan_native_fragment(stage,stage.tasks.front());
        ExecutorResources limits{2,std::stoull(env("LEMO_DIAGNOSTIC_MEMORY_BYTES","4831838208")),12884901888ULL};
        auto instance=std::make_shared<DuckDBInstance>((out/(mode+"-spill")).string(),limits);
        DuckDBExecutor executor(instance);
        if(mode=="dump") {
            std::ofstream schema(out/"sources.txt");
            for(const auto &source:fragment.sources) {schema<<"PORT "<<source.port<<'\n';for(const auto &f:source.schema)schema<<f.id<<' '<<std::quoted(f.name)<<' '<<decode_duckdb_type(f.type).ToString()<<'\n';}
            std::ofstream raw(out/"fragment.txt");raw<<encode_native_task_fragment(fragment);
            executor.query(DuckDBPlan{[&](duckdb::Connection &c){
                auto metadata=restore_native_task_plan(c,fragment);std::ofstream tree(out/"logical-subtree.txt");tree<<metadata.root->ToString();
                if(is_native_region(fragment)) {
                    const auto region=decode_native_region(fragment);std::ofstream nodes(out/"region-nodes.txt");
                    for(const auto &node:region.nodes) {nodes<<"NODE "<<node.identity<<" format "<<node.fragment.format_version<<" scope "<<static_cast<unsigned>(node.fragment.partitioning.scope)<<'\n';duckdb::Connection node_context(*c.context->db);auto leaf=restore_native_task_plan(node_context,node.fragment);nodes<<leaf.root->ToString()<<'\n';}
                }
                // This branch is metadata-only: return a trivial separately bound plan,
                // never the restored business subtree for execution.
                throw std::runtime_error("PROBE_METADATA_DONE");return std::move(metadata.root);
            }});
            return 0;
        }
        if(mode=="generate") {std::istringstream commands(read(out/"inputs.sql"));std::string sql;while(std::getline(commands,sql))if(!sql.empty())executor.query(sql);return 0;}
        std::vector<NativeFileInput> inputs;TaskSpec task;task.identity={"allocation",sid,0,0};task.native_fragment=fragment;task.output_directory=out/(mode+"-output");
        for(const auto &source:fragment.sources) {
            const auto file=out/("port-"+std::to_string(source.port)+".parquet");if(!fs::exists(file))throw std::runtime_error("synthetic input missing");
            inputs.push_back({source.port,{file.string()},false,{}});const auto index=static_cast<uint32_t>(task.inputs.size());task.inputs.push_back({file,fs::file_size(file)});task.input_ports.push_back({source.port,{index}});
        }
        for(const auto &exchange:stage.exchanges)task.output_ports.push_back({exchange.port,exchange.kind==ExchangeKind::Hash?OutputLayout::Hash:OutputLayout::Single,exchange.buckets,0,exchange.key_fields.empty()?0:exchange.key_fields.front(),exchange.key_fields});
        const auto buckets=env("LEMO_DIAGNOSTIC_BUCKETS");
        if(!buckets.empty())for(auto &port:task.output_ports)port.buckets=static_cast<uint32_t>(std::stoul(buckets));
        task.sparse_shuffle=true;
        std::atomic<bool> done{false};std::string phase="start";std::mutex phase_mutex;std::exception_ptr sample_error;
        std::thread sample([&] {
            try {DuckDBExecutor observer(instance);std::ofstream log(out/(mode+"-memory.jsonl"));
                while(!done.load()) {std::string p;{std::lock_guard<std::mutex> l(phase_mutex);p=phase;}
                    std::ostringstream tags;tags<<"{";bool first_tag=true;
                    uint64_t tracked=0,spilled=0;observer.query("SELECT memory_usage_bytes, temporary_storage_bytes, tag FROM duckdb_memory()",[&](duckdb_data_chunk raw){auto &chunk=*reinterpret_cast<duckdb::DataChunk *>(raw);for(duckdb::idx_t i=0;i<chunk.size();++i){tracked+=chunk.GetValue(0,i).GetValue<uint64_t>();spilled+=chunk.GetValue(1,i).GetValue<uint64_t>();if(!first_tag)tags<<",";first_tag=false;tags<<std::quoted(chunk.GetValue(2,i).ToString())<<":"<<chunk.GetValue(0,i).GetValue<uint64_t>();}return true;});
                    log<<"{\"phase\":"<<std::quoted(p)<<",\"rss\":"<<rss()<<",\"duckdb_tracked\":"<<tracked<<",\"duckdb_temporary\":"<<spilled<<",\"tags\":"<<tags.str()<<"}}\n";log.flush();std::this_thread::sleep_for(std::chrono::milliseconds(100));}
            } catch(...) {sample_error=std::current_exception();}
        });
        const auto set_phase=[&](const std::string &v){std::lock_guard<std::mutex> l(phase_mutex);phase=v;};
        const bool native_sinks=is_native_region(fragment) && !decode_native_region(fragment).outputs.empty();
        std::atomic<uint64_t> rows{0},batches{0};
        try {
            if(mode=="discard") {
                set_phase("restore");
                const NativeTaskOutputFactory sinks=[&](uint32_t,const auto &){return NativeTaskOutputSink{[&](duckdb::DataChunk &chunk){rows+=chunk.size();++batches;}};};
                executor.query(DuckDBPlan{[&](duckdb::Connection &c){auto root=restore_native_task(c,fragment,inputs,sinks);set_phase("submit_execute");return root;}},[&](duckdb_data_chunk raw){if(!native_sinks){rows+=duckdb_data_chunk_get_size(raw);++batches;}return true;});
            } else if(mode=="native-state") {
                setenv("LEMO_WORKER_SHUFFLE_NATIVE_STORAGE_ENABLED", "1", 1);
                setenv("LEMO_WORKER_SHUFFLE_OUTPUT_DISK_BYTES", "9223372036854775807", 1);
                set_phase("native_shuffle_write");
                execute_task(task, &executor, PartitionWriteMode::Immediate);
                const auto manifest = read_result_manifest(task.output_directory / "manifest.txt");
                set_phase("native_shuffle_read");
                std::optional<fs::path> sample_block;
                for (const auto &file : manifest.outputs) {
                    if (!file.rows) continue;
                    if (file.format != ShuffleFormat::DuckDB) throw std::runtime_error("expected native state block");
                    if (!sample_block) sample_block = file.path;
                    executor.query("ATTACH " + sql_string(file.path.string()) + " AS bucket (READ_ONLY)");
                    const auto checked = executor.query(
                        "SELECT 1 FROM bucket.payload WHERE finalize(__physical_slot_9) <> 1 "
                        "OR finalize(__physical_slot_10) <> 1").rows;
                    if (checked) throw std::runtime_error("exported count state changed");
                    rows += executor.query("SELECT 1 FROM bucket.payload").rows;
                    executor.query("DETACH bucket");
                }
                if (!sample_block) throw std::runtime_error("no aggregate state block produced");
                executor.query("ATTACH " + sql_string(sample_block->string()) + " AS bucket (READ_ONLY)");
                auto parquet_task = task;
                parquet_task.output_directory = out / "state-parquet-reference";
                unsetenv("LEMO_WORKER_SHUFFLE_NATIVE_STORAGE_ENABLED");
                unsetenv("LEMO_WORKER_SHUFFLE_NATIVE_COPY_ENABLED");
                execute_task(parquet_task, &executor, PartitionWriteMode::Immediate);
                const auto parquet = read_result_manifest(parquet_task.output_directory / "manifest.txt");
                const auto parquet_file = std::find_if(parquet.outputs.begin(), parquet.outputs.end(),
                    [](const auto &file) { return file.rows != 0; });
                if (parquet_file == parquet.outputs.end()) throw std::runtime_error("missing Parquet reference block");
                int64_t merged = 0;
                executor.query(DuckDBPlan{[&](duckdb::Connection &connection) {
                    const auto logical = restore_native_task_plan(connection, fragment);
                    NativeFragmentSource source;
                    source.port = 127;
                    source.identity = "state-shuffle-probe";
                    LogicalSchema schema = fragment.output_schema;
                    source.types = logical.types;
                    for (const auto &field : schema) source.names.push_back(field.name);
                    register_native_fragment_source(connection, source);
                    auto aggregate = lemo::test::bind_fragment(connection, std::move(connection.ExtractStatements(
                        "SELECT finalize(combine(a.__physical_slot_9,b.__physical_slot_9)) AS n FROM "
                        "(SELECT __physical_slot_9 FROM lemo_fragment_input_127() LIMIT 1) a CROSS JOIN "
                        "(SELECT __physical_slot_9 FROM lemo_fragment_input_127() LIMIT 1) b").front()));
                    auto encoded = serialize_native_fragment(connection, aggregate);
                    const auto next = native_task_fragment(encoded, {{127, source.identity, schema}}, {{1, "n", {}, true}});
                    NativeFileInput input{127, {sample_block->string(), parquet_file->path.string()}};
                    input.native_catalogs.emplace(sample_block->string(), "bucket");
                    return restore_native_task(connection, next, {input});
                }}, [&](duckdb_data_chunk raw) {
                    auto &chunk = *reinterpret_cast<duckdb::DataChunk *>(raw);
                    merged = chunk.GetValue(0, 0).GetValue<int64_t>();
                    return true;
                });
                executor.query("DETACH bucket");
                if (merged != 2) throw std::runtime_error("native consumer did not merge both count states");
                if (rows != std::stoull(env("LEMO_DIAGNOSTIC_EXPECT_ROWS")))
                    throw std::runtime_error("native state row count differs from input cross product");
            } else if(mode=="encode") {
                set_phase("production_execute_and_encode");std::vector<std::string> hashes;std::vector<MaterializedShuffleBlock> blocks;
                auto store=std::make_shared<ShuffleBlockStore>(out/"managed-blocks",512ULL*1024*1024,8ULL*1024*1024*1024);
                execute_task(task,&executor,PartitionWriteMode::Immediate,&hashes,{},LogContext{},true,&blocks,store->scoped(task.output_directory.parent_path()/"shuffle-blocks"));
                const auto result=read_result_manifest(task.output_directory/"manifest.txt");for(const auto &f:result.outputs)rows+=f.rows;
            } else throw std::runtime_error("unknown diagnostic mode");
            set_phase("after_execute");std::this_thread::sleep_for(std::chrono::milliseconds(250));
        } catch(...) {done=true;sample.join();throw;}
        done=true;sample.join();if(sample_error)std::rethrow_exception(sample_error);
        std::ofstream result(out/(mode+"-result.json"));result<<"{\"mode\":"<<std::quoted(mode)<<",\"rows\":"<<rows.load()<<",\"batches\":"<<batches.load()<<",\"memory_limit\":"<<limits.memory_bytes<<",\"rss_end\":"<<rss()<<"}\n";
        return 0;
    } catch(const std::exception &error) {
        if(mode=="dump" && std::string(error.what()).find("PROBE_METADATA_DONE")!=std::string::npos)return 0;
        std::ofstream failure(out/(mode+"-error.txt"));failure<<error.what()<<'\n';
        std::cerr<<error.what()<<'\n';return 1;
    }
}
