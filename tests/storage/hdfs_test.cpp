#include "../remote_result_storage_fixture.hpp"
#include "../expression_builders.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/query_planning.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/storage/hdfs.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/storage/hdfs_files.hpp"
#include <duckdb/common/file_system.hpp>
#include "cspark/executor/executor.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/table/scan.hpp"
#include "cspark/table/table.hpp"
#include <vector>
#include <cstdlib>
#include <charconv>
#include <future>
#include <thread>
#include <filesystem>
#include <chrono>
#include <iostream>
#include <stdexcept>
int main(int argc, char **argv) {
    try {
        if (argc != 8) throw std::invalid_argument("expected endpoint authority URI user operation offset length");
        cspark::WebHdfsReader reader(argv[1], argv[2], argv[4]);
        if (std::string(argv[5]) == "backend-selection") {
            unsetenv("CSPARK_HDFS_READ_BACKEND");
            unsetenv("CSPARK_HDFS_RPC_ENDPOINT");
            const auto default_rejected = [&] {
                try { cspark::HdfsReadSession files(argv[1], argv[2], argv[4]); }
                catch (const std::exception &error) {
                    const std::string message = error.what();
                    if (message == "libhdfspp backend was not built" ||
                        message == "native HDFS endpoint requires numeric IPv4:port") return;
                    throw;
                }
                throw std::runtime_error("default HDFS backend silently used WebHDFS");
            };
            default_rejected();
            setenv("CSPARK_HDFS_READ_BACKEND", "", 1);
            default_rejected();
            setenv("CSPARK_HDFS_READ_BACKEND", "unknown", 1);
            bool rejected = false;
            try { cspark::HdfsReadSession files(argv[1], argv[2], argv[4]); }
            catch (const std::invalid_argument &) { rejected = true; }
            if (!rejected) throw std::runtime_error("unknown HDFS backend accepted");
            return 0;
        }
        if(std::string(argv[5])=="query-result") {
            cspark::test::remote_result_storage_contract(std::filesystem::path(argv[7])/"rows");
            cspark::test::remote_result_storage_contract(std::filesystem::path(argv[7])/"empty",true);
            cspark::test::remote_result_storage_contract(std::filesystem::path(argv[7])/"cancel",false,true);return 0;
        }
        if(std::string(argv[5])=="result-create") {reader.create_result(argv[3],argv[6]);return 0;}
        if(std::string(argv[5])=="result-delete") {reader.delete_result(argv[3]);return 0;}
        if(std::string(argv[5])=="cancel-result-create") {
            auto creating=std::async(std::launch::async,[&] {
                try {reader.create_result(argv[3],argv[6]);return false;}
                catch(const cspark::Cancelled &) {return true;}
            });
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(3);
            while(!std::filesystem::exists(argv[7]) && std::chrono::steady_clock::now()<deadline)
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            reader.request_stop();
            if(creating.wait_for(std::chrono::seconds(3))!=std::future_status::ready || !creating.get())
                throw std::runtime_error("stalled CREATE did not cancel");
            return 0;
        }
        if (std::string(argv[5]) == "reuse-session") {
            auto copy = reader;
            for (int i = 0; i < 8; ++i) {
                if (copy.status_json(argv[3]).empty() || reader.read_range(argv[3], 0, 16).size() != 16)
                    throw std::runtime_error("reused reader lost response");
            }
            std::vector<std::future<std::string>> reads;
            for (int i = 0; i < 8; ++i) reads.push_back(std::async(std::launch::async,
                [copy, uri = std::string(argv[3]), i] { return copy.read_range(uri, i * 17, 16); }));
            for (int i = 0; i < 8; ++i) {
                const auto data = reads[i].get();
                for (size_t j = 0; j < data.size(); ++j)
                    if (static_cast<unsigned char>(data[j]) != (i * 17 + j) % 256)
                        throw std::runtime_error("concurrent read responses crossed");
            }
            const auto stats = reader.stats();
            if (stats.status_requests != 8 || stats.range_requests != 16 || stats.range_bytes != 256)
                throw std::runtime_error("reused reader lost counters");
            auto independent=reader.independent_reader();
            if(independent.status_json(argv[3]).empty() || reader.stats().status_requests!=9)
                throw std::runtime_error("independent connection lost shared accounting");
            reader.request_stop();
            bool cancelled=false;
            try {independent.read_range(argv[3],0,16);}catch(const cspark::Cancelled &) {cancelled=true;}
            if(!cancelled)throw std::runtime_error("independent connection lost shared cancellation");
            std::cout << "PASS reused read session\n";
            return 0;
        }
        if (std::string(argv[5]) == "fileio-metadata") {
            cspark::HdfsFileIO io(argv[1], argv[2], argv[4]);
            if (io.canonical_uri(argv[3]) != argv[3]) throw std::runtime_error("FileIO lost logical identity");
            const auto data = io.read_metadata(argv[3]);
            io.request_stop();
            bool stopped = false;
            try { io.read_metadata(argv[3]); } catch (const cspark::Cancelled &) { stopped = true; }
            if (!stopped) throw std::runtime_error("stopped FileIO accepted metadata request");
            std::cout.write(data.data(), static_cast<std::streamsize>(data.size()));
            return 0;
        }
        if (std::string(argv[5]) == "fixture") {
            cspark::DuckDBExecutor executor(std::string(argv[7]) + "/fixture");
            executor.query("COPY (SELECT i::BIGINT AS id, CASE WHEN i%3=0 THEN NULL ELSE i::BIGINT END AS value FROM range(100000) t(i)) TO " +
                cspark::sql_string(argv[6]) + " (FORMAT PARQUET)");
            return 0;
        }
        if (std::string(argv[5]) == "task" || std::string(argv[5]) == "cancel-task") {
            const bool cancel = std::string(argv[5]) == "cancel-task";
            setenv("CSPARK_HDFS_ENDPOINT", argv[1], 1);
            setenv("CSPARK_HDFS_AUTHORITY", argv[2], 1);
            setenv("CSPARK_HDFS_USER", argv[4], 1);
            // HDFS-only tasks must not depend on S3 credentials/configuration.
            setenv("CSPARK_S3_USE_SSL", "invalid", 1);
            const auto root = std::filesystem::path(argv[7]);
            std::filesystem::create_directories(root);
            cspark::TaskSpec spec;
            spec.identity = {"hdfs", 0, 0, 0};

            spec.inputs = {{{}, 0, argv[3]}};
            const cspark::Schema schema{{1,"id",{cspark::TypeKind::BigInt},false},{2,"value",{cspark::TypeKind::BigInt},true}};
            cspark::TableDefinition source({},schema);source.object_uris={argv[3]};
            auto query=cspark::test::scan_query_fixture("hdfs_input",source);
            query.native_blocks[0].filter=cspark::comparison_expression("=",
                cspark::scalar_expression("mod",{cspark::test::query_column(query,1,"id"),cspark::integer_expression(7)}),
                cspark::integer_expression(0));
            const auto plan=cspark::compile_native_query(query,{{"hdfs_input",source}},1);
            if(plan.stages.size()!=1 || plan.stages.front().tasks.size()!=1 || !plan.stages.front().native_fragment)
                throw std::runtime_error("HDFS filter fixture must compile to one native task");
            spec=cspark::plan_task_spec(plan,plan.stages.front(),plan.stages.front().tasks.front(),
                spec.identity,root / "output");
            spec = cspark::decode_task_spec(cspark::encode_task_spec(spec));
            if (spec.inputs[0].uri != argv[3]) throw std::runtime_error("logical HDFS URI lost in protocol");
            cspark::DuckDBExecutor executor((root / "task-spill").string());
            if (cancel) {
                auto pending = std::async(std::launch::async, [&] {
                    try { cspark::execute_task(spec, &executor); }
                    catch (const std::exception &) { return true; }
                    return false;
                });
                const auto marker = root / "cancel.started";
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (!std::filesystem::exists(marker) && std::chrono::steady_clock::now() < deadline)
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                if (!std::filesystem::exists(marker)) throw std::runtime_error("task did not reach stalled I/O");
                executor.request_stop();
                if (pending.wait_for(std::chrono::seconds(3)) != std::future_status::ready || !pending.get())
                    throw std::runtime_error("task cancellation did not terminate I/O");
                if (std::filesystem::exists(spec.output_directory)) throw std::runtime_error("cancelled task published output");
                if (std::filesystem::exists(spec.output_directory.string() + ".tmp"))
                    throw std::runtime_error("cancelled task retained temporary output");
                executor.request_stop(); // Handler must already be detached and its scan session released.
            } else {
                cspark::execute_task(spec, &executor);
                const auto result = cspark::accept_result(spec);
                if (result.outputs.size() != 1 || result.outputs[0].rows != 14286)
                    throw std::runtime_error("unexpected HDFS task output");
                const auto remote = "SELECT * FROM read_parquet(" + cspark::sql_string(result.outputs[0].path.string()) + ")";
                const auto expected = "SELECT i::BIGINT AS id,CASE WHEN i%3=0 THEN NULL ELSE i::BIGINT END AS value FROM range(100000) t(i) WHERE i%7=0";
                int64_t differences = -1;
                executor.query("SELECT COUNT(*)::BIGINT FROM ((" + remote + " EXCEPT ALL " + expected + ") UNION ALL (" +
                    expected + " EXCEPT ALL " + remote + ")) d", [&](duckdb_data_chunk chunk) {
                        differences = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0))); return true;
                    });
                if (differences) throw std::runtime_error("HDFS task differs from DuckDB reference");
            }
            std::cout << "PASS HDFS task execution/cancellation\n";
            return 0;
        }
        if (std::string(argv[5]) == "native-range") {
            cspark::HdfsReadSession files(argv[1], argv[2], argv[4]);
            cspark::DuckDBExecutor executor(std::string(argv[7]) + "/range");
            files.configure(executor);
            const auto location = files.location(argv[3]);
            auto &filesystem = executor.register_file_system("cspark-hdfs-scan", nullptr);
            auto handle = filesystem.OpenFile(location, duckdb::FileFlags::FILE_FLAGS_READ);
            const uint64_t offset = 7, bytes = 9 * 1024 * 1024;
            std::vector<unsigned char> buffer(bytes);
            filesystem.Read(*handle, buffer.data(), bytes, offset);
            for (uint64_t i = 0; i < bytes; ++i)
                if (buffer[i] != (i + offset) % 256)
                    throw std::runtime_error("segmented native HDFS range bytes differ");
            return 0;
        }
        if (std::string(argv[5]) == "native-parquet" || std::string(argv[5]) == "native-cancel") {
            setenv("CSPARK_HDFS_ENDPOINT", argv[1], 1);
            setenv("CSPARK_HDFS_AUTHORITY", argv[2], 1);
            setenv("CSPARK_HDFS_USER", argv[4], 1);
            auto instance = std::make_shared<cspark::DuckDBInstance>(std::string(argv[7]) + "/native", cspark::ExecutorResources{});
            cspark::DuckDBExecutor executor(instance), survivor(instance);
            auto files = std::make_unique<cspark::StorageScanSession>(executor, std::vector<std::string>{argv[3]});
            const auto path = files->location(argv[3]);
            if (path.rfind("hdfs://cspark-scan-", 0) != 0 || files->location(argv[3]) != path)
                throw std::runtime_error("native scan did not retain an exact process-local capability");
            cspark::StorageScanSession live(survivor, {"hdfs://cluster/file"});
            const auto live_path = live.location("hdfs://cluster/file");
            auto check = [&](cspark::DuckDBExecutor &connection, const std::string &location) {
                const auto remote = "SELECT id,value FROM read_parquet(" + cspark::sql_string(location) + ") WHERE id%7=0";
                const auto expected = "SELECT i::BIGINT AS id,CASE WHEN i%3=0 THEN NULL ELSE i::BIGINT END AS value FROM range(100000) t(i) WHERE i%7=0";
                int64_t differences = -1;
                connection.query("SELECT COUNT(*)::BIGINT FROM ((" + remote + " EXCEPT ALL " + expected + ") UNION ALL (" + expected + " EXCEPT ALL " + remote + ")) d",
                    [&](duckdb_data_chunk chunk) { differences = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0))); return true; });
                if (differences) throw std::runtime_error("native HDFS scan differs from independent generated rows");
            };
            if (std::string(argv[5]) == "native-cancel") {
                auto pending = std::async(std::launch::async, [&] {
                    try { check(executor, path); } catch (const std::exception &) { return true; }
                    return false;
                });
                const auto marker = std::filesystem::path(argv[7]) / "cancel.started";
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (!std::filesystem::exists(marker) && std::chrono::steady_clock::now() < deadline)
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                if (!std::filesystem::exists(marker)) throw std::runtime_error("native scan never reached stalled backend");
                check(survivor, live_path);
                const auto begin = std::chrono::steady_clock::now();
                files.reset(); // Native reader holds State while the owning session is destroyed.
                if (pending.wait_for(std::chrono::seconds(3)) != std::future_status::ready || !pending.get())
                    throw std::runtime_error("native scan did not cancel with held reader");
                if (std::chrono::steady_clock::now() - begin > std::chrono::seconds(3))
                    throw std::runtime_error("native scan cleanup waited for network timeout");
            } else {
                auto first = std::async(std::launch::async, [&] { check(executor, path); });
                check(survivor, live_path); first.get();
                files->request_stop();
                bool stopped = false;
                try { files->location(argv[3]); } catch (const cspark::Cancelled &) { stopped = true; }
                if (!stopped) throw std::runtime_error("native scan accepted location after stop");
                files.reset();
            }
            check(survivor, live_path);
            bool stale = false;
            try { check(executor, path); } catch (const std::exception &) { stale = true; }
            if (!stale) throw std::runtime_error("expired native scan capability accepted");
            std::cout << "PASS native HDFS scan, isolation and teardown\n";
            return 0;
        }
        if (std::string(argv[5]) == "fileio-parquet") {
            cspark::DuckDBExecutor executor(std::string(argv[7]) + "/query");
            cspark::HdfsFileIO io(argv[1], argv[2], argv[4]);
            const auto fileio_location = io.scan_location(argv[3]);
            io.configure(executor);
            io.configure(executor);
            if (io.scan_location(argv[3]) != fileio_location || io.canonical_uri(argv[3]) != argv[3])
                throw std::runtime_error("FileIO route cache or logical identity changed");
            const auto remote = "SELECT id,value FROM read_parquet(" + cspark::sql_string(fileio_location) + ") WHERE id%7=0";
            const auto expected = "SELECT i::BIGINT AS id,CASE WHEN i%3=0 THEN NULL ELSE i::BIGINT END AS value FROM range(100000) t(i) WHERE i%7=0";
            int64_t differences = -1;
            executor.query("SELECT COUNT(*)::BIGINT FROM ((" + remote + " EXCEPT ALL " + expected + ") UNION ALL (" +
                expected + " EXCEPT ALL " + remote + ")) d", [&](duckdb_data_chunk chunk) {
                    differences = *static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk, 0))); return true;
                });
            if (differences != 0) throw std::runtime_error("HDFS Parquet differs from local DuckDB");
            {
                cspark::DuckDBExecutor second(std::string(argv[7]) + "/second-query");
                io.configure(second);
                second.query("SELECT COUNT(*) FROM read_parquet(" + cspark::sql_string(fileio_location) + ")");
                if (fileio_location.rfind("hdfs://cspark-scan-", 0) != 0)
                    throw std::runtime_error("FileIO still uses HTTP bridge");
                const auto discovered=cspark::discover_object_parquet_table({argv[3],argv[3]},io);
                const auto &id=discovered.statistics->columns.at(1);
                const auto &value=discovered.statistics->columns.at(2);
                if(discovered.object_uris!=std::vector<std::string>{argv[3],argv[3]} ||
                    discovered.statistics->rows!=200000 || id.minimum!=0 || id.maximum!=99999 ||
                    !id.range_exact || value.null_count!=66668)
                    throw std::runtime_error("HDFS footer statistics lost range, NULL count or bag identity");
            }
            io.request_stop();
            bool stopped = false;
            try { io.scan_location(argv[3]); } catch (const cspark::Cancelled &) { stopped = true; }
            if (!stopped) throw std::runtime_error("stopped FileIO returned cached location");
            stopped = false;
            try { cspark::discover_object_parquet_table({argv[3]},io); }
            catch (const cspark::Cancelled &) { stopped = true; }
            if (!stopped) throw std::runtime_error("stopped FileIO accepted footer discovery");
            std::cout << "PASS native HDFS FileIO\n";
            return 0;
        }
        if (std::string(argv[5]) == "cancel-range" || std::string(argv[5]) == "cancel-status") {
            auto copy = reader;
            auto pending = std::async(std::launch::async, [&] {
                try {
                    if (std::string(argv[5]) == "cancel-range") reader.read_range(argv[3], 0, 16);
                    else reader.status_json(argv[3]);
                } catch (const cspark::Cancelled &) { return true; }
                return false;
            });
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!std::filesystem::exists(argv[6]) && std::chrono::steady_clock::now() < deadline)
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            if (!std::filesystem::exists(argv[6])) throw std::runtime_error("request never reached stalled server");
            auto queued = std::async(std::launch::async, [&] {
                try { copy.read_range(argv[3], 0, 16); }
                catch (const cspark::Cancelled &) { return true; }
                return false;
            });
            // The first request remains in the server's stall. Observe the
            // second call enter measured_get before cancelling, so it must be
            // queued behind the held session rather than starting after stop.
            const auto queue_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
            while (copy.stats().status_requests + copy.stats().range_requests < 2) {
                if (std::chrono::steady_clock::now() >= queue_deadline)
                    throw std::runtime_error("second read never entered session admission");
                std::this_thread::yield();
            }
            if (pending.wait_for(std::chrono::seconds(0)) == std::future_status::ready ||
                queued.wait_for(std::chrono::seconds(0)) == std::future_status::ready)
                throw std::runtime_error("session admission fixture did not hold both calls");
            reader.request_stop(); reader.request_stop();
            if (queued.wait_for(std::chrono::seconds(3)) != std::future_status::ready || !queued.get())
                throw std::runtime_error("queued session read did not cancel");
            cspark::WebHdfsReader independent(argv[1], argv[2], argv[4]);
            if (independent.status_json("hdfs://" + std::string(argv[2]) + "/file").empty())
                throw std::runtime_error("cancellation affected independent reader");
            if (pending.wait_for(std::chrono::seconds(3)) != std::future_status::ready || !pending.get())
                throw std::runtime_error("in-flight read did not cancel promptly");
            bool stopped = false;
            try { copy.status_json(argv[3]); } catch (const cspark::Cancelled &) { stopped = true; }
            if (!stopped) throw std::runtime_error("reader copy lost permanent stop state");
            const auto metrics = copy.stats();
            if (metrics.failed_requests != 3 || metrics.status_requests + metrics.range_requests != 3 ||
                metrics.range_bytes != 0 || metrics.status_ns + metrics.range_ns == 0)
                throw std::runtime_error("cancelled HDFS requests lost metrics");
            std::cout << "PASS cancelled in-flight WebHDFS request\n";
            return 0;
        }
        const auto number = [](const std::string &value) {
            uint64_t n = 0;
            const auto parsed = std::from_chars(value.data(), value.data() + value.size(), n);
            if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size()) throw std::invalid_argument("invalid integer");
            return n;
        };
        const auto data = std::string(argv[5]) == "status" ? reader.status_json(argv[3]) : reader.read_range(argv[3], number(argv[6]), number(argv[7]));
        const auto metrics = reader.stats();
        const bool status = std::string(argv[5]) == "status";
        if (metrics.failed_requests != 0 || metrics.status_requests != (status ? 1u : 0u) ||
            metrics.range_requests != (status ? 0u : 1u) || metrics.range_bytes != (status ? 0u : data.size()) ||
            (status ? metrics.status_ns : metrics.range_ns) == 0)
            throw std::runtime_error("invalid HDFS transport metrics");
        const auto shared_metrics = cspark::WebHdfsReader(reader).stats();
        if (shared_metrics.range_bytes != metrics.range_bytes || shared_metrics.status_ns != metrics.status_ns)
            throw std::runtime_error("HDFS reader copies lost metrics");
        std::cout.write(data.data(), static_cast<std::streamsize>(data.size()));
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
