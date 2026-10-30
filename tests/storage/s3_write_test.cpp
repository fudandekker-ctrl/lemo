#include "../task_plan_fixture.hpp"
#include "../registered_cluster_fixture.hpp"
#include "../catalog_proxy.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/transport/server.hpp"
#include "cspark/master/coordinator.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/storage/s3_write.hpp"
#include "cspark/table/iceberg_write.hpp"
#include "cspark/storage/storage.hpp"
#include <cstdlib>
#include <iostream>
#include "cspark/executor/executor.hpp"
#include "cspark/transaction/file_publication.hpp"
#include <future>
#include <thread>
#include <chrono>
#include <csignal>
#include <fstream>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
extern char **environ;

int main(int argc, char **argv) {
    try {
        if (argc != 4) throw std::runtime_error("expected operation source URI");
        if (std::string(argv[1]).rfind("worker-", 0) == 0) {
            const std::string mode = argv[1];
            const auto root = std::filesystem::absolute(argv[2]).parent_path() / mode;
            std::filesystem::create_directory(root);
            cspark::CatalogStore store(root / "catalog.sqlite");
            bool lose_worker_ack = mode == "worker-reconcile";
            cspark::NetworkServer upstream({"127.0.0.1",0},"127.0.0.1",root/"catalog-upstream");
            cspark::CatalogRpcService catalog_service(upstream,store);upstream.start();
            cspark::NetworkServer catalog_server({"127.0.0.1",0},"127.0.0.1",root/"catalog");
            cspark::CatalogFaultProxy proxy(catalog_server,upstream.endpoint(),[&](const std::string &method,bool after) {
                if(lose_worker_ack && method=="RecordPublishedFile" && !after){lose_worker_ack=false;throw std::runtime_error("lost before record");}
            });
            catalog_server.start();
            store.begin_write({"write", "table", "orders", 0, std::string(argv[3]) + ".metadata", cspark::raw_schema()});
            if (mode != "worker-unreserved") store.reserve_files("write", {argv[3]});
            struct Child {
                pid_t pid = -1;
                ~Child() { if (pid > 0) { kill(pid, SIGKILL); while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {} } }
            } worker;
            const auto binary = std::filesystem::absolute(argv[0]).parent_path() / "cspark";
            const auto fixture_binary = binary.parent_path() / "worker_server_fixture";
            std::vector<std::string> args{fixture_binary.string(), "serve", "127.0.0.1", "0", (root / "worker").string()};
            std::vector<char *> child_args; for (auto &arg : args) child_args.push_back(arg.data()); child_args.push_back(nullptr);
            if (posix_spawn(&worker.pid, fixture_binary.c_str(), nullptr, nullptr, child_args.data(), environ))
                throw std::runtime_error("cannot start publication Worker");
            auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            std::string address;
            while (address.empty()) {
                std::ifstream endpoint(root / "worker/endpoint"); endpoint >> address;
                if (std::chrono::steady_clock::now() >= deadline) throw std::runtime_error("publication Worker startup timeout");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            cspark::NetworkClient client(cspark::Endpoint::parse(address), 3000);
            const auto incarnation = client.health();
            if (mode == "worker-coordinator" || mode == "worker-coordinator-reject") {
                cspark::CatalogClient catalog(catalog_server.endpoint());
                cspark::ExecutionPlan plan;
                cspark::PlanStage stage; stage.id = 0; stage.operation = cspark::TaskOperation::LocalPlan;
                const auto input=root/"input.parquet";
                cspark::DuckDBExecutor fixture((root/"fixture-spill").string());
                fixture.query("COPY (SELECT 7::BIGINT AS user_id,9::BIGINT AS amount) TO "+cspark::sql_string(input.string())+" (FORMAT PARQUET)");
                stage.local_plan=cspark::test::identity_fragment(cspark::raw_schema());
                stage.table_output=cspark::TableOutput{0,cspark::raw_schema()};
                for(uint32_t id=0;id<2;++id)stage.tasks.push_back(cspark::test::source_task(id,{{input,{}}}));
                plan.stages.push_back(stage); plan.result_stage = 0;
                cspark::test::RegisteredCoordinator coordinator(root / "query", {cspark::Endpoint::parse(address)});
                bool rejected = false;
                std::vector<cspark::PublishedTableOutput> outputs;
                try {
                    outputs = coordinator.execute_table_remote(plan, [&](const cspark::TaskIdentity &identity) {
                        const auto uri = std::string(argv[3]) + '/' + cspark::remote_task_key(identity) + ".parquet";
                        catalog.reserve_files("write", {uri});
                        return cspark::RemoteTableWrite{catalog_server.endpoint(), "write", uri};
                    }, [&](const cspark::RemoteTableWrite &target, const cspark::OutputFile &file) {
                        if (mode == "worker-coordinator-reject") return std::string("bad-digest");
                        for (const auto &record : catalog.published_files(target.request_id))
                            if (record.uri == target.uri && record.bytes == static_cast<int64_t>(file.bytes)) return record.sha256;
                        throw std::runtime_error("selected output lacks Catalog receipt");
                    });
                } catch (const std::exception &) { if (mode != "worker-coordinator-reject") throw; rejected = true; }
                const auto marker = root / "query/table-output/selected-remote.txt";
                if (mode == "worker-coordinator-reject") {
                    if (!rejected || std::filesystem::exists(marker)) throw std::runtime_error("unconfirmed remote output selected");
                } else {
                    if (outputs.size() != 2 || !std::filesystem::exists(marker) || outputs[0].target.uri == outputs[1].target.uri)
                        throw std::runtime_error("remote selection incomplete or reused target");
                    for (const auto &output : outputs) if (output.rows != 1 || output.sha256.size() != 64 || !output.bytes ||
                        output.worker.str() != address || output.incarnation != incarnation)
                        throw std::runtime_error("selected remote descriptor lost fields");
                }
                if (mode == "worker-coordinator") {
                    const auto confirm = [&](const cspark::RemoteTableWrite &target, const cspark::OutputFile &file) {
                        for (const auto &record : catalog.published_files(target.request_id))
                            if (record.uri == target.uri && record.bytes == static_cast<int64_t>(file.bytes)) return record.sha256;
                        throw std::runtime_error("restore lacks receipt");
                    };
                    const auto restore = [&](const std::string &query, const std::string &request,
                                             const cspark::Schema &schema) {
                        return cspark::read_remote_table_outputs(marker.parent_path(), schema, query,
                            catalog_server.endpoint(), request, confirm);
                    };
                    const auto restored = restore(coordinator.query_id(), "write", cspark::raw_schema());
                    if (restored.size() != outputs.size()) throw std::runtime_error("restore lost tasks");
                    for (size_t i = 0; i < restored.size(); ++i)
                        if (!(restored[i].identity == outputs[i].identity) || restored[i].sha256 != outputs[i].sha256 ||
                            restored[i].target.uri != outputs[i].target.uri || restored[i].worker.str() != address ||
                            restored[i].incarnation != incarnation)
                            throw std::runtime_error("restore changed descriptor");
                    size_t rejection_case = 0;
                    const auto rejects = [&](auto action) {
                        ++rejection_case;
                        bool failed = false; try { action(); } catch (const std::exception &) { failed = true; }
                        if (!failed) throw std::runtime_error("invalid remote restore accepted case " + std::to_string(rejection_case));
                    };
                    cspark::DuckDBExecutor inspector((root / "inspect-spill").string());
                    cspark::configure_s3(inspector, std::getenv("CSPARK_EXTENSION_DIRECTORY"));
                    const auto &selected = outputs.front();
                    const cspark::FileFingerprint fingerprint{selected.bytes, selected.sha256};
                    const auto inspect = [&](const cspark::Schema &schema, int64_t rows) {
                        return cspark::inspect_published_iceberg_parquet(inspector, schema, selected.target.uri, rows, fingerprint);
                    };
                    const auto inspected = inspect(cspark::raw_schema(), 1);
                    if (inspected.path != selected.target.uri || inspected.rows != 1 ||
                        inspected.bytes != static_cast<int64_t>(selected.bytes))
                        throw std::runtime_error("remote Parquet inspection changed descriptor");
                    rejects([&] { inspect(cspark::raw_schema(), 2); });
                    auto wrong_id = cspark::raw_schema(); wrong_id.front().id = 99;
                    rejects([&] { inspect(wrong_id, 1); });
                    auto wrong_type = cspark::raw_schema(); wrong_type.front().type.kind = cspark::TypeKind::Varchar;
                    rejects([&] { inspect(wrong_type, 1); });
                    const auto null_file = root / "null.parquet";
                    cspark::write_iceberg_parquet(inspector, "SELECT NULL::BIGINT AS user_id, 9::BIGINT AS amount",
                        cspark::raw_schema(), root / "null.tmp", null_file);
                    const auto null_uri = std::string(argv[3]) + "-null.parquet";
                    const auto null_receipt = cspark::publish_s3_file(null_file, null_uri);
                    auto required = cspark::raw_schema(); required.front().nullable = false;
                    rejects([&] { cspark::inspect_published_iceberg_parquet(inspector, required, null_uri, 1,
                        {null_receipt.bytes, null_receipt.sha256}); });
                    auto wrong_fingerprint = fingerprint;
                    wrong_fingerprint.sha256.front() = wrong_fingerprint.sha256.front() == 'a' ? 'b' : 'a';
                    rejects([&] { cspark::inspect_published_iceberg_parquet(inspector, cspark::raw_schema(),
                        selected.target.uri, 1, wrong_fingerprint); });
                    rejects([&] { restore("wrong-query", "write", cspark::raw_schema()); });
                    rejects([&] { restore(coordinator.query_id(), "wrong-request", cspark::raw_schema()); });
                    auto wrong_schema = cspark::raw_schema(); wrong_schema.front().name = "wrong";
                    rejects([&] { restore(coordinator.query_id(), "write", wrong_schema); });
                    std::ifstream original_file(marker);
                    const std::string original((std::istreambuf_iterator<char>(original_file)), {});
                    std::filesystem::permissions(marker, std::filesystem::perms::owner_write,
                        std::filesystem::perm_options::add);
                    const auto corrupt = [&](const std::string &value) {
                        { std::ofstream out(marker); out << value; out.close();
                          if (!out) throw std::runtime_error("cannot corrupt test marker"); }
                        rejects([&] { restore(coordinator.query_id(), "write", cspark::raw_schema()); });
                    };
                    corrupt(original + "unexpected\n");
                    auto wrong_digest = original;
                    const auto digest_at = wrong_digest.find(outputs.front().sha256);
                    wrong_digest[digest_at] = wrong_digest[digest_at] == 'a' ? 'b' : 'a'; corrupt(wrong_digest);
                    auto negative = original; negative.replace(negative.find("tasks 2"), 7, "tasks -1"); corrupt(negative);
                    const auto first_task = original.find("\ntask ") + 1;
                    const auto second_task = original.find("\ntask ", first_task) + 1;
                    corrupt(original.substr(0, second_task) + original.substr(first_task, second_task - first_task));
                    corrupt(original.substr(0, original.size() / 2));
                    { std::ofstream out(marker); out << original; }
                    restore(coordinator.query_id(), "write", cspark::raw_schema());
                }
                for (const auto &entry : std::filesystem::recursive_directory_iterator(root / "query"))
                    if (entry.path().extension() == ".parquet") throw std::runtime_error("Coordinator mirrored published data");
                if (client.stats().files_sent != 0 || store.committed("write"))
                    throw std::runtime_error("remote selection relayed bytes or committed table");
                return 0;
            }
            cspark::RemoteTask task;
            task.spec.identity = {"publish", 0, 0, 0};
            task.spec.operation = cspark::TaskOperation::LocalPlan;
            task.spec.local_plan=cspark::test::constant_rows(cspark::raw_schema(),{cspark::integer_expression(7),cspark::integer_expression(9)});
            task.spec.table_output=cspark::TableOutput{0,cspark::raw_schema()};
            task.spec.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};
            task.spec.output_directory = root / "unused";
            task.publication = cspark::RemoteTableWrite{catalog_server.endpoint(), "write", argv[3]};
            task = cspark::decode_remote_task(cspark::encode_remote_task(task));
            auto invalid = task; invalid.spec.table_output.reset();
            bool rejected = false;
            try { cspark::encode_remote_task(invalid); } catch (...) { rejected = true; }
            if (!rejected) throw std::runtime_error("non-WriteTable publication accepted");
            client.submit(incarnation, task);
            if (mode == "worker-cancel") {
                const auto marker = std::filesystem::path(std::string(argv[2]) + ".started");
                deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (!std::filesystem::exists(marker)) {
                    if (std::chrono::steady_clock::now() >= deadline) throw std::runtime_error("Worker PUT did not reach server");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                if (!client.cancel(incarnation, task.spec.identity)) throw std::runtime_error("Worker upload cancel rejected");
            }
            deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
            cspark::RemoteStatus status;
            do {
                status = client.status(incarnation, task.spec.identity);
                if (std::chrono::steady_clock::now() >= deadline) throw std::runtime_error("Worker publication did not terminate");
                if (status.state != "running" && status.state != "queued") break;
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            } while (true);
            const auto records = store.published_files("write");
            const auto recovery = root / "worker" / ("session-" + incarnation) / "publications" / cspark::remote_task_key(task.spec.identity);
            if (!std::filesystem::exists(recovery / "data.parquet") || !std::filesystem::exists(recovery / "request.remote"))
                throw std::runtime_error("Worker lost publication recovery files");
            if (mode == "worker-publish" || mode == "worker-restart" || mode == "worker-aborted") {
                const auto fingerprint = cspark::fingerprint_local_file(recovery / "data.parquet");
                if (status.state != "succeeded" || !status.result || status.result->outputs[0].rows != 1 || records.size() != 1 ||
                    records[0].sha256 != fingerprint.sha256 || records[0].bytes != static_cast<int64_t>(fingerprint.bytes))
                    throw std::runtime_error("Worker publication missing success/acknowledgement: " + status.detail);
            } else if (status.state != (mode == "worker-cancel" ? "cancelled" : "failed") || status.result || !records.empty())
                throw std::runtime_error("failed/cancelled Worker publication became visible");
            client.submit(incarnation, task);
            if (client.status(incarnation, task.spec.identity).executions != 1 || client.stats().files_sent != 0 || store.committed("write"))
                throw std::runtime_error("publication repeated, relayed bytes or committed table");
            if (mode == "worker-reconcile" || mode == "worker-uncertain") {
                bool active = false;
                try { client.reconcile_publication(incarnation, task.spec.identity); } catch (...) { active = true; }
                if (!active) throw std::runtime_error("reconciled without closed query");
            }
            bool early_release = false;
            try { client.release_publication(incarnation, task.spec.identity); } catch (...) { early_release = true; }
            if (!early_release) throw std::runtime_error("release accepted before query close");
            deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
            while (!client.close_query(incarnation, "publish")) {
                if (std::chrono::steady_clock::now() >= deadline) throw std::runtime_error("publication query did not close");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            if (!std::filesystem::exists(recovery / "data.parquet")) throw std::runtime_error("close_query removed publication recovery bytes");
            bool pending_release = false;
            try { client.release_publication(incarnation, task.spec.identity); } catch (...) { pending_release = true; }
            if (!pending_release || !std::filesystem::exists(recovery / "data.parquet"))
                throw std::runtime_error("uncommitted recovery file released");
            if (mode == "worker-reconcile" || mode == "worker-uncertain") {
                if (mode == "worker-reconcile" && !std::filesystem::exists(recovery / "uploaded.receipt"))
                    throw std::runtime_error("Worker PUT receipt missing");
                if (mode == "worker-uncertain" && (std::filesystem::exists(recovery / "uploaded.receipt") ||
                    !std::filesystem::exists(recovery / "uploaded.receipt.intent")))
                    throw std::runtime_error("uncertain Worker PUT evidence incorrect");
                std::vector<std::string> arguments{binary.string(), "reconcile-publication", address, incarnation, "publish", "0", "0", "0"};
                std::vector<char *> pointers; for (auto &argument : arguments) pointers.push_back(argument.data()); pointers.push_back(nullptr);
                for (int attempt = 0; attempt < 2; ++attempt) {
                    pid_t child = -1; int code = 0;
                    if (posix_spawn(&child, binary.c_str(), nullptr, nullptr, pointers.data(), environ))
                        throw std::runtime_error("cannot launch reconciliation CLI");
                    pid_t waited; do { waited = waitpid(child, &code, 0); } while (waited < 0 && errno == EINTR);
                    if (waited != child || !WIFEXITED(code) || WEXITSTATUS(code)) throw std::runtime_error("reconciliation CLI failed");
                }
                const auto restored = store.published_files("write");
                if (restored.size() != 1 || store.committed("write") || !std::filesystem::exists(recovery / "data.parquet"))
                    throw std::runtime_error("reconciliation changed commit or removed recovery");
                if (client.stats().executions != 1) throw std::runtime_error("reconciliation reran task");
                store.abort_write("write");
                bool aborted = false;
                try { client.reconcile_publication(incarnation, task.spec.identity); } catch (...) { aborted = true; }
                if (!aborted) throw std::runtime_error("Worker reconciled aborted write");
                return 0;
            }
            if (mode == "worker-cancel" || mode == "worker-unreserved") {
                store.abort_write("write");
                bool unconfirmed = false;
                try { client.release_publication(incarnation, task.spec.identity); } catch (...) { unconfirmed = true; }
                if (!unconfirmed || !std::filesystem::exists(recovery / "data.parquet"))
                    throw std::runtime_error("unconfirmed aborted copy released");
            }
            if (mode == "worker-aborted") {
                store.abort_write("write");
                bool retained = false;
                try { client.release_publication(incarnation, task.spec.identity); } catch (...) { retained = true; }
                if (!retained || !std::filesystem::exists(recovery / "data.parquet"))
                    throw std::runtime_error("aborted but present object lost recovery copy");
                const auto fenced = store.fence_orphan_files("write");
                if (fenced.size() != 1) throw std::runtime_error("publication not fenced");
                cspark::remove_s3_receipt(fenced.front().uri,
                    {static_cast<uint64_t>(fenced.front().bytes), fenced.front().sha256});
                client.release_publication(incarnation, task.spec.identity);
                client.release_publication(incarnation, task.spec.identity);
                if (std::filesystem::exists(recovery)) throw std::runtime_error("reclaimed publication copy retained");
                return 0;
            }
            if (mode == "worker-restart") {
                bool locked = false;
                try { cspark::WorkerServer duplicate({"127.0.0.1", 0}, "127.0.0.1", root / "worker"); }
                catch (...) { locked = true; }
                if (!locked) throw std::runtime_error("two Workers acquired one root");
                kill(worker.pid, SIGKILL); while (waitpid(worker.pid, nullptr, 0) < 0 && errno == EINTR) {}
                worker.pid = -1; std::filesystem::remove(root / "worker/endpoint");
                if (posix_spawn(&worker.pid, binary.c_str(), nullptr, nullptr, child_args.data(), environ))
                    throw std::runtime_error("cannot restart Worker");
                address.clear(); deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
                while (address.empty()) {
                    std::ifstream endpoint(root / "worker/endpoint"); endpoint >> address;
                    if (std::chrono::steady_clock::now() >= deadline) throw std::runtime_error("restart timeout");
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                cspark::NetworkClient restarted(cspark::Endpoint::parse(address), 3000);
                const auto current = restarted.health();
                if (current == incarnation) throw std::runtime_error("restart reused incarnation");
                bool pending = false;
                try { restarted.release_previous_publication(current, incarnation, task.spec.identity); } catch (...) { pending = true; }
                if (!pending || !std::filesystem::exists(recovery / "data.parquet")) throw std::runtime_error("uncommitted old copy released");
                restarted.reconcile_previous_publication(current, incarnation, task.spec.identity);
                store.commit({"write", "table", "orders", 0, std::string(argv[3]) + ".metadata", cspark::raw_schema()});
                const auto marker = recovery.parent_path().parent_path() / "exclusive-root-v1";
                std::filesystem::rename(marker, marker.string() + ".held");
                bool legacy = false;
                try { restarted.release_previous_publication(current, incarnation, task.spec.identity); } catch (...) { legacy = true; }
                if (!legacy) throw std::runtime_error("unproven old session released");
                std::filesystem::rename(marker.string() + ".held", marker);
                restarted.release_previous_publication(current, incarnation, task.spec.identity);
                restarted.release_previous_publication(current, incarnation, task.spec.identity);
                if (std::filesystem::exists(recovery)) throw std::runtime_error("old committed copy retained");
                return 0;
            }
            if (mode == "worker-publish") {
                // Catalog lifecycle fixture: the release decision requires its committed state.
                store.commit({"write", "table", "orders", 0, std::string(argv[3]) + ".metadata", cspark::raw_schema()});
                bool stale = false;
                try { client.release_publication("stale", task.spec.identity); } catch (...) { stale = true; }
                if (!stale) throw std::runtime_error("stale release accepted");
                const auto data = recovery / "data.parquet";
                std::ifstream original_file(data, std::ios::binary);
                const std::string original((std::istreambuf_iterator<char>(original_file)), {});
                std::filesystem::permissions(data, std::filesystem::perms::owner_write, std::filesystem::perm_options::add);
                { std::ofstream corrupt(data); corrupt << "changed"; }
                bool mismatch = false;
                try { client.release_publication(incarnation, task.spec.identity); } catch (...) { mismatch = true; }
                if (!mismatch || !std::filesystem::exists(data)) throw std::runtime_error("changed recovery data released");
                { std::ofstream restored(data, std::ios::binary); restored << original; }
                const auto release_cli = [&](const std::string &stage, bool success) {
                    std::vector<std::string> arguments{binary.string(), "release-publication", address, incarnation,
                        task.spec.identity.query_id, stage, "0", "0"};
                    std::vector<char *> pointers;
                    for (auto &argument : arguments) pointers.push_back(argument.data());
                    pointers.push_back(nullptr);
                    pid_t child = -1;
                    if (posix_spawn(&child, binary.c_str(), nullptr, nullptr, pointers.data(), environ))
                        throw std::runtime_error("cannot start release CLI");
                    int code = 0;
                    pid_t waited;
                    do { waited = waitpid(child, &code, 0); } while (waited < 0 && errno == EINTR);
                    if (waited != child || !WIFEXITED(code) || (WEXITSTATUS(code) == 0) != success)
                        throw std::runtime_error("unexpected release CLI outcome");
                };
                release_cli("-1", false);
                release_cli("4294967296", false);
                if (!std::filesystem::exists(data)) throw std::runtime_error("invalid CLI removed recovery data");
                release_cli("0", true);
                release_cli("0", true);
                if (std::filesystem::exists(recovery)) throw std::runtime_error("committed publication copy retained");
            }
            return 0;
        }
        if (std::string(argv[1]).rfind("reserved-", 0) == 0) {
            const std::string mode = argv[1];
            const auto root = std::filesystem::absolute(argv[2]).parent_path() / mode;
            std::filesystem::create_directory(root);
            cspark::CatalogStore store(root / "catalog.sqlite");
            bool lose_record = mode == "reserved-reconcile";
            cspark::NetworkServer upstream({"127.0.0.1",0},"127.0.0.1",root/"catalog-upstream");
            cspark::CatalogRpcService catalog_service(upstream,store);upstream.start();
            cspark::NetworkServer server({"127.0.0.1",0},"127.0.0.1",root/"server");
            cspark::CatalogFaultProxy proxy(server,upstream.endpoint(),[&](const std::string &method,bool after) {
                if(method!="RecordPublishedFile")return;
                if(lose_record && !after){lose_record=false;throw std::runtime_error("lost before recording");}
                if(mode=="reserved-ack-lost" && after)throw std::runtime_error("invalid acknowledgement response");
            });
            server.start(); cspark::CatalogClient catalog(server.endpoint());
            catalog.begin_write({"write", "table", "orders", 0, std::string(argv[3]) + ".metadata", cspark::raw_schema()});
            if (mode != "reserved-missing") catalog.reserve_files("write", {argv[3]});
            if (mode == "reserved-aborted") catalog.abort_write("write");
            auto expected = cspark::fingerprint_local_file(argv[2]);
            if (mode == "reserved-changed") expected.sha256 = std::string(64, '0');
            try {
                const auto receipt = cspark::publish_reserved_s3_file(catalog, "write", argv[2], argv[3], expected, nullptr,
                    (mode == "reserved-reconcile" || mode == "reserved-uncertain" || mode == "reserved-foreign-evidence") ? root / "uploaded.receipt" : std::filesystem::path{});
                const auto records = catalog.published_files("write");
                if (records.size() != 1 || records[0].uri != receipt.uri || records[0].bytes != receipt.bytes ||
                    records[0].sha256 != expected.sha256 || catalog.write_state("write") != cspark::WriteState::Prepared || catalog.committed("write"))
                    throw std::runtime_error("publication lost acknowledgement or committed table");
            } catch (...) {
                const auto records = catalog.published_files("write");
                if (mode == "reserved-uncertain" || mode == "reserved-foreign-evidence") {
                    const auto receipt = root / "uploaded.receipt";
                    const auto intent = root / "uploaded.receipt.intent";
                    if (!records.empty() || std::filesystem::exists(receipt) || !std::filesystem::exists(intent))
                        throw std::runtime_error("uncertain publication evidence incorrect");
                    if (mode == "reserved-foreign-evidence") {
                        bool refused = false;
                        try { cspark::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt); } catch (...) { refused = true; }
                        if (!refused || !catalog.published_files("write").empty()) throw std::runtime_error("foreign same-content object adopted");
                        throw;
                    }
                    std::ifstream original_file(intent);
                    const std::string original((std::istreambuf_iterator<char>(original_file)), {});
                    auto changed = original; changed[changed.size() - 2] = changed[changed.size() - 2] == 'a' ? 'b' : 'a';
                    std::filesystem::permissions(intent, std::filesystem::perms::owner_write, std::filesystem::perm_options::add);
                    { std::ofstream out(intent); out << changed; }
                    bool refused = false;
                    try { cspark::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt); } catch (...) { refused = true; }
                    if (!refused || !catalog.published_files("write").empty()) throw std::runtime_error("mismatched publication token adopted");
                    { std::ofstream out(intent); out << original; }
                    cspark::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt);
                    cspark::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt);
                    if (catalog.published_files("write").size() != 1 || catalog.committed("write"))
                        throw std::runtime_error("uncertain PUT reconciliation changed transaction");
                    return 0;
                }
                if (mode == "reserved-reconcile") {
                    const auto receipt = root / "uploaded.receipt";
                    if (!records.empty() || !std::filesystem::exists(receipt))
                        throw std::runtime_error("upload evidence missing before acknowledgement");
                    std::filesystem::rename(receipt, root / "saved.receipt");
                    std::filesystem::rename(root / "uploaded.receipt.intent", root / "saved.intent");
                    bool missing = false;
                    try { cspark::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt); } catch (...) { missing = true; }
                    if (!missing || !catalog.published_files("write").empty()) throw std::runtime_error("reconciled without PUT evidence");
                    std::filesystem::rename(root / "saved.receipt", receipt);
                    std::filesystem::rename(root / "saved.intent", root / "uploaded.receipt.intent");
                    cspark::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt);
                    cspark::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt);
                    const auto restored = catalog.published_files("write");
                    if (restored.size() != 1 || restored.front().sha256 != expected.sha256 || catalog.committed("write"))
                        throw std::runtime_error("publication reconciliation changed transaction");
                    catalog.abort_write("write");
                    bool aborted = false;
                    try { cspark::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt); } catch (...) { aborted = true; }
                    if (!aborted) throw std::runtime_error("reconciled aborted publication");
                    return 0;
                }
                if (mode == "reserved-ack-lost") {
                    if (records.size() != 1 || records[0].sha256 != expected.sha256 || catalog.committed("write"))
                        throw std::runtime_error("lost acknowledgement was not recoverable");
                } else if (!records.empty()) throw std::runtime_error("failed publication acknowledged object");
                throw;
            }
            return 0;
        }
        if (std::string(argv[1]) == "cancel-before") {
            const std::atomic<bool> stop{true};
            cspark::publish_s3_file(argv[2], argv[3], &stop);
            throw std::runtime_error("pre-cancelled PUT was accepted");
        } else if (std::string(argv[1]) == "cancel-publish") {
            std::atomic<bool> stop{false};
            auto pending = std::async(std::launch::async, [&] { return cspark::publish_s3_file(argv[2], argv[3], &stop); });
            const auto marker = std::filesystem::path(std::string(argv[2]) + ".started");
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!std::filesystem::exists(marker)) {
                if (std::chrono::steady_clock::now() >= deadline) { stop = true; throw std::runtime_error("PUT never reached server"); }
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            stop = true;
            if (pending.wait_for(std::chrono::seconds(3)) != std::future_status::ready)
                throw std::runtime_error("cancelled PUT did not stop promptly");
            pending.get(); // Must throw PublicationUncertain, never return a receipt.
            throw std::runtime_error("cancelled PUT returned success");
        } else if (std::string(argv[1]) == "publish") {
            const auto result = cspark::publish_s3_file(argv[2], argv[3]);
            std::cout << result.bytes << ' ' << result.sha256 << '\n';
        } else if (std::string(argv[1]) == "verify") {
            const auto expected = cspark::fingerprint_local_file(argv[2]);
            const bool receipt = cspark::verify_s3_receipt(argv[3], expected);
            const bool local = cspark::verify_s3_file(argv[2], argv[3]);
            if (receipt != local) throw std::runtime_error("receipt and local comparison disagree");
            return receipt ? 0 : 4;
        } else if (std::string(argv[1]) == "absent") {
            return cspark::s3_object_absent(argv[3]) ? 0 : 4;
        } else if (std::string(argv[1]) == "remove-receipt") {
            const auto expected = cspark::fingerprint_local_file(argv[2]);
            // Remove the supplied local copy before exercising the receipt API.
            std::filesystem::remove(argv[2]);
            const auto result = cspark::remove_s3_receipt(argv[3], expected);
            std::cout << (result == cspark::S3Removal::Removed ? "removed" : "absent") << '\n';
        } else if (std::string(argv[1]) == "remove") {
            const auto result = cspark::remove_s3_file(argv[2], argv[3], cspark::fingerprint_local_file(argv[2]));
            std::cout << (result == cspark::S3Removal::Removed ? "removed" : "absent") << '\n';
        } else throw std::runtime_error("invalid operation");
        return 0;
    } catch (const cspark::Cancelled &error) { std::cerr << error.what() << '\n'; return 5;
    } catch (const cspark::S3ObjectExists &error) { std::cerr << error.what() << '\n'; return 2;
    } catch (const cspark::PublicationUncertain &error) { std::cerr << error.what() << '\n'; return 3;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
