// Read the platform declaration before DuckDB defines its internal __restrict macro.
#include <spawn.h>
#include "../native_task_fragment_fixture.hpp"
#include "../../src/cli/worker_host.hpp"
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
#include <sys/wait.h>
#include <unistd.h>
extern char **environ;

int main(int argc, char **argv) {
    try {
        if (argc != 4) throw std::runtime_error("expected operation source URI");
        if (std::string(argv[1]).rfind("worker-", 0) == 0) {
            // Build historical evidence, then exercise only current recovery/lifecycle RPCs.
            const std::string mode=argv[1];
            const auto root=std::filesystem::absolute(argv[2]).parent_path()/mode;
            std::filesystem::create_directory(root);
            cspark::CatalogStore store(root/"catalog.sqlite");bool lose_ack=mode=="worker-reconcile";
            cspark::NetworkServer upstream({"127.0.0.1",0},"127.0.0.1",root/"catalog-upstream");
            cspark::CatalogRpcService service(upstream,store);upstream.start();
            cspark::NetworkServer catalog_server({"127.0.0.1",0},"127.0.0.1",root/"catalog");
            cspark::CatalogFaultProxy proxy(catalog_server,upstream.endpoint(),[&](const std::string &method,bool after) {
                if(lose_ack && method=="RecordPublishedFile" && !after){lose_ack=false;throw std::runtime_error("lost before record");}
            });catalog_server.start();cspark::CatalogClient catalog(catalog_server.endpoint());
            store.begin_write({"write","table","orders",0,std::string(argv[3])+".metadata",cspark::raw_schema()});
            if(mode!="worker-unreserved")store.reserve_files("write",{argv[3]});
            auto worker=make_registered_worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker->start();
            cspark::NetworkClient client(worker->endpoint(),3000);const auto incarnation=worker->incarnation();
            cspark::RemoteTask task;task.spec.identity={"publish",0,0,0};task.spec.output_directory="/ignored";
            // This saved request is historical recovery evidence. Keep its
            // LocalPlan encoding; replacing it would stop testing old receipts.
            cspark::LocalPlan historical;historical.version=52;
            cspark::LocalPlanNode values;values.kind=cspark::LocalNodeKind::Values;
            values.schema=cspark::raw_schema();values.expressions={cspark::integer_expression(7),cspark::integer_expression(9)};
            historical.nodes={values};historical.outputs={{0,0,true}};
            task.spec.local_plan=std::move(historical);
            task.spec.output_ports={{0,cspark::OutputLayout::Single,1,0,0}};task.spec.table_output=cspark::TableOutput{0,cspark::raw_schema()};
            task.publication=cspark::RemoteTableWrite{catalog_server.endpoint(),"write",argv[3]};
            auto submission=task;submission.spec.local_plan.reset();
            cspark::NativeQuery query;query.native_query_version=19;query.native_root=1;
            query.relational=cspark::LogicalPlan{};query.native_blocks={cspark::NativeQueryBlock{}};
            cspark::test::query_outputs(query,{{"user_id",cspark::integer_expression(7)},{"amount",cspark::integer_expression(9)}});
            submission.spec.native_fragment=cspark::test::fixed_task_fragment(query,{});
            bool rejected=false;try{client.submit(incarnation,submission);}catch(const std::exception &){rejected=true;}
            if(!rejected || client.stats().executions || !store.published_files("write").empty())
                throw std::runtime_error("retired publication executed or changed receipts");
            const auto recovery=root/"worker"/("session-"+incarnation)/"publications"/cspark::remote_task_key(task.spec.identity);
            std::filesystem::create_directories(recovery);
            const auto data=recovery/"data.parquet";cspark::DuckDBExecutor db((root/"spill").string());
            db.query("COPY (SELECT 7::BIGINT user_id,9::BIGINT amount) TO "+cspark::sql_string(data.string())+" (FORMAT PARQUET)");
            {std::ofstream out(recovery/"request.remote");out<<cspark::encode_remote_task(task);out.close();if(!out)throw std::runtime_error("historical request fixture failed");}
            if(mode=="worker-unreserved") {
                client.close_query(incarnation,task.spec.identity.query_id);store.abort_write("write");bool unconfirmed=false;
                try{client.release_publication(incarnation,task.spec.identity);}catch(const std::exception &){unconfirmed=true;}
                if(!unconfirmed || !std::filesystem::exists(data))throw std::runtime_error("unconfirmed aborted copy released");return 0;
            }
            const auto fingerprint=cspark::fingerprint_local_file(data);
            try{cspark::publish_reserved_s3_file(catalog,"write",data,argv[3],fingerprint,nullptr,recovery/"uploaded.receipt");}
            catch(const std::exception &){if(mode!="worker-reconcile" && mode!="worker-uncertain")throw;}
            client.close_query(incarnation,task.spec.identity.query_id);
            bool pending=false;try{client.release_publication(incarnation,task.spec.identity);}catch(const std::exception &){pending=true;}
            if(!pending || !std::filesystem::exists(data))throw std::runtime_error("prepared publication lost recovery copy");
            if(mode=="worker-reconcile" || mode=="worker-uncertain") {
                const auto puts=client.stats().executions;
                client.reconcile_publication(incarnation,task.spec.identity);client.reconcile_publication(incarnation,task.spec.identity);
                if(store.published_files("write").size()!=1 || store.committed("write") || !std::filesystem::exists(data) || client.stats().executions!=puts)
                    throw std::runtime_error("historical reconciliation executed or committed computation");
                store.abort_write("write");bool aborted=false;
                try{client.reconcile_publication(incarnation,task.spec.identity);}catch(const std::exception &){aborted=true;}
                if(!aborted)throw std::runtime_error("aborted historical publication reconciled");return 0;
            }
            if(mode=="worker-aborted") {
                store.abort_write("write");bool retained=false;
                try{client.release_publication(incarnation,task.spec.identity);}catch(const std::exception &){retained=true;}
                if(!retained || !std::filesystem::exists(data))throw std::runtime_error("present aborted object lost recovery copy");
                const auto fenced=store.fence_orphan_files("write");if(fenced.size()!=1)throw std::runtime_error("publication not fenced");
                cspark::remove_s3_receipt(fenced[0].uri,{static_cast<uint64_t>(fenced[0].bytes),fenced[0].sha256});
                client.release_publication(incarnation,task.spec.identity);client.release_publication(incarnation,task.spec.identity);
            } else if(mode=="worker-restart") {
                bool locked=false;try{cspark::WorkerServer duplicate({"127.0.0.1",0},"127.0.0.1",root/"worker");}catch(const std::exception &){locked=true;}
                if(!locked)throw std::runtime_error("duplicate Worker root admitted");worker.reset();
                worker=make_registered_worker({"127.0.0.1",0},"127.0.0.1",root/"worker");worker->start();
                cspark::NetworkClient restarted(worker->endpoint(),3000);const auto current=worker->incarnation();
                if(current==incarnation)throw std::runtime_error("restart reused incarnation");
                restarted.reconcile_previous_publication(current,incarnation,task.spec.identity);
                store.commit({"write","table","orders",0,std::string(argv[3])+".metadata",cspark::raw_schema()});
                const auto marker=recovery.parent_path().parent_path()/"exclusive-root-v1";
                std::filesystem::rename(marker,marker.string()+".held");bool unproven=false;
                try{restarted.release_previous_publication(current,incarnation,task.spec.identity);}catch(const std::exception &){unproven=true;}
                std::filesystem::rename(marker.string()+".held",marker);
                if(!unproven)throw std::runtime_error("unproven previous session released");
                restarted.release_previous_publication(current,incarnation,task.spec.identity);
                restarted.release_previous_publication(current,incarnation,task.spec.identity);
            } else {
                store.commit({"write","table","orders",0,std::string(argv[3])+".metadata",cspark::raw_schema()});
                bool stale=false;try{client.release_publication("stale",task.spec.identity);}catch(const std::exception &){stale=true;}
                if(!stale)throw std::runtime_error("stale incarnation released publication");
                const auto binary=std::filesystem::absolute(argv[0]).parent_path()/"cspark";
                const auto release_cli=[&](const std::string &stage,bool success) {
                    std::vector<std::string> args{binary.string(),"release-publication",worker->endpoint().str(),incarnation,"publish",stage,"0","0"};
                    std::vector<char *> pointers;for(auto &arg:args)pointers.push_back(arg.data());pointers.push_back(nullptr);
                    pid_t child=-1;if(posix_spawn(&child,binary.c_str(),nullptr,nullptr,pointers.data(),environ))throw std::runtime_error("cannot launch release CLI");
                    int code=0;pid_t waited;do{waited=waitpid(child,&code,0);}while(waited<0 && errno==EINTR);
                    if(waited!=child || !WIFEXITED(code) || (WEXITSTATUS(code)==0)!=success)throw std::runtime_error("unexpected release CLI outcome");
                };
                release_cli("-1",false);release_cli("4294967296",false);
                if(!std::filesystem::exists(data))throw std::runtime_error("invalid CLI removed recovery data");
                release_cli("0",true);release_cli("0",true);
            }
            if(std::filesystem::exists(recovery))throw std::runtime_error("authorized historical copy retained");return 0;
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
