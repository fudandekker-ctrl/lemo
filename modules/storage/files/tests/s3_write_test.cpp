#include "lemo/catalog/catalog.hpp"
#include "lemo/catalog/catalog_client.hpp"
#include "lemo/catalog/catalog_rpc_service.hpp"
#include "lemo/storage/s3_result.hpp"
#include "../../../../tests/schema_fixture.hpp"
// Read the platform declaration before DuckDB defines its internal __restrict macro.
#include <spawn.h>
#include "../../../../tests/remote_result_storage_fixture.hpp"
#include "../../../../tests/native_task_fragment_fixture.hpp"
#include "../../../../tests/catalog_proxy.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/transport/server.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/storage/s3_write.hpp"
#include "lemo/storage/storage.hpp"
#include <cstdlib>
#include <iostream>
#include "lemo/executor/executor.hpp"
#include "lemo/transaction/file_publication.hpp"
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
        if (std::string(argv[1]) == "engine-concurrent") {
            const auto root=std::filesystem::path(argv[2]).parent_path();
            auto instance=std::make_shared<lemo::DuckDBInstance>((root/"concurrent-spill").string(),lemo::ExecutorResources{});
            const auto expected=lemo::fingerprint_local_file(argv[2]);
            std::atomic<bool> stop{false};
            const auto publish=[&] {
                lemo::DuckDBExecutor executor(instance); bool dispatched=false;
                try { lemo::publish_s3_result(executor,argv[2],argv[3],expected,stop,dispatched); return 0; }
                catch (const lemo::S3ObjectExists &) { if(dispatched)throw;return 1; }
            };
            auto first=std::async(std::launch::async,publish),second=std::async(std::launch::async,publish);
            if (first.get()+second.get()!=1) throw std::runtime_error("conditional concurrent publication did not select one winner");
            lemo::DuckDBExecutor reader(instance);lemo::configure_s3(reader);
            // A leaked global If-None-Match:* would turn this ordinary GET into
            // a precondition failure instead of returning the completed object.
            uint64_t bytes=0;
            reader.query("SELECT size::BIGINT FROM read_blob("+lemo::sql_string(argv[3])+")",[&](duckdb_data_chunk chunk) {
                bytes=*static_cast<int64_t *>(duckdb_vector_get_data(duckdb_data_chunk_get_vector(chunk,0)));return true;
            });
            if (bytes!=expected.bytes) throw std::runtime_error("publication settings leaked into shared reader");
            return 0;
        }
        if (std::string(argv[1]) == "engine-publish" || std::string(argv[1]) == "engine-cancel-before") {
            const auto root=std::filesystem::path(argv[2]).parent_path();
            lemo::DuckDBExecutor executor((root/"engine-spill").string());
            bool dispatched=false;
            std::atomic<bool> stop{std::string(argv[1])=="engine-cancel-before"};
            try {
                const auto expected=lemo::fingerprint_local_file(argv[2]);
                const auto receipt=lemo::publish_s3_result(executor,argv[2],argv[3],expected,stop,dispatched);
                if(receipt.bytes!=expected.bytes || receipt.sha256!=expected.sha256 || !dispatched)
                    throw std::runtime_error("engine receipt differs");
            } catch (const lemo::S3ObjectExists &) { if(dispatched)throw; return 2; }
            catch (const lemo::PublicationUncertain &) { if(!dispatched)throw; return 3; }
            catch (const lemo::Cancelled &) { if(dispatched)throw; return 5; }
            return 0;
        }
        if(std::string(argv[1])=="query-result") {
            lemo::test::remote_result_storage_contract(std::filesystem::path(argv[2])/"rows");
            lemo::test::remote_result_storage_contract(std::filesystem::path(argv[2])/"empty",true);
            lemo::test::remote_result_storage_contract(std::filesystem::path(argv[2])/"cancel",false,true);return 0;
        }

        if (std::string(argv[1]).rfind("reserved-", 0) == 0) {
            const std::string mode = argv[1];
            const auto root = std::filesystem::absolute(argv[2]).parent_path() / mode;
            std::filesystem::create_directory(root);
            lemo::CatalogStore store(root / "catalog.sqlite");
            bool lose_record = mode == "reserved-reconcile";
            lemo::NetworkServer upstream({"127.0.0.1",0},"127.0.0.1",root/"catalog-upstream");
            lemo::CatalogRpcService catalog_service(upstream,store);upstream.start();
            lemo::NetworkServer server({"127.0.0.1",0},"127.0.0.1",root/"server");
            lemo::CatalogFaultProxy proxy(server,upstream.endpoint(),[&](const std::string &method,bool after) {
                if(method!="RecordPublishedFile")return;
                if(lose_record && !after){lose_record=false;throw std::runtime_error("lost before recording");}
                if(mode=="reserved-ack-lost" && after)throw std::runtime_error("invalid acknowledgement response");
            });
            server.start(); lemo::CatalogClient catalog(server.endpoint());
            catalog.begin_write({"write", "table", "orders", 0, std::string(argv[3]) + ".metadata", lemo::raw_schema()});
            if (mode != "reserved-missing") catalog.reserve_files("write", {argv[3]});
            if (mode == "reserved-aborted") catalog.abort_write("write");
            auto expected = lemo::fingerprint_local_file(argv[2]);
            if (mode == "reserved-changed") expected.sha256 = std::string(64, '0');
            try {
                const auto receipt = lemo::publish_reserved_s3_file(catalog, "write", argv[2], argv[3], expected, nullptr,
                    (mode == "reserved-reconcile" || mode == "reserved-uncertain" || mode == "reserved-foreign-evidence") ? root / "uploaded.receipt" : std::filesystem::path{});
                const auto records = catalog.published_files("write");
                if (records.size() != 1 || records[0].uri != receipt.uri || records[0].bytes != receipt.bytes ||
                    records[0].sha256 != expected.sha256 || catalog.write_state("write") != lemo::WriteState::Prepared || catalog.committed("write"))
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
                        try { lemo::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt); } catch (...) { refused = true; }
                        if (!refused || !catalog.published_files("write").empty()) throw std::runtime_error("foreign same-content object adopted");
                        throw;
                    }
                    std::ifstream original_file(intent);
                    const std::string original((std::istreambuf_iterator<char>(original_file)), {});
                    auto changed = original; changed[changed.size() - 2] = changed[changed.size() - 2] == 'a' ? 'b' : 'a';
                    std::filesystem::permissions(intent, std::filesystem::perms::owner_write, std::filesystem::perm_options::add);
                    { std::ofstream out(intent); out << changed; }
                    bool refused = false;
                    try { lemo::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt); } catch (...) { refused = true; }
                    if (!refused || !catalog.published_files("write").empty()) throw std::runtime_error("mismatched publication token adopted");
                    { std::ofstream out(intent); out << original; }
                    lemo::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt);
                    lemo::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt);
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
                    try { lemo::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt); } catch (...) { missing = true; }
                    if (!missing || !catalog.published_files("write").empty()) throw std::runtime_error("reconciled without PUT evidence");
                    std::filesystem::rename(root / "saved.receipt", receipt);
                    std::filesystem::rename(root / "saved.intent", root / "uploaded.receipt.intent");
                    lemo::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt);
                    lemo::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt);
                    const auto restored = catalog.published_files("write");
                    if (restored.size() != 1 || restored.front().sha256 != expected.sha256 || catalog.committed("write"))
                        throw std::runtime_error("publication reconciliation changed transaction");
                    catalog.abort_write("write");
                    bool aborted = false;
                    try { lemo::reconcile_reserved_s3_file(catalog, "write", argv[2], argv[3], receipt); } catch (...) { aborted = true; }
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
        if (std::string(argv[1]) == "reclaim-request") {
            const auto root = std::filesystem::path(argv[2]).parent_path() / "request-reclaim";
            std::filesystem::create_directories(root);
            lemo::CatalogStore store(root / "catalog.sqlite");
            const lemo::CatalogCommit base{"committed", "reclaim-table", "reclaim_orders", 0,
                                            std::string(argv[3]) + ".head", lemo::raw_schema()};
            store.commit(base);
            store.backfill_references(base.table_id, 1, base.metadata_uri, {base.metadata_uri});
            lemo::NetworkServer server({"127.0.0.1",0}, "127.0.0.1", root / "server");
            lemo::CatalogRpcService service(server, store); server.start();
            lemo::CatalogClient catalog(server.endpoint());
            const auto rejects = [&](const std::string &id) {
                bool rejected = false;
                try { lemo::reclaim_s3_request(catalog, id); } catch (const std::exception &) { rejected = true; }
                if (!rejected) throw std::runtime_error("unsafe request reclaim accepted");
            };
            rejects("unknown"); rejects(base.request_id);
            if (catalog.write_state("unknown") || catalog.write_state(base.request_id) != lemo::WriteState::Committed)
                throw std::runtime_error("reclaim changed unknown/committed request");
            auto mixed = base; mixed.request_id = "mixed"; mixed.expected_revision = 1;
            mixed.metadata_uri = std::string(argv[3]) + ".mixed-metadata";
            catalog.begin_write(mixed); catalog.reserve_files(mixed.request_id, {std::filesystem::absolute(argv[2]).string()});
            rejects(mixed.request_id);
            if (catalog.write_state(mixed.request_id) != lemo::WriteState::Prepared)
                throw std::runtime_error("mixed backend request aborted before validation");
            auto write = base; write.request_id = "reclaim"; write.expected_revision = 1;
            write.metadata_uri = std::string(argv[3]) + ".metadata";
            catalog.begin_write(write);
            const std::vector<std::string> owned{argv[3], std::string(argv[3]) + ".unconfirmed"};
            catalog.reserve_files(write.request_id, owned);
            const auto receipt = lemo::fingerprint_local_file(argv[2]);
            catalog.record_published_file(write.request_id, {argv[3], static_cast<int64_t>(receipt.bytes), receipt.sha256});
            const auto result = lemo::reclaim_s3_request(catalog, write.request_id);
            if (result.removed != 1 || result.already_absent != 0 || result.retained_reservations != 1 ||
                catalog.write_state(write.request_id) != lemo::WriteState::Aborted ||
                catalog.owned_files(write.request_id) != owned || catalog.published_files(write.request_id).size() != 1)
                throw std::runtime_error("request reclaim lost acknowledgement or reservation accounting");
            const auto replay = lemo::reclaim_s3_request(catalog, write.request_id);
            if (replay.removed != 0 || replay.already_absent != 1 || replay.retained_reservations != 1)
                throw std::runtime_error("request reclaim replay differs");
            return 0;
        }
        if (std::string(argv[1]) == "cancel-before") {
            const std::atomic<bool> stop{true};
            bool dispatched=true;
            try {lemo::publish_s3_file(argv[2], argv[3], &stop,{},&dispatched);}
            catch(const lemo::Cancelled &) {
                if(dispatched)throw std::runtime_error("pre-cancelled PUT marked as dispatched");
                throw;
            }
            throw std::runtime_error("pre-cancelled PUT was accepted");
        } else if (std::string(argv[1]) == "cancel-publish") {
            std::atomic<bool> stop{false};
            auto pending = std::async(std::launch::async, [&] { return lemo::publish_s3_file(argv[2], argv[3], &stop); });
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
            const auto result = lemo::publish_s3_file(argv[2], argv[3]);
            std::cout << result.bytes << ' ' << result.sha256 << '\n';
        } else if (std::string(argv[1]) == "verify") {
            const auto expected = lemo::fingerprint_local_file(argv[2]);
            const bool receipt = lemo::verify_s3_receipt(argv[3], expected);
            const bool local = lemo::verify_s3_file(argv[2], argv[3]);
            if (receipt != local) throw std::runtime_error("receipt and local comparison disagree");
            return receipt ? 0 : 4;
        } else if (std::string(argv[1]) == "absent") {
            return lemo::s3_object_absent(argv[3]) ? 0 : 4;
        } else if (std::string(argv[1]) == "remove-receipt") {
            const auto expected = lemo::fingerprint_local_file(argv[2]);
            // Remove the supplied local copy before exercising the receipt API.
            std::filesystem::remove(argv[2]);
            const auto result = lemo::remove_s3_receipt(argv[3], expected);
            std::cout << (result == lemo::S3Removal::Removed ? "removed" : "absent") << '\n';
        } else if (std::string(argv[1]) == "remove") {
            const auto result = lemo::remove_s3_file(argv[2], argv[3], lemo::fingerprint_local_file(argv[2]));
            std::cout << (result == lemo::S3Removal::Removed ? "removed" : "absent") << '\n';
        } else throw std::runtime_error("invalid operation");
        return 0;
    } catch (const lemo::Cancelled &error) { std::cerr << error.what() << '\n'; return 5;
    } catch (const lemo::S3ObjectExists &error) { std::cerr << error.what() << '\n'; return 2;
    } catch (const lemo::PublicationUncertain &error) { std::cerr << error.what() << '\n'; return 3;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
