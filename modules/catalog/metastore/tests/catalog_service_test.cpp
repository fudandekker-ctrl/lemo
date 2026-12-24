#include "lemo/common/wire_namespace.hpp"
#include "../../../../tests/schema_fixture.hpp"
#include "obsolete_receipt_fixture.hpp"
#include "../../../../tests/catalog_proxy.hpp"
#include "lemo/transport/server.hpp"
#include <atomic>
#include <fcntl.h>
#include <iterator>
#include <map>
#include "lemo/transport/grpc.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/generic/generic_stub.h>
#include "lemo/worker/client.hpp"
#include "lemo/catalog/catalog.hpp"
#include "lemo/catalog/catalog_client.hpp"
#include "lemo/catalog/catalog_rpc_service.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/catalog/metadata_model.hpp"
#include <sstream>
#include <sys/stat.h>
#include <chrono>
#include <csignal>
#include <fstream>
#include <iostream>
#include <spawn.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
extern char **environ;
using namespace lemo;
namespace fs = std::filesystem;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
struct Service {
    pid_t pid = -1;
    Endpoint endpoint;
    ~Service() { stop(); }
    void stop() { if (pid > 0) { kill(pid, SIGKILL); while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {} pid = -1; } }
    void start(const std::string &executable, const fs::path &root, const fs::path &db) {
        fs::create_directories(root);
        std::vector<std::string> args{executable, "catalog-serve", "127.0.0.1:0", db.string(), root.string()};
        std::vector<char *> argv; for (auto &arg : args) argv.push_back(arg.data()); argv.push_back(nullptr);
        check(posix_spawn(&pid, executable.c_str(), nullptr, nullptr, argv.data(), environ) == 0, "cannot spawn catalog");
        for (int i = 0; i < 200; ++i) {
            if (fs::exists(root / "endpoint")) {
                std::ifstream in(root / "endpoint"); std::string address; in >> address;
                endpoint = Endpoint::parse(address); NetworkClient(endpoint).health(); return;
            }
            int status = 0;
            if (waitpid(pid, &status, WNOHANG) == pid) { pid = -1; throw std::runtime_error("catalog exited during startup"); }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        throw std::runtime_error("catalog startup timeout");
    }
};
// Use the original method paths and valid request bytes without retaining
// generated methods or a production compatibility handler.
template<class Request>
void reject_retired_rpc(const Endpoint &endpoint, const char *method, const Request &request) {
    grpc::GenericStub stub(transport_detail::channel_for(endpoint));
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    const auto encoded = request.SerializeAsString();
    const grpc::Slice slice(encoded.data(), encoded.size());
    grpc::ByteBuffer input(&slice, 1), output;
    grpc::CompletionQueue queue;
    auto call = stub.PrepareUnaryCall(&context, method, input, &queue);
    call->StartCall();
    grpc::Status status;
    int completion;
    call->Finish(&output, &status, &completion);
    void *tag = nullptr; bool ok = false;
    const bool received = queue.Next(&tag, &ok);
    const bool finished = received && ok && tag == &completion;
    queue.Shutdown();
    while (queue.Next(&tag, &ok)) {}
    check(finished && status.error_code() == grpc::StatusCode::UNIMPLEMENTED,
          "retired Catalog RPC did not return UNIMPLEMENTED");
}
void reject_retired_queries(const Endpoint &endpoint, const CatalogCommit &write) {
    wire::CatalogId request;
    request.set_request_id(write.request_id);
    reject_retired_rpc(endpoint, "/lemo.wire.Catalog/References", request);
    wire::CatalogRevisionRequest snapshot;
    snapshot.set_table_id(write.table_id);
    snapshot.set_revision(1);
    reject_retired_rpc(endpoint, "/lemo.wire.Catalog/SnapshotReferences", snapshot);
}
void reject_retired_recovery_cli(const std::string &executable, const fs::path &root) {
    const auto files = root / "protected";
    fs::create_directories(files / "nested");
    for (const auto &name : {"operation.txt", "operation.intent", "generation.receipt", "manifest.receipt",
                             "list.receipt", "manifest.avro", "list.avro", "metadata.candidate.json",
                             "data.parquet", "nested/retained.txt"}) {
        std::ofstream out(files / name, std::ios::binary); out << "retained historical evidence: " << name;
    }
    const auto snapshot = [&] {
        std::map<std::string, std::string> values;
        for (const auto &entry : fs::recursive_directory_iterator(files)) {
            const auto name = fs::relative(entry.path(), files).string();
            if (entry.is_directory()) values.emplace(name + "/", "directory");
            else {
                std::ifstream in(entry.path(), std::ios::binary);
                values.emplace(name, std::string(std::istreambuf_iterator<char>(in), {}));
            }
        }
        return values;
    };
    const auto before = snapshot();
    CatalogStore store(root / "catalog.sqlite");
    const CatalogCommit request{"retired-request", "retired-table", "retired", 0,
                                "s3://retained/metadata", raw_schema()};
    store.begin_write(request);
    NetworkServer upstream({"127.0.0.1", 0}, "127.0.0.1", root / "upstream");
    CatalogRpcService service(upstream, store); upstream.start();
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / "proxy");
    std::atomic<unsigned> calls{0};
    CatalogFaultProxy proxy(server, upstream.endpoint(), [&](const std::string &, bool after) {
        if (!after) ++calls;
    });
    server.start();
    for (const auto &command : {"resume-write", "reclaim-local", "reclaim-s3"}) {
        for (int variant = 0; variant < 4; ++variant) {
            std::vector<std::string> args{executable, command};
            if (variant != 1) {
                args.push_back(variant == 3 ? "invalid-catalog-endpoint" : server.endpoint().str());
                if (std::string(command) != "resume-write") args.push_back(request.request_id);
                args.push_back(files.string());
                if (std::string(command) == "resume-write") args.push_back((files / "extensions").string());
                if (std::string(command) == "reclaim-s3") args.push_back("s3://retained/old-write");
                if (variant == 2) args.push_back("extra");
            }
            std::vector<char *> argv; for (auto &arg : args) argv.push_back(arg.data()); argv.push_back(nullptr);
            const auto output = root / "rejected.log";
            posix_spawn_file_actions_t actions; posix_spawn_file_actions_init(&actions);
            posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, output.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
            posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, STDERR_FILENO);
            pid_t child = -1;
            const auto error = posix_spawn(&child, executable.c_str(), &actions, nullptr, argv.data(), environ);
            posix_spawn_file_actions_destroy(&actions);
            check(error == 0, "cannot spawn retired command");
            int status = 0;
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
            while (waitpid(child, &status, WNOHANG) != child) {
                if (std::chrono::steady_clock::now() >= deadline) {
                    kill(child, SIGKILL); while (waitpid(child, &status, 0) < 0 && errno == EINTR) {}
                    throw std::runtime_error("retired command did not reject promptly");
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
            std::ifstream in(output);
            const std::string message(std::istreambuf_iterator<char>(in), {});
            check(WIFEXITED(status) && WEXITSTATUS(status) != 0 &&
                  message.find("retired Iceberg recovery command") != message.npos,
                  "old recovery command was not explicitly rejected");
            check(calls == 0, "retired command contacted Catalog");
            check(snapshot() == before, "retired command changed historical files");
        }
    }
    check(store.write_state(request.request_id) == WriteState::Prepared && !store.committed(request.request_id) &&
          store.owned_files(request.request_id).empty(), "retired commands changed Catalog state");
}
// Observe every write RPC reachable from either recovery or metadata-rpc.
class MetadataCliPeer final : public wire::Metadata::Service {
public:
    std::atomic<unsigned> calls{0};
    std::string last;
    grpc::Status record(const char *method) { last = method; ++calls; return grpc::Status::OK; }
    grpc::Status BeginWrite(grpc::ServerContext *, const wire::MetadataWrite *, wire::Empty *) override { return record("begin"); }
    grpc::Status SealWrite(grpc::ServerContext *, const wire::MetadataSealRequest *, wire::Empty *) override { return record("seal"); }
    grpc::Status CommitWrite(grpc::ServerContext *, const wire::MetadataWrite *request, wire::MetadataRead *reply) override {
        *reply->mutable_table() = request->table(); reply->set_table_id(request->table_id());
        reply->set_metadata(request->base_metadata()); reply->set_schema_id(request->schema_id());
        *reply->mutable_schema() = request->schema(); return record("commit");
    }
    grpc::Status WriteStatus(grpc::ServerContext *, const wire::MetadataWrite *, wire::Ack *reply) override {
        reply->set_state("preparing"); return record("status");
    }
    grpc::Status AbortWrite(grpc::ServerContext *, const wire::MetadataWrite *, wire::Ack *reply) override {
        reply->set_state("aborted"); return record("abort");
    }
    grpc::Status ReclaimWrite(grpc::ServerContext *, const wire::MetadataWrite *, wire::Ack *) override { return record("reclaim"); }
};
std::pair<int, std::string> metadata_cli(const std::vector<std::string> &arguments, const fs::path &output) {
    auto args = arguments;
    std::vector<char *> argv; for (auto &arg : args) argv.push_back(arg.data()); argv.push_back(nullptr);
    posix_spawn_file_actions_t actions; posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, output.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0600);
    posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, STDERR_FILENO);
    pid_t child = -1;
    const auto error = posix_spawn(&child, args[0].c_str(), &actions, nullptr, argv.data(), environ);
    posix_spawn_file_actions_destroy(&actions);
    check(error == 0, "cannot spawn metadata CLI");
    int status = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (waitpid(child, &status, WNOHANG) != child) {
        if (std::chrono::steady_clock::now() >= deadline) {
            kill(child, SIGKILL); while (waitpid(child, &status, 0) < 0 && errno == EINTR) {}
            throw std::runtime_error("metadata CLI did not finish promptly");
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    std::ifstream in(output);
    return {WIFEXITED(status) ? WEXITSTATUS(status) : -1, std::string(std::istreambuf_iterator<char>(in), {})};
}
void metadata_cli_retirement(const std::string &executable, const fs::path &root) {
    fs::create_directories(root);
    MetadataCliPeer peer;
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / "server");
    server.add_service(&peer); server.start();
    MetadataWrite write{{"local", "default", "orders"}, "original-operation", "original-query",
                        "original-table", "/retained/metadata.json", false, 0, raw_schema()};
    std::ostringstream encoded_write, encoded_files;
    metadata_write(encoded_write, write); metadata_files(encoded_files, {});
    const auto job = root / "protected"; fs::create_directories(job);
    const std::map<std::string, std::string> evidence{{"metadata-write.txt", encoded_write.str()},
        {"metadata-selected.txt", encoded_files.str()}, {"data.parquet", "retained bytes"}};
    for (const auto &entry : evidence) { std::ofstream out(job / entry.first); out << entry.second; }
    const auto output = root / "cli.log";
    const auto rejected = [&](const std::vector<std::string> &args) {
        const auto result = metadata_cli(args, output);
        check(result.first > 0 && result.second.find("retired file-based metadata recovery command") != std::string::npos,
              "file-based metadata recovery did not explicitly reject");
        check(peer.calls == 0, "retired metadata CLI sent a transaction RPC");
    };
    for (const auto &command : {"metadata-resume", "metadata-abort", "metadata-reclaim"}) {
        rejected({executable, command, server.endpoint().str(), job.string()});
        rejected({executable, command});
        rejected({executable, command, server.endpoint().str()});
        rejected({executable, command, server.endpoint().str(), job.string(), "extra"});
        rejected({executable, command, "invalid-endpoint", job.string()});
    }
    size_t count = 0;
    for (const auto &entry : fs::directory_iterator(job)) {
        ++count; std::ifstream in(entry.path(), std::ios::binary);
        check(evidence.at(entry.path().filename().string()) == std::string(std::istreambuf_iterator<char>(in), {}),
              "retired metadata CLI changed historical evidence");
    }
    check(count == evidence.size(), "retired metadata CLI changed historical file set");
    // Opening either FIFO for reading would block: refusal must precede file parsing.
    const auto poison = root / "unreadable-job"; fs::create_directories(poison);
    for (const auto &name : {"metadata-write.txt", "metadata-selected.txt"})
        check(mkfifo((poison / name).c_str(), 0600) == 0, "cannot create file-read trap");
    for (const auto &command : {"metadata-resume", "metadata-abort", "metadata-reclaim"})
        rejected({executable, command, server.endpoint().str(), poison.string()});
    // The same executable must still parse the local command and invoke the typed RPC.
    unsigned expected = 0;
    for (const auto &verb : {"begin", "seal", "status", "commit", "abort", "reclaim"}) {
        auto command = std::string(verb) + " " + encoded_write.str();
        if (std::string(verb) == "seal") command += encoded_files.str();
        const auto result = metadata_cli({executable, "metadata-rpc", server.endpoint().str(), command}, output);
        check(result.first == 0 && peer.calls == ++expected && peer.last == verb,
              "metadata-rpc typed transaction dispatch changed");
    }
}
int main(int argc, char **argv) {
    const auto root = fs::temp_directory_path() / ("lemo-catalog-service-" + std::to_string(getpid()));
    try {
        check(argc == 2, "missing executable"); fs::create_directories(root);
        reject_retired_recovery_cli(argv[1], root / "retired-cli");
        metadata_cli_retirement(argv[1], root / "retired-metadata-cli");
        CatalogCommit legacy{"legacy-receipt", "legacy-receipt-table", "legacy_receipts", 0, "s3://bucket/legacy-receipt", raw_schema()};
        {
            CatalogStore seed(root / "catalog.sqlite"); seed.begin_write(legacy);
            seed.reserve_files(legacy.request_id, {legacy.metadata_uri});
            test::seed_obsolete_receipt(root / "catalog.sqlite", {legacy.metadata_uri, 17});
        }
        Service service; service.start(argv[1], root / "first", root / "catalog.sqlite");
        CatalogClient client(service.endpoint);
        const auto reject_obsolete_receipt = [&](CatalogClient &peer) {
            for (const auto &action : std::vector<std::function<void()>>{
                    [&]{peer.published_files(legacy.request_id);},
                    [&]{peer.record_published_file(legacy.request_id,{legacy.metadata_uri,17});},
                    [&]{peer.record_published_file(legacy.request_id,{legacy.metadata_uri,17,std::string(64,'a')});}}) {
                bool rejected=false;
                try {action();}catch(const std::exception &error){rejected=std::string(error.what()).find("SHA-256")!=std::string::npos;}
                check(rejected,"RPC accepted or upgraded an obsolete receipt");
                check(test::receipt_fixture_scalar(root/"catalog.sqlite","SELECT bytes || ':' || length(sha256) FROM published_files WHERE uri='s3://bucket/legacy-receipt'")=="17:0",
                    "RPC rejection changed obsolete receipt");
            }
        };
        reject_obsolete_receipt(client);

        CatalogCommit request{"request-1", "stable-table", "orders", 0, "s3://bucket/metadata/1.json", raw_schema()};
        check(client.commit(request).revision == 1, "remote create failed");
        auto typed = request; typed.name = "typed_dates"; typed.table_id += "-typed"; typed.request_id += "-typed";
        typed.metadata_uri += ".typed";
        typed.schema = {{1,"day",{LogicalTypeId::Date}},{2,"number",{LogicalTypeId::Integer}}};
        check(client.commit(typed).schema == typed.schema && client.load(typed.name).schema == typed.schema,
              "DATE/INTEGER catalog transport lost schema");
        for(auto kind:{LogicalTypeId::TinyInt,LogicalTypeId::UTinyInt,LogicalTypeId::USmallInt,LogicalTypeId::UInteger,LogicalTypeId::UBigInt}){
            auto integer=request;integer.name=type_sql({kind});integer.table_id+="-"+integer.name;integer.request_id+="-"+integer.name;
            integer.metadata_uri+="."+integer.name;integer.schema={{1,"value",{kind},true}};
            check(client.commit(integer).schema==integer.schema && client.load(integer.name).schema==integer.schema,"integer catalog transport lost schema");
            client.backfill_references(integer.table_id,1,integer.metadata_uri,{integer.metadata_uri});
        }
        client.backfill_references(typed.table_id, 1, typed.metadata_uri, {typed.metadata_uri});

        check(client.commit(request).revision == 1, "remote replay not idempotent");
        auto changed = request; changed.request_id = "request-conflict";
        bool rejected = false;
        try { client.commit(changed); } catch (const CatalogConflict &) { rejected = true; }
        check(rejected, "remote conflict lost type");
        check(!client.committed(changed.request_id), "conflict published commit record");
        changed.expected_revision = 1; changed.metadata_uri = "s3://bucket/metadata/2.json";
        check(client.commit(changed).revision == 2, "remote update failed");
        check(client.load("orders", 1).metadata_uri == request.metadata_uri, "remote pinned revision changed");
        auto pending = changed; pending.request_id = "pending-write"; pending.expected_revision = 2;
        pending.metadata_uri = "s3://bucket/metadata/pending.json";
        check(client.begin_write(pending) == WriteState::Prepared, "remote prepare failed");
        client.reserve_files(pending.request_id, {pending.metadata_uri, pending.metadata_uri + ".data"});
        check(client.owned_files(pending.request_id)==std::vector<std::string>{pending.metadata_uri,pending.metadata_uri+".data"}, "remote ownership lost");
        client.record_published_file(pending.request_id, {pending.metadata_uri, 123, std::string(64, 'a')});
        client.record_published_file(pending.request_id, {pending.metadata_uri, 123, std::string(64, 'a')});
        auto receipts = client.published_files(pending.request_id);
        check(receipts.size() == 1 && receipts[0].uri == pending.metadata_uri && receipts[0].bytes == 123 && receipts[0].sha256 == std::string(64, 'a'),
              "remote publication receipt missing");
        for (const auto &bad : std::vector<PublishedFile>{{pending.metadata_uri, 123, std::string(64, 'b')}, {pending.metadata_uri, 124, std::string(64, 'a')}, {pending.metadata_uri + ".unreserved", 0, std::string(64, 'a')}}) {
            rejected = false;
            try { client.record_published_file(pending.request_id, bad); } catch (const CatalogConflict &) { rejected = true; }
            check(rejected, "changed or unowned publication accepted");
        }
        rejected=false;
        try {client.record_published_file(pending.request_id, {pending.metadata_uri+".data",99});}
        catch(const std::exception &error) {rejected=std::string(error.what()).find("SHA-256")!=std::string::npos;}
        check(rejected && client.published_files(pending.request_id).size()==1,"RPC accepted a new empty-digest receipt");
        check(!client.reference_index(pending.request_id), "remote fresh write already sealed");
        client.seal_references(pending.request_id, {pending.metadata_uri, request.metadata_uri});
        client.seal_references(pending.request_id, {request.metadata_uri, pending.metadata_uri});
        const std::vector<std::string> pending_roots{request.metadata_uri, pending.metadata_uri};
        const auto pending_index = client.reference_index(pending.request_id);
        check(pending_index && pending_index->roots == pending_roots && pending_index->groups.empty(),
              "remote seal lost reference index");
        check(!client.snapshot_reference_index(request.table_id, 1), "legacy snapshot falsely indexed");
        rejected = false;
        try { client.backfill_references(request.table_id, 1, request.metadata_uri, {request.metadata_uri, pending.metadata_uri}); }
        catch (const CatalogConflict &) { rejected = true; }
        check(rejected && !client.snapshot_reference_index(request.table_id, 1), "failed backfill left partial index");
        const std::string legacy_data = "s3://bucket/legacy-data.parquet";
        client.backfill_references(request.table_id, 1, request.metadata_uri, {request.metadata_uri, legacy_data});
        client.backfill_references(request.table_id, 1, request.metadata_uri, {legacy_data, request.metadata_uri});
        check(client.load("orders").revision == 2, "backfill moved table head");
        rejected = false;
        try { client.backfill_references(request.table_id, 1, request.metadata_uri, {request.metadata_uri}); }
        catch (const CatalogConflict &) { rejected = true; }
        check(rejected, "backfill changed sealed history");
        rejected = false;
        try { client.backfill_references(request.table_id, 1, pending.metadata_uri, {pending.metadata_uri}); }
        catch (const CatalogConflict &) { rejected = true; }
        check(rejected, "backfill accepted wrong metadata");
        rejected = false;
        try { client.reserve_files(pending.request_id, {legacy_data}); }
        catch (const CatalogConflict &) { rejected = true; }
        check(rejected, "historical reference was reclaimed");
        auto aborted = pending; aborted.request_id = "aborted-write"; aborted.metadata_uri += ".aborted";
        check(client.begin_write(aborted) == WriteState::Prepared && client.abort_write(aborted.request_id) == WriteState::Aborted,
              "remote abort failed");
        check(client.write_state(aborted.request_id) == WriteState::Aborted && !client.write_state("unknown"),
              "remote state response incorrect");
        auto mismatched = pending; mismatched.metadata_uri += ".changed";
        rejected = false;
        try { client.begin_write(mismatched); } catch (const CatalogConflict &) { rejected = true; }
        check(rejected, "remote prepare payload conflict lost type");
        // New RPCs must preserve immutable descriptors and bounded non-flattened indexes.
        const PublishedFile remote_group{pending.metadata_uri, 123, std::string(64, 'a')};
        client.register_reference_group(pending.request_id, remote_group, {request.metadata_uri});
        check(client.reference_group_registered(pending.table_id, remote_group), "remote group lookup failed");
        check(client.reference_index(pending.request_id)->groups.empty(), "legacy pending seal changed representation");
        check(client.snapshot_reference_index(request.table_id, 1)->groups.empty(), "old snapshot index not readable");
        CatalogCommit group_write{"remote-group-index", "group-table", "group-orders", 0,
                                  "s3://bucket/remote-group-root", raw_schema()};
        const PublishedFile group_object{"s3://bucket/remote-manifest", 30, std::string(64, 'b')};
        const std::string group_leaf = "s3://bucket/remote-group-data";
        client.begin_write(group_write); client.reserve_files(group_write.request_id, {group_write.metadata_uri, group_object.uri, group_leaf});
        client.record_published_file(group_write.request_id, {group_write.metadata_uri, 20, std::string(64, 'c')});
        client.record_published_file(group_write.request_id, group_object);
        client.record_published_file(group_write.request_id, {group_leaf, 40, std::string(64, 'd')});
        client.register_reference_group(group_write.request_id, group_object, {group_leaf});
        client.register_reference_group(group_write.request_id, group_object, {group_leaf});
        client.seal_reference_groups(group_write.request_id, {group_write.metadata_uri}, {group_object});
        client.seal_reference_groups(group_write.request_id, {group_write.metadata_uri}, {group_object});
        const auto group_index = client.reference_index(group_write.request_id);
        check(group_index && group_index->roots == std::vector<std::string>({group_write.metadata_uri, group_object.uri}) &&
              group_index->groups.size() == 1 && group_index->groups[0].uri == group_object.uri &&
              group_index->groups[0].bytes == group_object.bytes && group_index->groups[0].sha256 == group_object.sha256 &&
              client.commit(group_write).revision == 1, "remote hierarchical publication failed");
        reject_retired_queries(service.endpoint, group_write);
        const auto after_rejection = client.snapshot_reference_index(group_write.table_id, 1);
        check(after_rejection && after_rejection->roots == group_index->roots &&
              after_rejection->groups.size() == 1 &&
              after_rejection->groups[0].uri == group_object.uri &&
              after_rejection->groups[0].bytes == group_object.bytes &&
              after_rejection->groups[0].sha256 == group_object.sha256 &&
              client.committed(group_write.request_id)->revision == 1 && client.load(group_write.name).revision == 1,
              "retired RPC changed references, commit receipt or table head");
        for (const auto revision : {-1,-100}) {
            bool rejected=false;
            try {client.load("orders",revision);}catch(const RpcStatusError &error){rejected=error.status.error_code()==grpc::StatusCode::INVALID_ARGUMENT && std::string(error.what())=="catalog: snapshot not found";}
            check(rejected,"negative typed catalog revision accepted");
        }
        {
            wire::CatalogCommit invalid;invalid.set_request_id("malformed");
            bool rejected=false;
            try {(void)lemo::invoke_rpc<wire::CatalogState,wire::Catalog::Stub>(service.endpoint,1000,invalid,&wire::Catalog::Stub::BeginWrite);}
            catch(const RpcStatusError &error){rejected=error.status.error_code()==grpc::StatusCode::INVALID_ARGUMENT && std::string(error.what())=="catalog: invalid string";}
            check(rejected,"missing typed catalog identity/schema accepted");
        }
        service.stop();
        service.start(argv[1], root / "restarted", root / "catalog.sqlite");
        CatalogClient restarted(service.endpoint);
        reject_obsolete_receipt(restarted);
        restarted.abort_write(legacy.request_id);
        reject_obsolete_receipt(restarted);
        restarted.record_published_file(pending.request_id,receipts[0]);
        const auto replayed=restarted.published_files(pending.request_id);
        check(replayed.size()==receipts.size() && replayed[0].uri==receipts[0].uri && replayed[0].bytes==receipts[0].bytes &&
            replayed[0].sha256==receipts[0].sha256,"restart lost valid publication receipt");

        for(auto kind:{LogicalTypeId::TinyInt,LogicalTypeId::UTinyInt,LogicalTypeId::USmallInt,LogicalTypeId::UInteger,LogicalTypeId::UBigInt})
            check(restarted.load(type_sql({kind})).schema==LogicalSchema{{1,"value",{kind},true}},"integer catalog restart lost schema");
        check(restarted.snapshot_reference_index(group_write.table_id, 1)->groups.size() == 1 &&
              restarted.reference_group_registered(group_write.table_id, group_object) &&
              restarted.commit(group_write).revision == 1, "restart lost hierarchical RPC commit");
        check(restarted.committed(changed.request_id)->revision == 2, "restart lost commit outcome");
        check(restarted.commit(request).revision == 1 && restarted.load("orders").revision == 2,
              "old replay changed current pointer after restart");
        check(restarted.write_state(pending.request_id) == WriteState::Prepared &&
              restarted.write_state(aborted.request_id) == WriteState::Aborted, "restart lost write state");
        rejected = false;
        try { restarted.commit(aborted); } catch (const CatalogConflict &) { rejected = true; }
        check(rejected, "late remote commit crossed durable abort fence");
        check(restarted.owned_files(pending.request_id) == std::vector<std::string>({pending.metadata_uri, pending.metadata_uri + ".data"}),
              "restart lost remote ownership");
        const auto restarted_index = restarted.reference_index(pending.request_id);
        check(restarted_index && restarted_index->roots == pending_roots && restarted_index->groups.empty(),
              "restart lost sealed reference index");
        receipts = restarted.published_files(pending.request_id);
        check(receipts.size() == 1 && receipts[0].uri == pending.metadata_uri && receipts[0].bytes == 123 && receipts[0].sha256 == std::string(64, 'a'),
              "restart lost publication receipt");
        check(restarted.commit(pending).revision == 3, "prepared commit failed after restart");
        const auto historical_index = restarted.snapshot_reference_index(request.table_id, 1);
        check(historical_index && historical_index->roots == std::vector<std::string>({legacy_data, request.metadata_uri}) &&
              historical_index->groups.empty(), "restart lost historical backfill");
        reject_retired_queries(service.endpoint, group_write);
        const auto snapshot_index = restarted.snapshot_reference_index(pending.table_id, 3);
        check(snapshot_index && snapshot_index->roots == pending_roots && snapshot_index->groups.empty(),
              "commit did not atomically index snapshot references");
        check(restarted.write_state(pending.request_id) == WriteState::Committed &&
              restarted.abort_write(pending.request_id) == WriteState::Committed, "committed state could be aborted");
        check(restarted.commit(pending).revision == 3 && restarted.load("orders").revision == 3,
              "remote intent replay advanced pointer");
        restarted.seal_references(pending.request_id, {pending.metadata_uri, request.metadata_uri});
        rejected = false;
        try { restarted.seal_references(pending.request_id, {pending.metadata_uri}); }
        catch (const CatalogConflict &) { rejected = true; }
        check(rejected, "committed reference set was mutable");
        restarted.record_published_file(pending.request_id, {pending.metadata_uri, 123, std::string(64, 'a')});
        rejected = false;
        try { restarted.record_published_file(pending.request_id, {pending.metadata_uri + ".data", 99, std::string(64,'a')}); }
        catch (const CatalogConflict &) { rejected = true; }
        check(rejected && restarted.published_files(pending.request_id).size() == 1,
              "terminated write gained new publication receipt");
        restarted.reserve_files(pending.request_id, {pending.metadata_uri});
        rejected = false;
        try { restarted.reserve_files(pending.request_id, {pending.metadata_uri + ".late"}); }
        catch (const CatalogConflict &) { rejected = true; }
        check(rejected && restarted.owned_files(pending.request_id).size() == 2, "committed write gained late files");
        rejected = false;
        try { restarted.fence_orphan_files(aborted.request_id); } catch (const CatalogConflict &) { rejected = true; }
        check(rejected, "remote GC ignored unindexed history");
        restarted.backfill_references(changed.table_id, 2, changed.metadata_uri, {changed.metadata_uri});
        check(restarted.fence_orphan_files(aborted.request_id).empty(), "unacknowledged write yielded GC files");
        auto gc_request = pending; gc_request.request_id = "gc-with-receipt";
        gc_request.expected_revision = 3; gc_request.metadata_uri += ".gc";
        restarted.begin_write(gc_request); restarted.reserve_files(gc_request.request_id, {gc_request.metadata_uri});
        restarted.record_published_file(gc_request.request_id, {gc_request.metadata_uri, 32, std::string(64, 'e')});
        restarted.abort_write(gc_request.request_id);
        const auto fenced = restarted.fence_orphan_files(gc_request.request_id);
        check(fenced.size() == 1 && fenced[0].uri == gc_request.metadata_uri && fenced[0].bytes == 32 &&
            fenced[0].sha256 == std::string(64, 'e'), "remote fence lost object identity");
        service.stop();
        service.start(argv[1], root / "gc-restarted", root / "catalog.sqlite");
        CatalogClient gc_restarted(service.endpoint);
        const auto restored_fence=gc_restarted.fence_orphan_files(gc_request.request_id);
        check(restored_fence.size()==1 && restored_fence[0].uri==gc_request.metadata_uri &&
              restored_fence[0].bytes==32 && restored_fence[0].sha256==std::string(64,'e'),
              "restart lost immutable remote fence identity");
        auto unindexed = changed; unindexed.request_id = "unindexed-after-gc";
        unindexed.expected_revision = 3; unindexed.metadata_uri += ".unindexed";
        rejected = false;
        try { gc_restarted.commit(unindexed); } catch (const CatalogConflict &) { rejected = true; }
        check(rejected, "restart lost strict commit gate");
        service.stop(); fs::remove_all(root);
        std::cout << "PASS independent Catalog service, typed conflicts, protocol rejection and restart recovery\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
