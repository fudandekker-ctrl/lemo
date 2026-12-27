#include "read_scope_peer.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/transport/value_wire.hpp"
#include "lemo/storage/file_io_engine.hpp"
#include "lemo/executor/executor.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <set>
#include <thread>
#include <unistd.h>

using namespace lemo;
namespace fs = std::filesystem;
namespace {
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Predicate> void eventually(Predicate ready, const char *message) {
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!ready()) {
        check(std::chrono::steady_clock::now() < until, message);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}
const std::string uuid = "11111111-1111-1111-1111-111111111111";
const LogicalSchema schema{{1, "value", {LogicalTypeId::BigInt}, true}};
const std::string target_uri = "hdfs://cluster/table/metadata/v1.json";
const std::string independent_uri = "hdfs://cluster/independent/metadata/v1.json";
// Real read-manager journaling and transport, narrow TM peer: the peer retains
// each acquired identity until the owner's ordinary finish RPC, not cancellation.
class Peer final : public lemo::test::ReadScopePeer {
public:
    Endpoint endpoint;
    explicit Peer(const std::string &typed_uri = {}) : typed_uri_(typed_uri) {
        grpc::ServerBuilder builder; int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(this); server_ = builder.BuildAndStart();
        check(bool(server_) && port, "read peer did not listen");
        endpoint = {"127.0.0.1", static_cast<uint16_t>(port)};
    }
    ~Peer() { server_->Shutdown(); server_->Wait(); }
    bool holds_target() {
        std::lock_guard<std::mutex> lock(mutex_); return !target_.empty() && holds_.count(target_);
    }
    unsigned begins() { std::lock_guard<std::mutex> lock(mutex_); return begins_; }
    grpc::Status BeginReadTransaction(grpc::ServerContext *, const wire::MetadataBeginReadTransactionRequest *in,
                                      wire::MetadataRead *out) override {
        const bool independent = in->table().name() == "independent";
        if ((!in->snapshot_only() && typed_uri_.empty()) || in->expected_table_id() != uuid || in->revision() != 7)
            return {grpc::StatusCode::INVALID_ARGUMENT, "wrong fixed read identity"};
        *out->mutable_table() = in->table(); out->set_transaction_id(in->transaction_id());
        out->set_table_id(uuid); out->set_revision(7); out->set_schema_id(1);
        if (in->snapshot_only()) out->set_pinned_iceberg_uuid(uuid);
        if (typed_uri_.empty()) {
            out->set_metadata(independent ? independent_uri : target_uri);
            out->set_snapshot(independent ? 0 : 11);
            for (const auto &field : schema) *out->add_schema() = protobuf::to_wire(field);
        } else {
            out->set_metadata(typed_uri_);
            out->set_schema_id(0);
            *out->add_schema() = protobuf::to_wire(LogicalField{1, "clock", {LogicalTypeId::Time}, true});
            const bool changed = !in->snapshot_only() && in->table().name() == "changed";
            *out->add_storage_schema() = protobuf::to_wire(StorageField{1, "clock",
                {changed ? StorageTypeId::Time : StorageTypeId::BigInt}, true});
        }
        std::lock_guard<std::mutex> lock(mutex_);
        if (!in->snapshot_only() && !holds_.count(in->transaction_id()))
            return {grpc::StatusCode::INVALID_ARGUMENT, "fallback changed read transaction"};
        holds_.insert(in->transaction_id()); ++begins_;
        if (!independent) target_ = in->transaction_id();
        return grpc::Status::OK;
    }
    grpc::Status CommitReadTransaction(grpc::ServerContext *, const wire::MetadataReadTransactionRequest *in,
                                       wire::Empty *) override { return finish(*in); }
    grpc::Status CancelReadAcquisition(grpc::ServerContext *, const wire::MetadataReadTransactionRequest *in,
                                      wire::Empty *) override { return finish(*in); }
private:
    grpc::Status finish(const wire::MetadataReadTransactionRequest &in) {
        std::lock_guard<std::mutex> lock(mutex_); holds_.erase(in.transaction_id()); return grpc::Status::OK;
    }
    const std::string typed_uri_;
    std::mutex mutex_; unsigned begins_ = 0;
    std::set<std::string> holds_; std::string target_;
    std::unique_ptr<grpc::Server> server_;
};
size_t journals(const fs::path &root) {
    size_t count = 0;
    for (const auto &entry : fs::directory_iterator(root)) if (entry.path().extension() == ".read") ++count;
    return count;
}
class LocalCancellationIO final : public DuckDBFileIO {
public:
    LocalCancellationIO(CancellationSource &source, unsigned phase) : source_(source), phase_(phase) {}
    mutable unsigned metadata_reads = 0, configurations = 0;
    mutable std::vector<std::string> avro_reads;
    std::string read_metadata(const std::string &uri) const override {
        ++metadata_reads; auto value = local_.read_metadata(uri);
        if (phase_ == 1) source_.cancel();
        return value;
    }
    std::string canonical_uri(const std::string &uri) const override { return local_.canonical_uri(uri); }
    std::string scan_location(const std::string &uri) const override {
        if (fs::path(uri).extension() == ".avro") avro_reads.push_back(uri);
        if (phase_ == 3 && fs::path(uri).filename() == "a.avro") source_.cancel();
        return local_.scan_location(uri);
    }
    void configure(DuckDBExecutor &) const override {
        ++configurations;
        if (phase_ == 2) source_.cancel();
    }
private:
    CancellationSource &source_; unsigned phase_; LocalFileIO local_;
};
void check_pinned_time_layout(const fs::path &extensions, const fs::path &root,
                              const CatalogSnapshot &typed, bool fallback, bool conflict) {
    Peer peer(typed.metadata_uri);
    peer.open_journal(root / "typed-reads");
    MetadataReadManager manager(peer.endpoint);
    manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected Worker participant"); }, "127.0.0.1:9000");
    auto scope = manager.create();
    scope->bind("typed-scan");
    FixedSourceResolver resolver({}, {{"clock", conflict ? "catalog.ns.changed" : "catalog.ns.same"}},
        peer.endpoint, extensions, true, [](const std::string &) { return std::optional<std::string>{}; });
    bool rejected = false;
    try {
        auto result = resolver("clock", SourceSnapshot{uuid, 7, typed.metadata_uri, 0},
                               SourceAccess::Read, scope, {}, true);
        check(result.schema == typed.schema && result.parquet_read_schema ==
            StorageSchema{{1, "clock", {StorageTypeId::BigInt}, true}}, "pinned TIME lost its integer layout");
    } catch (const std::invalid_argument &error) {
        const std::string expected = fallback ? "metadata scan fallback differs from pinned read" :
                                                "metadata storage schema differs from pinned Iceberg layout";
        if (error.what() != expected) throw;
        rejected = true;
    }
    check(rejected == conflict, "pinned TIME layout was not checked against the actual source");
    check(peer.begins() == (fallback ? 2u : 1u), "unexpected TIME scan replay count");
    scope->finish(!rejected);
    eventually([&] { return manager.query_drained("typed-scan"); }, "typed scan did not drain");
    check(!peer.holds_target() && journals(root / "typed-reads") == 0, "typed scan retained read protection");
    manager.stop();
}
void local_boundaries(const fs::path &extensions, const fs::path &root) {
    IcebergTableFormat format(extensions);
    // Empty fixed metadata exercises logical annotations independently of
    // Parquet data, partition pruning and the Catalog's physical type guess.
    const auto typed_metadata = root / "table/metadata/logical-types.json";
    const auto write_type = [&](const std::string &storage, const std::string &doc) {
        std::ofstream(typed_metadata) << "{\"format-version\":2,\"table-uuid\":\"" << uuid
            << "\",\"location\":\"file://" << (root / "table").string()
            << "\",\"current-schema-id\":0,\"snapshots\":[],\"schemas\":[{\"schema-id\":0,\"fields\":["
            << "{\"id\":1,\"name\":\"clock\",\"required\":false,\"type\":\"" << storage
            << "\",\"doc\":\"" << doc << "\"}]}]}";
    };
    CatalogSnapshot typed{uuid, "logical", 1, "file://" + typed_metadata.string(),
        {{1, "clock", {LogicalTypeId::Time}, true}}};
    for (const auto &storage : {std::string("long"), std::string("time")}) {
        write_type(storage, storage == "long" ? "lemo.logical-type.v1:TIME" : "");
        const auto empty = format.plan(typed, LocalFileIO{});
        check(empty.table.empty_source && empty.table.schema == typed.schema &&
            empty.table.parquet_read_schema.size() == 1 &&
            empty.table.parquet_read_schema[0].type.kind == (storage == "long" ? StorageTypeId::BigInt : StorageTypeId::Time),
            "fixed metadata must preserve its logical TIME and exact physical storage");
        check_pinned_time_layout(extensions, root, typed, false, storage == "time");
    }
    // Exceed LocalFileIO's metadata limit with valid JSON to replay the same read.
    write_type("long", "lemo.logical-type.v1:TIME");
    std::ofstream(typed_metadata, std::ios::app) << std::string(8 * 1024 * 1024, ' ');
    for (bool conflict : {false, true}) check_pinned_time_layout(extensions, root, typed, true, conflict);
    for (const auto &invalid : {std::make_pair("int", "lemo.logical-type.v1:TIME"),
                               std::make_pair("long", "lemo.logical-type.v1:UNKNOWN")}) {
        write_type(invalid.first, invalid.second);
        bool refused = false;
        try { (void)format.plan(typed, LocalFileIO{}); }
        catch (const std::invalid_argument &) { refused = true; }
        check(refused, "invalid managed field annotation must be rejected");
    }
    const CatalogSnapshot snapshot{uuid, "local", 7, "file://" + (root / "table/metadata/v1.json").string(), schema};
    for (unsigned phase = 0; phase != 4; ++phase) {
        CancellationSource source;
        LocalCancellationIO io(source, phase);
        if (phase == 0) source.cancel();
        bool cancelled = false;
        try { (void)format.plan_pinned(snapshot, 11, io, {}, false, CancellationContext{}.with(source.token())); }
        catch (const Cancelled &) { cancelled = true; }
        check(cancelled, "local scan failed to observe cancellation boundary");
        check(io.metadata_reads == (phase ? 1u : 0u), "pre-cancelled local scan read metadata");
        check(io.configurations == (phase >= 2 ? 1u : 0u), "cancelled metadata read continued engine setup");
        for (const auto &uri : io.avro_reads) check(fs::path(uri).filename() != "b.avro", "local scan opened a later manifest");
    }
    const auto normal = format.plan_pinned(snapshot, 11, LocalFileIO{});
    check(!normal.table.empty_source && normal.table.files.size() == 1 &&
        normal.table.files.front() == (root / "table/data/data.parquet").string() &&
        normal.table.schema == schema && normal.table_snapshot_id == 11,
        "local cancellation changed independent normal scan");
    check(normal.table.statistics && normal.table.statistics->rows_known && normal.table.statistics->rows == 7 &&
        normal.table.file_statistics.at(normal.table.files.front().string()).rows == 7,
        "fixed snapshot scan lost manifest record counts");
}
void run(const std::string &endpoint, const fs::path &extensions, const fs::path &root) {
    using namespace std::chrono_literals;
    setenv("LEMO_STORAGE_HDFS_READ_BACKEND", "webhdfs", 1);
    setenv("LEMO_STORAGE_HDFS_WEB_ENDPOINT", endpoint.c_str(), 1);
    setenv("LEMO_STORAGE_HDFS_AUTHORITY", "cluster", 1);
    setenv("LEMO_STORAGE_HDFS_USER", "reader", 1);
    if (root.filename() == "metadata-stat") local_boundaries(extensions, root / "local");
    Peer peer;
    peer.open_journal(root / "reads");
    MetadataReadManager manager(peer.endpoint);
    manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected Worker participant"); }, "127.0.0.1:9000");
    auto scope = manager.create(); scope->bind("cancelled-scan");
    FixedSourceResolver resolver({}, {{"target", "catalog.ns.target"}, {"independent", "catalog.ns.independent"}},
        peer.endpoint, extensions, true, [](const std::string &) { return std::optional<std::string>{}; });
    const SourceSnapshot target{uuid, 7, target_uri, 11};
    CancellationSource cancellation;
    std::promise<void> reached_exit, allow_exit;
    auto exiting = reached_exit.get_future(); auto released = allow_exit.get_future().share();
    auto result = std::async(std::launch::async, [&] {
        try { (void)resolver("target", target, SourceAccess::Read, scope, {}, true, {}, nullptr,
                             CancellationContext{}.with(cancellation.token())); }
        catch (const Cancelled &) { reached_exit.set_value(); released.wait(); return true; }
        return false;
    });
    struct Release {
        CancellationSource &cancellation; std::promise<void> &caller; fs::path backend;
        bool opened = false;
        void open_caller() { if (!opened) { caller.set_value(); opened = true; } }
        ~Release() { cancellation.cancel(); open_caller(); std::ofstream(backend) << "release"; }
    } release{cancellation, allow_exit, root / "backend-release"};
    eventually([&] { return fs::exists(root / "entered"); }, "scan did not reach stalled backend");
    check(journals(root / "reads") == 1, "scan did not journal acquisition before IO");
    cancellation.cancel();
    check(exiting.wait_for(5s) == std::future_status::ready, "manifest scan did not leave blocked IO after cancel");
    check(result.wait_for(0ms) != std::future_status::ready && !fs::exists(root / "backend-release"),
        "cancellation required backend release or skipped caller exit gate");
    check(journals(root / "reads") == 1 && peer.begins() == 1, "cancelled scan lost original acquisition or replayed read");
    check(peer.holds_target(), "cancel notification released the active read before caller exit");
    auto independent = manager.create(); independent->bind("independent-scan");
    const auto normal = resolver("independent", SourceSnapshot{uuid, 7, independent_uri, 0}, SourceAccess::Read,
        independent, {}, true);
    check(normal.schema == schema && normal.empty_source && normal.snapshot &&
        normal.snapshot->metadata_uri == independent_uri, "cancelled scan affected independent fixed read");
    independent->finish(true);
    eventually([&] { return manager.query_drained("independent-scan"); }, "independent read did not drain");
    check(journals(root / "reads") == 1, "independent finish released cancelled caller's journal");
    // A second entry with the cancelled context must not reacquire or issue IO.
    const auto begins = peer.begins(); bool rejected = false;
    try { (void)resolver("target", target, SourceAccess::Read, scope, {}, true, {}, nullptr,
                         CancellationContext{}.with(cancellation.token())); }
    catch (const Cancelled &) { rejected = true; }
    check(rejected && peer.begins() == begins, "pre-cancelled scan reacquired read");
    release.open_caller();
    check(result.wait_for(5s) == std::future_status::ready && result.get(), "cancelled scan did not finish");
    scope->finish(false);
    eventually([&] { return manager.query_drained("cancelled-scan"); }, "original read did not drain after actual caller exit");
    check(journals(root / "reads") == 0, "read journal survived confirmed cleanup");
    check(!peer.holds_target(), "read protection survived confirmed cleanup");
    std::ofstream(root / "normal") << "normal";
    auto normal_scope = manager.create(); normal_scope->bind("normal-scan");
    const auto target_scan = resolver("target", target, SourceAccess::Read, normal_scope, {}, true);
    check(!target_scan.empty_source && target_scan.object_uris == std::vector<std::string>{"hdfs://cluster/table/data/data.parquet"} &&
        target_scan.schema == schema && target_scan.snapshot && target_scan.snapshot->snapshot_id == 11 &&
        target_scan.file_statistics.at(target_scan.object_uris.front()).data_bytes == 123,
        "normal scan lost fixed manifest data-file metadata");
    normal_scope->finish(true);
    eventually([&] { return manager.query_drained("normal-scan"); }, "normal read did not drain");
    check(journals(root / "reads") == 0, "normal scan retained read journal");
    manager.stop();
}
}
int main(int argc, char **argv) {
    try {
        check(argc == 4, "expected endpoint extensions root");
        run(argv[1], argv[2], argv[3]);
        std::cout << "PASS fixed snapshot scan cancellation, isolation and read cleanup\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
