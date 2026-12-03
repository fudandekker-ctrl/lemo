#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/cluster/resources.hpp"
#include "lemo/common/wire_namespace.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <set>
#include <thread>
#include <unistd.h>

using namespace lemo;
namespace fs = std::filesystem;
namespace {
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class Predicate> void eventually(Predicate ready, const char *message) {
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!ready()) {
        check(std::chrono::steady_clock::now() < until, message);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}
// The peer applies the durable outcome before optionally withholding its reply.
// Losing that reply must retain the journal and replay the original outcome.
class Peer final : public wire::Metadata::Service {
public:
    std::mutex mutex;
    std::condition_variable changed;
    std::set<std::string> held, fail_once;
    std::map<std::string, std::string> identities, states;
    std::map<std::string, unsigned> calls, active_ids;
    unsigned active = 0, maximum = 0;
    bool duplicate = false, conflict = false;
    std::unique_ptr<grpc::Server> server;
    Endpoint endpoint;

    Peer() {
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(this);
        server = builder.BuildAndStart();
        check(bool(server) && port > 0, "metadata peer did not listen");
        endpoint = {"127.0.0.1", static_cast<uint16_t>(port)};
    }
    ~Peer() {
        open_all();
        server->Shutdown();
        server->Wait();
    }
    void open_all() {
        std::lock_guard<std::mutex> lock(mutex);
        held.clear(); changed.notify_all();
    }
    void await(const std::function<bool()> &ready, const char *message) {
        std::unique_lock<std::mutex> lock(mutex);
        check(changed.wait_for(lock, std::chrono::seconds(5), ready), message);
    }
    unsigned count(const std::string &table) {
        std::lock_guard<std::mutex> lock(mutex);
        return calls[table];
    }
    grpc::Status BeginReadTransaction(grpc::ServerContext *,
        const wire::MetadataBeginReadTransactionRequest *request, wire::MetadataRead *reply) override {
        std::lock_guard<std::mutex> lock(mutex);
        identities[request->table().name()] = request->transaction_id();
        states.emplace(request->transaction_id(), "active");
        *reply->mutable_table() = request->table();
        reply->set_transaction_id(request->transaction_id());
        reply->set_table_id(request->expected_table_id());
        reply->set_revision(request->revision());
        reply->set_metadata("/fixed-metadata");
        return grpc::Status::OK;
    }
    grpc::Status finish(const wire::MetadataReadTransactionRequest &request, const std::string &desired) {
        std::unique_lock<std::mutex> lock(mutex);
        const auto &name = request.table().name();
        const auto &id = request.transaction_id();
        ++calls[name]; ++active;
        maximum = std::max(maximum, active);
        duplicate = duplicate || ++active_ids[id] > 1;
        conflict = conflict || identities.at(name) != id ||
            (states.at(id) != "active" && states.at(id) != desired);
        states[id] = desired;
        changed.notify_all();
        changed.wait(lock, [&] { return !held.count(name); });
        --active; --active_ids[id]; changed.notify_all();
        if (fail_once.erase(name)) return {grpc::StatusCode::UNAVAILABLE, "reply lost after applying outcome"};
        return grpc::Status::OK;
    }
    grpc::Status CommitReadTransaction(grpc::ServerContext *,
        const wire::MetadataReadTransactionRequest *request, wire::Empty *) override {
        return finish(*request, "committed");
    }
    grpc::Status CancelReadAcquisition(grpc::ServerContext *,
        const wire::MetadataReadTransactionRequest *request, wire::Empty *) override {
        return finish(*request, "aborted");
    }
};
std::shared_ptr<MetadataReadScope> read(MetadataReadManager &manager, const std::string &name) {
    auto scope = manager.create();
    scope->acquire({"local", "default", name}, 7, "fixed-table");
    scope->bind(name);
    return scope;
}
void isolation_and_proofs(const fs::path &root) {
    Peer peer;
    peer.held.insert("slow");
    peer.fail_once.insert("retry");
    std::mutex observer_mutex;
    std::function<void()> closed;
    unsigned observed = 0;
    MetadataReadManager manager(peer.endpoint, root);
    manager.activate([&](const auto &, const auto &query, auto confirmed) {
        check(query == "protected", "wrong participant query");
        std::lock_guard<std::mutex> lock(observer_mutex);
        ++observed; closed = std::move(confirmed);
    });
    auto slow = read(manager, "slow");
    slow->finish(true);
    peer.await([&] { return peer.calls["slow"] == 1; }, "slow close did not enter RPC");

    auto protected_read = read(manager, "protected");
    protected_read->execution_started();
    SchedulingWorker worker;
    worker.endpoint = {"127.0.0.1", 1}; worker.incarnation = "incarnation";
    protected_read->before_dispatch(worker);
    protected_read->finish(true);
    auto fast = read(manager, "fast"); fast->finish(false);
    eventually([&] { return manager.query_drained("fast"); }, "slow scope blocked independent close");
    check(!manager.query_drained("slow") && !manager.query_drained("protected"), "unconfirmed scope drained");
    {
        std::lock_guard<std::mutex> lock(observer_mutex);
        check(observed == 0, "participant closure requested before local exit");
    }
    protected_read->local_drained();
    eventually([&] { std::lock_guard<std::mutex> lock(observer_mutex); return bool(closed); },
        "local exit did not register participant observation");
    check(peer.count("protected") == 0, "read released before participant closure proof");
    std::function<void()> confirm;
    { std::lock_guard<std::mutex> lock(observer_mutex); confirm = closed; }
    confirm();
    eventually([&] { return manager.query_drained("protected"); }, "confirmed scope did not close");

    auto retry = read(manager, "retry"); retry->finish(true);
    eventually([&] { return manager.query_drained("retry"); }, "lost close reply did not retry");
    {
        std::lock_guard<std::mutex> lock(peer.mutex);
        check(peer.calls["retry"] == 2 && !peer.duplicate && !peer.conflict,
            "close retry changed identity/outcome or overlapped same scope");
    }
    peer.open_all();
    eventually([&] { return manager.query_drained("slow"); }, "slow scope did not finish after reply");
    manager.stop();
}
void bounded_shutdown_and_recovery(const fs::path &root, bool success) {
    Peer peer;
    peer.held = {"first", "second", "queued"};
    {
        MetadataReadManager manager(peer.endpoint, root);
        manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected participant"); });
        auto first = read(manager, "first"); first->finish(success);
        peer.await([&] { return peer.calls["first"] == 1; }, "first RPC did not enter");
        auto second = read(manager, "second"); second->finish(!success);
        peer.await([&] { return peer.active == 2; }, "independent second RPC did not enter");
        auto queued = read(manager, "queued"); queued->finish(success);
        // Both fixed workers are held inside RPC; no extra close may be sent.
        std::this_thread::sleep_for(std::chrono::milliseconds(300));
        check(peer.count("queued") == 0, "close concurrency exceeded its bound");
        auto stopped = std::async(std::launch::async, [&] { manager.stop(); });
        const bool ready = stopped.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
        if (!ready) peer.open_all(); // Unwind a regression without hanging the fixture.
        stopped.get();
        check(ready, "stop waited for withheld close replies");
        size_t journals = 0;
        for (const auto &entry : fs::directory_iterator(root)) if (entry.path().extension() == ".read") ++journals;
        check(journals == 3 && peer.count("queued") == 0, "stop erased unknown work or admitted queued work");
    }
    peer.open_all();
    peer.await([&] { return peer.active == 0; }, "old peer calls did not exit");
    MetadataReadManager recovered(peer.endpoint, root);
    recovered.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected recovered participant"); });
    eventually([&] { return recovered.query_drained("first") && recovered.query_drained("second") &&
        recovered.query_drained("queued"); }, "pending close journals did not recover");
    recovered.stop();
    {
        std::lock_guard<std::mutex> lock(peer.mutex);
        check(peer.maximum == 2 && !peer.duplicate && !peer.conflict && peer.calls["first"] == 2 &&
            peer.calls["second"] == 2 && peer.calls["queued"] == 1, "recovery changed identity/outcome or concurrency");
        check(peer.states.at(peer.identities.at("first")) == (success ? "committed" : "aborted") &&
            peer.states.at(peer.identities.at("second")) == (success ? "aborted" : "committed"),
            "shutdown changed the durable desired outcome");
    }
    for (const auto &entry : fs::directory_iterator(root))
        check(entry.path().extension() != ".read", "confirmed recovery retained a journal");
}
}
int main() {
    const auto root = fs::temp_directory_path() / ("lemo-read-scope-" + std::to_string(getpid()));
    try {
        isolation_and_proofs(root / "isolation");
        bounded_shutdown_and_recovery(root / "commit", true);
        bounded_shutdown_and_recovery(root / "cancel", false);
        fs::remove_all(root);
        std::cout << "metadata read scope contracts passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nfixture: " << root << '\n';
        return 1;
    }
}
