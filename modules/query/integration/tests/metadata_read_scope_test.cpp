#include "read_scope_peer.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/cluster/resources.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/common/wire_namespace.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <future>
#include <iomanip>
#include <iostream>
#include <map>
#include <mutex>
#include <set>
#include <sstream>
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
class Peer final : public lemo::test::ReadScopePeer {
public:
    std::mutex mutex;
    std::condition_variable changed;
    std::set<std::string> held, fail_once, held_begins;
    std::map<std::string, unsigned> begins;
    unsigned cancelled_begins = 0, cancelled_intents = 0;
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
        held.clear(); held_begins.clear(); changed.notify_all();
    }
    void await(const std::function<bool()> &ready, const char *message) {
        std::unique_lock<std::mutex> lock(mutex);
        check(changed.wait_for(lock, std::chrono::seconds(5), ready), message);
    }
    unsigned count(const std::string &table) {
        std::lock_guard<std::mutex> lock(mutex);
        return calls[table];
    }
    grpc::Status BeginReadTransaction(grpc::ServerContext *context,
        const wire::MetadataBeginReadTransactionRequest *request, wire::MetadataRead *reply) override {
        std::unique_lock<std::mutex> lock(mutex);
        const auto &name = request->table().name();
        ++begins[name];
        identities[name] = request->transaction_id();
        states.emplace(request->transaction_id(), "active");
        changed.notify_all();
        // Apply the acquisition before withholding its response. Cancellation
        // of the client wait cannot stand in for a confirmed remote rollback.
        while (held_begins.count(name)) {
            if (context->IsCancelled()) {
                ++cancelled_begins; changed.notify_all();
                return {grpc::StatusCode::CANCELLED, "begin reply withheld"};
            }
            changed.wait_for(lock, std::chrono::milliseconds(5));
        }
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
        if (!states.count(id) && desired == "aborted") {
            ++cancelled_intents;
            return grpc::Status::OK;
        }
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
fs::path only_journal(const fs::path &root) {
    fs::path path;
    for (const auto &entry : fs::directory_iterator(root)) {
        if (entry.path().extension() != ".read") continue;
        check(path.empty(), "unexpected second read journal");
        path = entry.path();
    }
    check(!path.empty(), "missing read journal");
    return path;
}
void check_end(const fs::path &path, int expected, bool drained) {
    wire::ReadScopeSnapshot snapshot;
    check(snapshot.ParseFromString(durable_metadata::read(path)) && snapshot.query() == "end" &&
          snapshot.desired() == expected && snapshot.local_drained() == drained,
          "unexpected durable read outcome or local drain");
}
void dispatch_requires_confirmed_participant(const fs::path &root) {
    Peer peer;
    peer.open_journal(root.parent_path() / "dispatch-catalog");
    MetadataReadManager manager(peer.endpoint);
    manager.activate([](const auto &, const auto &, auto) {}, "127.0.0.1:9000");
    auto scope = read(manager, "dispatch");
    scope->execution_started();
    SchedulingWorker worker;
    worker.endpoint = {"127.0.0.1", 1};
    worker.incarnation = "original";
    peer.block_participants = true;
    for (int i = 0; i < 2; ++i) {
        bool rejected = false;
        try { scope->before_dispatch(worker); } catch (const std::exception &) { rejected = true; }
        check(rejected && !peer.recorded, "unconfirmed participant admitted on repeated dispatch");
    }
    peer.block_participants = false;
    scope->before_dispatch(worker);
    check(peer.recorded && !fs::exists(root), "missing Catalog participant or unexpected local journal");
    manager.stop();
}
void end_recovery(const fs::path &root, bool finished) {
    Peer peer;
    peer.open_journal(root);
    SchedulingWorker worker;
    worker.endpoint = {"127.0.0.1", 1};
    worker.incarnation = "original";
    {
        MetadataReadManager manager(peer.endpoint);
        manager.activate([](const auto &, const auto &, auto) {}, "127.0.0.1:9000"); // No remote proof before restart.
        auto scope = read(manager, "end");
        scope->execution_started();
        scope->before_dispatch(worker);
        const auto path = only_journal(root);
        const auto running = durable_metadata::read(path);
        scope->local_drained();
        check(durable_metadata::read(path) == running, "local exit wrote a separate journal update");
        if (finished) scope->finish(true);
        manager.stop();
        check_end(path, finished ? 1 : -1, finished);
        check(peer.count("end") == 0, "read released before restart without Worker proof");
    }
    std::promise<std::function<void()>> proof;
    auto ready = proof.get_future();
    MetadataReadManager recovered(peer.endpoint);
    recovered.activate([&](const auto &target, const auto &query, auto confirm) {
        check(query == "end" && target.endpoint.str() == worker.endpoint.str() &&
            target.incarnation == worker.incarnation, "recovery changed the participant");
        proof.set_value(std::move(confirm));
    }, "127.0.0.1:9000");
    check(ready.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
        "recovery did not request the original Worker proof");
    check(!recovered.query_drained("end") && peer.count("end") == 0, "recovery bypassed Worker proof");
    ready.get()();
    eventually([&] { return recovered.query_drained("end"); }, "recovered read did not drain");
    recovered.stop();
    std::lock_guard<std::mutex> guard(peer.mutex);
    check(!peer.conflict && peer.calls.at("end") == 1 &&
        peer.states.at(peer.identities.at("end")) == (finished ? "committed" : "aborted"),
        "recovery changed the original read identity or outcome");
}
void end_retry(const fs::path &root) {
    Peer peer;
    peer.open_journal(root);
    MetadataReadManager manager(peer.endpoint);
    manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected participant"); }, "127.0.0.1:9000");
    auto scope = read(manager, "end");
    scope->execution_started();
    const auto path = only_journal(root);
    scope->local_drained();
    // Block the atomic replacement without disturbing the previous journal or its owner lock.
    auto blocked = path;
    blocked += ".tmp";
    fs::create_directory(blocked);
    scope->finish(false);
    scope->finish(true);
    check_end(path, -1, false);
    check(!manager.query_drained("end") && peer.count("end") == 0, "failed save released the read");
    fs::remove(blocked);
    eventually([&] { return manager.query_drained("end"); }, "combined save did not retry");
    manager.stop();
    std::lock_guard<std::mutex> guard(peer.mutex);
    check(!fs::exists(path) && !peer.conflict && peer.calls.at("end") == 1 &&
        peer.states.at(peer.identities.at("end")) == "aborted", "retry lost the first cancellation");
}
void end_reentry(const fs::path &root) {
    Peer peer;
    peer.open_journal(root);
    MetadataReadManager manager(peer.endpoint);
    manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected participant"); }, "127.0.0.1:9000");
    auto scope = read(manager, "end");
    scope->execution_started();
    scope->local_drained();
    scope->execution_started();
    scope->finish(true);
    check_end(only_journal(root), 1, false);
    check(!manager.query_drained("end") && peer.count("end") == 0, "previous execution proved a new exit");
    scope->local_drained();
    eventually([&] { return manager.query_drained("end"); }, "new local exit did not release the read");
    manager.stop();
    std::lock_guard<std::mutex> guard(peer.mutex);
    check(!peer.conflict && peer.calls.at("end") == 1 &&
        peer.states.at(peer.identities.at("end")) == "committed", "new execution lost the commit");
}
void first_intent_persistence(const fs::path &root) {
    Peer peer;
    peer.open_journal(root);
    MetadataReadManager manager(peer.endpoint);
    manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected participant"); }, "127.0.0.1:9000");
    auto empty = manager.create();
    auto scope = manager.create();
    auto failed = manager.create();
    for (const auto &entry : fs::directory_iterator(root))
        check(entry.path().extension() != ".read", "creation wrote an empty read journal");

    // Keep the manager's ownership lock open, but make the first save fail
    // even when the test process can bypass filesystem permissions.
    const auto parked = root.parent_path() / "parked";
    fs::rename(root, parked);
    std::ofstream(root).close();
    const auto blocked = [&](const auto &target) {
        try { target->acquire({"local", "default", "first"}, 7, "fixed-table"); }
        catch (const std::exception &error) { return std::string(error.what()).find("unavailable") != std::string::npos || std::string(error.what()).find(root.string()) != std::string::npos; }
        return false;
    };
    check(blocked(failed), "first intent did not report the blocked Catalog");
    failed->finish(false);
    std::weak_ptr<MetadataReadScope> retired = failed;
    failed.reset();
    check(!retired.expired(), "unconfirmed Catalog write was forgotten");
    fs::remove(root);
    fs::rename(parked, root);
    eventually([&] { return retired.expired(); }, "unconfirmed read intent did not drain after recovery");
    {
        std::lock_guard<std::mutex> guard(peer.mutex);
        check(peer.begins.empty(), "failed first save sent a read RPC");
    }
    auto first = scope->acquire({"local", "default", "first"}, 7, "fixed-table");
    const auto suffix = first.transaction_id.rfind('-');
    check(suffix != std::string::npos && first.transaction_id.substr(suffix) == "-0",
        "failed save consumed the first read identity");
    scope->bind("retry");
    empty->bind("empty");
    check(!manager.query_drained("empty") && !manager.query_drained("retry"),
        "independent live scopes must both block drain");
    empty->finish(false);
    scope->finish(true);
    eventually([&] { return manager.query_drained("empty") && manager.query_drained("retry"); },
        "empty or retried scope did not drain");
    manager.stop();
    std::lock_guard<std::mutex> guard(peer.mutex);
    check(peer.cancelled_intents == 1 && peer.states.size() == 1 && peer.states.at(first.transaction_id) == "committed" &&
        peer.begins.at("first") == 1 && peer.calls.at("first") == 1 && !peer.conflict,
        "empty scope or failed journal save changed remote transaction lifetime");
}
void isolation_and_proofs(const fs::path &root) {
    Peer peer;
    peer.open_journal(root);
    peer.held.insert("slow");
    peer.fail_once.insert("retry");
    std::mutex observer_mutex;
    std::map<std::string, std::function<void()>> confirmations;
    MetadataReadManager manager(peer.endpoint);
    manager.activate([&](const auto &target, const auto &query, auto confirmed) {
        check(query == "protected", "wrong participant query");
        std::lock_guard<std::mutex> lock(observer_mutex);
        confirmations.emplace(target.incarnation, std::move(confirmed));
    }, "127.0.0.1:9000");
    auto slow = read(manager, "slow");
    slow->finish(true);
    peer.await([&] { return peer.calls["slow"] == 1; }, "slow close did not enter RPC");

    auto protected_read = read(manager, "protected");
    protected_read->execution_started();
    SchedulingWorker worker;
    worker.endpoint = {"127.0.0.1", 1}; worker.incarnation = "incarnation";
    protected_read->before_dispatch(worker);
    worker.incarnation = "replacement";
    protected_read->before_dispatch(worker);
    protected_read->finish(true);
    auto fast = read(manager, "fast"); fast->finish(false);
    eventually([&] { return manager.query_drained("fast"); }, "slow scope blocked independent close");
    check(!manager.query_drained("slow") && !manager.query_drained("protected"), "unconfirmed scope drained");
    {
        std::lock_guard<std::mutex> lock(observer_mutex);
        check(confirmations.empty(), "participant closure requested before local exit");
    }
    protected_read->local_drained();
    eventually([&] { std::lock_guard<std::mutex> lock(observer_mutex); return confirmations.size() == 2; },
        "local exit did not register participant observation");
    check(peer.count("protected") == 0, "read released before participant closure proof");
    std::function<void()> original, replacement;
    {
        std::lock_guard<std::mutex> lock(observer_mutex);
        original = confirmations.at("incarnation");
        replacement = confirmations.at("replacement");
    }
    fs::path journal;
    {
        std::lock_guard<std::mutex> lock(peer.mutex);
        const auto &id = peer.identities.at("protected"); // read-<scope>-0
        journal = root / (id.substr(5, id.rfind('-') - 5) + ".read");
    }
    replacement();
    replacement();
    check(!manager.query_drained("protected") && peer.count("protected") == 0 && fs::exists(journal),
        "repeated proof for a replacement released the original participant");
    original();
    eventually([&] { return manager.query_drained("protected"); }, "confirmed scope did not close");
    original();
    check(peer.count("protected") == 1 && !fs::exists(journal), "late proof revived a finished scope");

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
    peer.open_journal(root);
    peer.held = {"first", "second", "queued"};
    {
        MetadataReadManager manager(peer.endpoint);
        manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected participant"); }, "127.0.0.1:9000");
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
    MetadataReadManager recovered(peer.endpoint);
    recovered.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected recovered participant"); }, "127.0.0.1:9000");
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
struct PlanningJobs final : PlanningJobExecutor {
    unsigned calls = 0;
    bool require_lifecycle = true;
    DeliveredQueryResult run_job(CompiledQuery job) override {
        ++calls;
        check(bool(job.lifecycle) == require_lifecycle, "preparation lifecycle routing changed");
        if (job.lifecycle) job.lifecycle->finish(true);
        return {};
    }
};
SourceSnapshot fixed_version() { return {"fixed-table", 7, "/fixed-metadata", 0}; }
SourceSnapshot second_version() { return {"second-table", 8, "/fixed-metadata", 0}; }
std::vector<MetadataReadJobVersion> job_versions() {
    return {{{"local", "default", "first"}, fixed_version(), {}},
            {{"local", "default", "second"}, second_version(), {}}};
}
std::optional<MetadataReadPlanningJobs> bind_preparation_jobs(PlanningJobs &runner,
        MetadataReadManager *manager, const PlanningCheck &check_cancelled) {
    TableCatalog fixed;
    for (const auto &version : job_versions()) {
        TableDefinition source;
        source.snapshot = version.snapshot;
        source.schema = version.schema;
        fixed.emplace(version.table.name, std::move(source));
    }
    return bind_metadata_read_jobs(&runner, manager, fixed,
        [](const std::string &name) { return MetadataTable{"local", "default", name}; }, check_cancelled);
}
CompiledQuery preparation_job(bool snapshots = true) {
    ExecutionPlan plan;
    if (snapshots) plan.snapshots = {fixed_version(), second_version()};
    return CompiledQuery(std::move(plan));
}
void preparation_cancelled_before_entry(const fs::path &root) {
    Peer peer;
    peer.open_journal(root);
    MetadataReadManager manager(peer.endpoint);
    manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected participant"); }, "127.0.0.1:9000");
    PlanningJobs runner;
    CancellationSource cancelled;
    const auto context = CancellationContext{}.with(cancelled.token());
    const MetadataReadJobVersion version{{"local", "default", "first"}, fixed_version(), {}};
    cancelled.cancel();
    bool binding_cancelled = false;
    try { (void)bind_preparation_jobs(runner, &manager, context); }
    catch (const Cancelled &) { binding_cancelled = true; }
    check(binding_cancelled, "cancelled binding created a preparation adapter");
    for (unsigned route = 0; route < 3; ++route) {
        MetadataReadPlanningJobs jobs(runner, route == 1 ? nullptr : &manager, {version}, context);
        bool observed = false;
        try { (void)jobs.run_job(preparation_job(route != 2)); }
        catch (const Cancelled &) { observed = true; }
        check(observed, "cancelled preparation entered managed or bypass Job path");
    }
    check(runner.calls == 0, "cancelled preparation reached Job executor");
    for (const auto &entry : fs::directory_iterator(root))
        check(entry.path().extension() != ".read", "cancelled entry acquired a read scope");
    manager.stop();
    std::lock_guard<std::mutex> lock(peer.mutex);
    check(peer.begins.empty(), "cancelled entry sent BeginReadTransaction");
}
void preparation_acquisition_cancel_and_recovery(const fs::path &root) {
    Peer peer;
    peer.open_journal(root);
    peer.held_begins.insert("first");
    peer.held.insert("first");
    CancellationSource cancelled;
    PlanningJobs runner;
    std::string transaction;
    {
        MetadataReadManager manager(peer.endpoint);
        manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected participant"); }, "127.0.0.1:9000");
        auto jobs = bind_preparation_jobs(runner, &manager, CancellationContext{}.with(cancelled.token()));
        auto result = std::async(std::launch::async, [&] {
            try { (void)jobs->run_job(preparation_job()); return false; }
            catch (const Cancelled &) { return true; }
        });
        // On any assertion failure, unblock RPCs before the future joins.
        struct Unblock { Peer &peer; ~Unblock() { peer.open_all(); } } unblock{peer};
        peer.await([&] { return peer.begins["first"] == 1; }, "preparation did not enter BeginReadTransaction");
        // Inspect the actual recovery record while the first reply is still withheld.
        {
            std::lock_guard<std::mutex> guard(peer.mutex);
            transaction = peer.identities.at("first");
        }
        fs::path journal;
        for (const auto &entry : fs::directory_iterator(root)) {
            if (entry.path().extension() != ".read") continue;
            check(journal.empty(), "multiple journals for the first acquisition");
            journal = entry.path();
        }
        check(!journal.empty() && transaction == "read-" + journal.stem().string() + "-0",
            "first acquisition did not use its journal identity");
        wire::ReadScopeSnapshot record;
        check(record.ParseFromString(durable_metadata::read(journal)) && record.sources_size() == 1, "invalid journal");
        const auto &source = record.sources(0);
        check(source.table().catalog() == "local" && source.table().ns() == "default" &&
              source.table().name() == "first" && source.transaction_id() == transaction &&
              source.revision() == 7 && source.table_id() == "fixed-table",
            "in-flight read has no recoverable table, transaction and version identity");
        cancelled.cancel();
        check(result.wait_for(std::chrono::seconds(5)) == std::future_status::ready && result.get(),
            "parent cancellation waited for the metadata RPC deadline");
        peer.await([&] { return peer.cancelled_begins == 1 && peer.calls["first"] == 1; },
            "RPC cancellation or durable acquisition cleanup did not propagate");
        check(runner.calls == 0, "cancelled acquisition submitted a preparation Job");
        {
            std::lock_guard<std::mutex> lock(peer.mutex);
            check(peer.begins["first"] == 1 && peer.begins["second"] == 0, "cancellation allowed the next source acquisition");
            check(transaction == peer.identities.at("first"), "cancel changed acquisition identity");
        }
        manager.stop();
        size_t journals = 0;
        for (const auto &entry : fs::directory_iterator(root))
            if (entry.path().extension() == ".read") ++journals;
        check(journals == 1, "unknown cancellation cleanup erased its recovery journal");
    }
    peer.open_all();
    peer.await([&] { return peer.active == 0; }, "old cleanup reply did not drain");
    MetadataReadManager recovered(peer.endpoint);
    recovered.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected recovered participant"); }, "127.0.0.1:9000");
    eventually([&] {
        for (const auto &entry : fs::directory_iterator(root)) if (entry.path().extension() == ".read") return false;
        return true;
    }, "cancelled acquisition did not recover");
    recovered.stop();
    std::lock_guard<std::mutex> lock(peer.mutex);
    check(peer.identities.at("first") == transaction && peer.states.at(transaction) == "aborted" &&
        peer.calls["first"] == 2 && !peer.duplicate && !peer.conflict,
        "acquisition recovery changed its identity or desired outcome");
}
void shared_preparation(const fs::path &root, bool reset) {
    struct Runner final : PlanningJobExecutor {
        bool invalidate = false;
        std::shared_ptr<ExecutionLifecycle> attachment;
        DeliveredQueryResult run_job(CompiledQuery job) override {
            attachment = job.lifecycle;
            attachment->bind("domain");
            attachment->execution_started();
            attachment->finish(true);
            if (invalidate) throw CachePartitionUnavailable(1, 0);
            return {};
        }
    } runner;
    Peer peer;
    peer.open_journal(root);
    MetadataReadManager manager(peer.endpoint);
    manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected participant"); }, "127.0.0.1:9000");
    auto owner = manager.create();
    for (const auto &entry : job_versions())
        owner->acquire(entry.table, entry.snapshot.catalog_revision, entry.snapshot.table_id);
    MetadataReadPlanningJobs jobs(runner, &manager, job_versions(), {}, owner);
    auto native = [] {
        auto job = preparation_job();
        job.native_job = std::make_shared<NativeJobCompilation>();
        return job;
    };
    jobs.run_job(native());
    bool refused = false;
    try { runner.attachment->bind("unrelated"); } catch (const std::runtime_error &) { refused = true; }
    check(refused, "borrower crossed domains");
    runner.invalidate = reset;
    try { jobs.run_job(native()); check(!reset, "missing cache failure"); }
    catch (const CachePartitionUnavailable &) { check(reset, "unexpected cache failure"); }
    check(peer.begins["first"] == 1 && peer.begins["second"] == 1, "duplicated preparation holds");
    if (reset) runner.attachment->local_drained();
    auto result = jobs.bind_final_read(native());
    check((result.lifecycle == owner) != reset, "final read domain mismatch");
    result.lifecycle->bind(reset ? "replacement" : "domain");
    result.lifecycle->execution_started();
    result.lifecycle->finish(false);
    result.lifecycle->local_drained();
    if (!reset) runner.attachment->local_drained();
    eventually([&] { return manager.query_drained("domain") && manager.query_drained("replacement"); },
        "shared read failed to drain");
    manager.stop();
    check(peer.states.size() == (reset ? 4 : 2), "unexpected read identity count");
    for (const auto &entry : peer.states) check(entry.second == "aborted", "Job committed parent read");
}
void preparation_normal_routes(const fs::path &root) {
    Peer peer;
    peer.open_journal(root);
    MetadataReadManager manager(peer.endpoint);
    manager.activate([](const auto &, const auto &, auto) { throw std::runtime_error("unexpected participant"); }, "127.0.0.1:9000");
    PlanningJobs runner;
    auto normal = bind_preparation_jobs(runner, &manager, {});
    normal->run_job(preparation_job());
    eventually([&] { return peer.count("first") == 1 && peer.count("second") == 1; }, "normal preparation did not finish both read holds");
    eventually([&] {
        for (const auto &entry : fs::directory_iterator(root)) if (entry.path().extension() == ".read") return false;
        return true;
    }, "normal preparation retained confirmed read journals");
    check(runner.calls == 1, "normal preparation did not reach executor");
    runner.require_lifecycle = false;
    MetadataReadPlanningJobs no_manager(runner, nullptr, {}, {});
    no_manager.run_job(preparation_job());
    MetadataReadPlanningJobs no_snapshots(runner, &manager, {}, {});
    no_snapshots.run_job(preparation_job(false));
    check(runner.calls == 3, "non-managed preparation routing changed");
    manager.stop();
}

}
int main(int argc, char **argv) {
    const auto root = fs::temp_directory_path() / ("lemo-read-scope-" + std::to_string(getpid()));
    try {
        if (argc == 2) {
            const std::string scenario = argv[1];
            if (scenario == "--first-intent") first_intent_persistence(root / "first-intent");
            else if (scenario == "--end_before") end_recovery(root / "before", false);
            else if (scenario == "--end_after") end_recovery(root / "after", true);
            else if (scenario == "--end_retry") end_retry(root / "retry");
            else if (scenario == "--end_reentry") end_reentry(root / "reentry");
            else throw std::runtime_error("unknown read scope scenario");
            fs::remove_all(root);
            return 0;
        }
        check(argc == 1, "unknown read scope scenario");
        preparation_cancelled_before_entry(root / "pre-cancel");
        preparation_acquisition_cancel_and_recovery(root / "acquire-cancel");
        shared_preparation(root / "shared", false);
        shared_preparation(root / "reset", true);
        preparation_normal_routes(root / "normal");
        dispatch_requires_confirmed_participant(root / "dispatch");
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
