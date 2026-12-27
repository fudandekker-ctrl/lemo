#include "lemo/common/wire_namespace.hpp"
#include "lemo/common/durable_metadata.hpp"
#include "lemo/protocol/result_journal.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/client/cluster.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <thread>
#include <vector>
#include <fcntl.h>
#include <sys/stat.h>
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
NativeQuery query() {
    NativeQuery result;
    result.native_root = 1;
    result.relational = LogicalPlan{};
    NativeQueryBlock block;
    block.output_schema = {{1, "v", {LogicalTypeId::BigInt}, false}};
    BoundExpression value{ExpressionKind::Integer, {LogicalTypeId::BigInt}, false};
    value.integer = 1;
    block.projections = {{"v", std::make_shared<const BoundExpression>(value)}};
    result.native_blocks.push_back(std::move(block));
    validate_native_query(result);
    return result;
}
struct Reply { grpc::Status status; wire::Ack ack; };
class FileGate {
public:
    explicit FileGate(const fs::path &path) : path_(path) {
        fs::create_directories(path.parent_path());
        check(::mkfifo(path.c_str(), 0600) == 0, "cannot create diagnostic FIFO");
    }
    ~FileGate() { open(); if (writer_ >= 0) ::close(writer_); }
    void open() {
        if (writer_ < 0) writer_ = ::open(path_.c_str(), O_RDWR | O_NONBLOCK);
    }
private:
    fs::path path_;
    int writer_ = -1;
};
class Harness {
public:
    fs::path root, session;
    Endpoint endpoint;
    std::shared_ptr<grpc::Channel> channel;
    std::mutex mutex;
    std::condition_variable changed;
    unsigned planning = 0;
    std::unique_ptr<ClusterQueryService> service;
    std::vector<std::future<Reply>> calls;
    std::future<void> stopped;
    std::vector<std::unique_ptr<FileGate>> gates;

    explicit Harness(fs::path path, std::shared_ptr<ResultJournal> journal = {}) : root(std::move(path)) {
        QueryConsumptionOptions consumption{600000, 10};
        consumption.journal = std::move(journal);
        service = std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1", 0}, "127.0.0.1", root,
            NetworkOptions{}, 10000,
            [this](const NativeQuery &, uint32_t, const std::string &principal,
                   const PlanningCheck &cancelled) -> CompiledQuery {
                if (principal == "hold") {
                    auto subscription = cancelled.subscribe([this] { changed.notify_all(); });
                    std::unique_lock<std::mutex> lock(mutex);
                    ++planning; changed.notify_all();
                    changed.wait(lock, [&] {
                        try { cancelled(); return false; }
                        catch (const Cancelled &) { return true; }
                    });
                    cancelled();
                }
                throw std::runtime_error("fixture planning failure");
            }, consumption);
        endpoint = service->endpoint();
        channel = grpc::CreateChannel(endpoint.str(), grpc::InsecureChannelCredentials());
        for (const auto &entry : fs::directory_iterator(root / "tmp"))
            if (entry.path().filename().string().rfind("session-", 0) == 0) session = entry.path();
        check(!session.empty(), "missing query session");
    }
    ~Harness() {
        // Always release filesystem gates before joining clients or the service,
        // including assertion failures and service shutdown races.
        for (auto &gate : gates) gate->open();
        if (stopped.valid()) stopped.wait();
        for (auto &call : calls) if (call.valid()) call.wait();
        service.reset();
    }
    std::string submit(const std::string &principal = "reject") {
        return ClusterClient(endpoint, 1000).submit_plan(1, principal, query());
    }
    void terminal(const std::string &id, const std::string &state = "failed") {
        eventually([&] {
            try { return ClusterClient(endpoint, 1000).query_status(id).state == state; }
            catch (const WorkerBusy &) { return false; }
        }, "query did not reach expected terminal state");
    }
    void wait_for_planning(unsigned count) {
        std::unique_lock<std::mutex> lock(mutex);
        check(changed.wait_for(lock, std::chrono::seconds(5), [&] { return planning >= count; }),
            "query did not enter cancellable planning");
    }
    Reply release(const std::string &id, int timeout_ms = 10000) {
        const auto deadline = std::chrono::system_clock::now() + std::chrono::milliseconds(timeout_ms);
        for (;;) {
            grpc::ClientContext context;
            context.set_deadline(deadline);
            wire::QueryId request; request.set_request_id(id);
            Reply reply;
            reply.status = wire::Cluster::NewStub(channel)->ReleaseQuery(&context, request, &reply.ack);
            // Registry contention is independent of cleanup queue capacity. Retry
            // only that pre-admission rejection, within the original RPC budget.
            if (reply.status.error_code() != grpc::StatusCode::RESOURCE_EXHAUSTED ||
                reply.status.error_message() != "query release registry busy; retry the same query" ||
                std::chrono::system_clock::now() >= deadline) return reply;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }

    size_t start(const std::string &id, int timeout_ms = 10000) {
        calls.push_back(std::async(std::launch::async, [this, id, timeout_ms] { return release(id, timeout_ms); }));
        return calls.size() - 1;
    }
    void block_release(const std::string &id, int timeout_ms = 10000) {
        gates.push_back(std::make_unique<FileGate>(session / id / "stage-statistics.txt"));
        const auto call = start(id, timeout_ms);
        eventually([&] {
            if (calls[call].wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
                const auto reply = calls[call].get();
                throw std::runtime_error("release completed before FIFO gate: " +
                    std::to_string(reply.status.error_code()) + " " + reply.status.error_message());
            }
            try { (void)ClusterClient(endpoint, 1000).query_status(id); return false; }
            catch (const std::exception &error) {
                return std::string(error.what()).find("query result release requested") != std::string::npos;
            }
        }, "release did not accept cleanup before the FIFO gate");
    }
    bool unknown(const std::string &id) {
        try { (void)ClusterClient(endpoint, 1000).query_status(id); return false; }
        catch (const std::exception &error) {
            return std::string(error.what()).find("unknown query") != std::string::npos;
        }
    }
};
void restored_history_admission(const fs::path &root) {
    auto journal = std::make_shared<ResultJournal>();
    journal->storage = "s3://fixture/results";
    journal->catalog = "fixture:1";
    journal->restore = [storage = journal->storage](const auto &, const auto &, auto &,
                                                   const fs::path &session, const auto &) {
        const auto directory = session / "result-history";
        fs::create_directory(directory);
        const LogicalSchema schema = {{1, "v", {LogicalTypeId::BigInt}, false}};
        const auto fingerprint = fingerprint_bytes("LEMO_EMPTY_RESULT 1\n" + describe_schema(schema));
        wire::StoredQueryResult record;
        record.set_version(1);
        record.set_storage_root(storage);
        record.set_sealed_empty(true);
        record.set_committed(true);
        record.set_expires_at_ms(durable_metadata::now_ms() + 600000);
        record.set_bytes(fingerprint.bytes);
        record.set_sha256(fingerprint.sha256);
        *record.mutable_result_descriptor() = protobuf::to_wire(ResultDescriptor{"result-test", schema, {}});
        for (unsigned i = 0; i < 1025; ++i) {
            record.set_query_id("q-history-" + std::to_string(i));
            durable_metadata::write(directory / (record.query_id() + ".pb"), record.SerializeAsString());
        }
    };
    Harness host(root, journal);
    const std::string restored = "q-history-1024";
    host.terminal(restored, "succeeded");
    check(host.release(restored, 2000).status.ok(), "history detach failed");
    const auto fresh = host.submit("hold");
    host.wait_for_planning(1);
    ClusterClient client(host.endpoint, 2000);
    check(client.query_artifact(restored).sealed_empty(), "restored result no longer readable");
    check(client.cancel_query(fresh), "history blocked foreground cancellation");
    host.terminal(fresh, "cancelled");
    check(host.release(fresh, 2000).status.ok(), "cancelled query release failed");
    check(host.release(restored, 2000).status.ok(), "repeat history detach failed");
    host.terminal(restored, "succeeded");
}
void concurrent_planning_above_previous_limit(const fs::path &root) {
    Harness host(root);
    std::vector<std::string> ids;
    for (unsigned i = 0; i < 65; ++i) ids.push_back(host.submit("hold"));
    host.wait_for_planning(65);
    ClusterClient client(host.endpoint, 2000);
    for (const auto &id : ids) check(client.cancel_query(id), "running query cancellation rejected");
    for (const auto &id : ids) host.terminal(id, "cancelled");
    // Terminal queries still await explicit release, but no longer own slots.
    const auto next = host.submit();
    host.terminal(next);
    for (const auto &id : ids) check(host.release(id, 2000).status.ok(), "cancelled query cleanup failed");
}
void isolation_and_admission(const fs::path &root) {
    Harness host(root);
    const auto first = host.submit(), second = host.submit();
    host.terminal(first); host.terminal(second);
    host.block_release(first); host.block_release(second);
    for (const auto &call : host.calls)
        check(call.wait_for(std::chrono::milliseconds(0)) == std::future_status::timeout,
            "release replied before blocked cleanup completed");

    const auto active = host.submit("hold"); host.wait_for_planning(1);
    check(ClusterClient(host.endpoint, 500).cancel_query(active), "slow releases blocked query cancellation");
    host.terminal(active, "cancelled");

    const auto timed = host.submit(), queued = host.submit();
    host.terminal(timed); host.terminal(queued);
    fs::create_directories(host.session / timed);
    std::ofstream(host.session / timed / "sentinel") << "queued request must not clean this query";
    // Exercise server admission directly: the SDK's per-process lifecycle
    // budget is smaller than the shared server's 64-entry cleanup queue.
    const auto timed_reply = host.release(timed, 100);
    check(timed_reply.status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
        "queued release did not retain its deferred reply");
    for (unsigned i = 0; i < 63; ++i) host.start(queued);
    eventually([&] {
        const auto reply = host.release(queued, 50);
        return reply.status.error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED &&
            reply.status.error_message() == "query release cleanup queue full; retry the same query";
    }, "cleanup admission did not reject a full queue");
    check(host.release(queued, 200).status.error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED,
        "full cleanup queue did not preserve retryable rejection");
    const auto another = host.submit("hold"); host.wait_for_planning(2);
    check(ClusterClient(host.endpoint, 500).cancel_query(another), "full cleanup queue blocked cancellation");
    host.terminal(another, "cancelled");

    for (auto &gate : host.gates) gate->open();
    for (size_t i = 0; i < host.calls.size(); ++i) {
        auto reply = host.calls[i].get();
        if (i < 2) check(reply.status.ok() && reply.ack.state() == "released", "completed cleanup did not reply success");
    }
    check(host.unknown(first) && host.unknown(second), "successful cleanup retained query registration");
    check(fs::exists(host.session / timed / "sentinel"), "cancelled queued RPC performed cleanup");
    host.terminal(timed);
    ClusterClient(host.endpoint, 1000).release_query(timed);
    ClusterClient(host.endpoint, 1000).release_query(active);
    ClusterClient(host.endpoint, 1000).release_query(another);
}
void failure_retry(const fs::path &root) {
    Harness host(root);
    const auto id = host.submit(); host.terminal(id);
    fs::create_directories(host.session / id);
    std::ofstream(host.session / id / "sentinel") << "preserve until deletion succeeds";
    const auto saved = fs::path(host.session.string() + "-cleanup-fixture");
    fs::rename(host.session, saved);
    fs::create_symlink(host.session.filename(), host.session);
    struct Restore {
        fs::path session, saved;
        ~Restore() { if (fs::is_symlink(session)) { fs::remove(session); fs::rename(saved, session); } }
    } restore{host.session, saved};
    const auto failed = host.release(id);
    check(failed.status.error_code() == grpc::StatusCode::INVALID_ARGUMENT &&
        fs::exists(saved / id / "sentinel"), "failed cleanup changed its error or lost retained files");
    fs::remove(host.session); fs::rename(saved, host.session);
    eventually([&] { return host.unknown(id); }, "failed explicit release did not retry before lease expiry");
    check(!fs::exists(host.session / id), "retried cleanup retained its query directory");
}
void inflight_timeout(const fs::path &root) {
    Harness host(root);
    const auto id = host.submit(); host.terminal(id); host.block_release(id, 100);
    check(host.calls.front().get().status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED,
        "in-flight release ignored the client deadline");
    check(fs::exists(host.session / id), "client timeout discarded blocked cleanup responsibility");
    const auto active = host.submit("hold"); host.wait_for_planning(1);
    check(ClusterClient(host.endpoint, 500).cancel_query(active), "timed-out cleanup blocked cancellation");
    host.terminal(active, "cancelled");
    for (auto &gate : host.gates) gate->open();
    eventually([&] { return host.unknown(id); }, "client timeout rolled back accepted cleanup");
    ClusterClient(host.endpoint, 1000).release_query(active);
}
void shutdown_drain(const fs::path &root) {
    Harness host(root);
    const auto id = host.submit(); host.terminal(id); host.block_release(id);
    host.stopped = std::async(std::launch::async, [&] { host.service.reset(); });
    eventually([&] {
        return host.release(id, 100).status.error_code() == grpc::StatusCode::UNAVAILABLE;
    }, "shutdown admitted new cleanup work");
    check(host.stopped.wait_for(std::chrono::milliseconds(100)) == std::future_status::timeout,
        "shutdown destroyed cleanup owners before accepted work drained");
    for (auto &gate : host.gates) gate->open();
    const auto reply = host.calls.front().get();
    check(reply.status.ok() && reply.ack.state() == "released", "shutdown lost an accepted cleanup completion");
    check(host.stopped.wait_for(std::chrono::seconds(5)) == std::future_status::ready,
        "shutdown did not drain completed cleanup work");
    host.stopped.get();
}
}
int main() {
    const auto root = fs::temp_directory_path() / ("lemo-explicit-release-" + std::to_string(getpid()));
    try {
        restored_history_admission(root / "restored");
        concurrent_planning_above_previous_limit(root / "concurrent");
        isolation_and_admission(root / "isolation");
        failure_retry(root / "failure");
        inflight_timeout(root / "timeout");
        shutdown_drain(root / "shutdown");
        fs::remove_all(root);
        std::cout << "explicit release contracts passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << "\nfixture: " << root << '\n';
        return 1;
    }
}
