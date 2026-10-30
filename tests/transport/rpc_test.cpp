#include "../rpc_fixture.hpp"
#include "../../src/transport/grpc_detail.hpp"
#include "cspark/transport/client.hpp"
#include "cspark/transport/server.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <fstream>
#include <future>
#include <iostream>
#include <thread>
#include <vector>
#include <unistd.h>

using namespace cspark;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
namespace {
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void wait_for(const std::function<bool()> &predicate) {
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (!predicate()) {
        check(std::chrono::steady_clock::now() < deadline, "test state wait expired");
        std::this_thread::sleep_for(1ms);
    }
}
class HeldService : public wire::Worker::CallbackService {
    struct Pending { grpc::ServerUnaryReactor *reactor; wire::ProfileResponse *response; };
    std::mutex mutex_;
    std::vector<Pending> pending_;
public:
    grpc::ServerUnaryReactor *Profile(grpc::CallbackServerContext *context,
        const wire::TaskRequest *, wire::ProfileResponse *response) override {
        auto *reactor = context->DefaultReactor();
        std::lock_guard<std::mutex> lock(mutex_); pending_.push_back({reactor, response}); return reactor;
    }
    grpc::ServerUnaryReactor *CancelTask(grpc::CallbackServerContext *context,
        const wire::TaskRequest *, wire::Ack *response) override {
        auto *reactor = context->DefaultReactor(); response->set_state("accepted"); reactor->Finish(grpc::Status::OK); return reactor;
    }
    size_t pending() { std::lock_guard<std::mutex> lock(mutex_); return pending_.size(); }
    void release() {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto &call : pending_) { call.response->set_json("done"); call.reactor->Finish(grpc::Status::OK); }
        pending_.clear();
    }
};
std::future<std::string> async_profile(const Endpoint &endpoint, int timeout = 10000) {
    auto reply = std::make_shared<std::promise<std::string>>();
    auto result = reply->get_future();
    invoke_rpc_async<wire::ProfileResponse, wire::Worker::Stub>(endpoint, timeout, wire::TaskRequest{},
        [](auto &stub, auto *context, auto *request, auto *response, auto done) {
            stub.async()->Profile(context, request, response, std::move(done));
        }, [reply](wire::ProfileResponse response, std::exception_ptr error) {
            if (error) reply->set_exception(error); else reply->set_value(response.json());
        });
    return result;
}
void asynchronous_isolation(const fs::path &root, const Endpoint &healthy) {
    HeldService held;
    NetworkServer server({"127.0.0.1", 0}, "127.0.0.1", root / "async");
    server.add_service(&held); server.start();
    std::vector<std::future<std::string>> pending;
    try {
        for (unsigned i = 0; i < 128; ++i) pending.push_back(async_profile(server.endpoint()));
        wait_for([&] { return held.pending() == 128; });
        bool busy = false;
        try { (void)async_profile(server.endpoint()); } catch (const WorkerBusy &) { busy = true; }
        check(busy, "per-peer admission did not reject before send");
        check(RpcClient(healthy).health().size() > 0, "slow peer exhausted unrelated peer admission");
        auto reply = std::make_shared<std::promise<std::string>>(); auto result = reply->get_future();
        invoke_rpc_async<wire::Ack, wire::Worker::Stub>(server.endpoint(), 1000, wire::TaskRequest{},
            [](auto &stub, auto *context, auto *request, auto *response, auto done) {
                stub.async()->CancelTask(context, request, response, std::move(done));
            }, [reply](wire::Ack response, std::exception_ptr error) {
                if (error) reply->set_exception(error); else reply->set_value(response.state());
            }, transport_detail::RpcClass::Lifecycle);
        check(result.get() == "accepted", "ordinary calls blocked lifecycle stream/admission");
        check((invoke_rpc<wire::Ack, wire::Worker::Stub>(server.endpoint(), 1000, wire::TaskRequest{},
            &wire::Worker::Stub::CancelTask, transport_detail::RpcClass::Lifecycle).state() == "accepted"),
            "synchronous lifecycle adapter used ordinary admission");
        held.release();
        for (auto &reply : pending) check(reply.get() == "done", "async responses changed");
        auto expired = async_profile(server.endpoint(), 50);
        wait_for([&] { return held.pending() == 1; });
        bool timeout = false;
        try { expired.get(); } catch (const NetworkError &) { timeout = true; }
        check(timeout, "async deadline did not complete");
        held.release();
        auto next = async_profile(server.endpoint());
        wait_for([&] { return held.pending() == 1; }); held.release();
        check(next.get() == "done", "deadline leaked admission");
    } catch (...) { held.release(); server.stop(); server.join(); throw; }
    server.stop(); server.join();
    std::vector<std::shared_ptr<void>> permits;
    for (uint16_t peer = 1; peer <= 32; ++peer)
        for (unsigned i = 0; i < 128; ++i)
            permits.push_back(transport_detail::admit_rpc({"budget-fixture", peer}, transport_detail::RpcClass::Control));
    bool full = false;
    try { (void)transport_detail::admit_rpc({"budget-fixture", 33}, transport_detail::RpcClass::Control); }
    catch (const WorkerBusy &) { full = true; }
    check(full, "process-wide admission did not bound cross-peer calls");
    auto lifecycle = transport_detail::admit_rpc({"budget-fixture", 33}, transport_detail::RpcClass::Lifecycle);
    permits.clear();
    check(bool(transport_detail::admit_rpc({"budget-fixture", 33}, transport_detail::RpcClass::Control)),
        "released cross-peer permits were not reusable");
}
}
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-grpc-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        std::atomic<unsigned> mutations{0}, held{0}, busy{0};
        std::mutex gate_mutex; std::condition_variable gate; bool release = false;
        auto server = std::make_unique<NetworkServer>(Endpoint{"127.0.0.1", 0}, "127.0.0.1", root / "server");
        auto echo = std::make_unique<test_rpc::EchoService>(*server,
            [&](const std::string &value) {
                if (value == "mutate") { ++mutations; std::this_thread::sleep_for(150ms); }
                if (value == "hold") {
                    ++held; std::unique_lock<std::mutex> lock(gate_mutex);
                    gate.wait(lock, [&] { return release; });
                }
                return value;
            });
        server->start();
        const auto endpoint = server->endpoint();
        check(rpc_channel_cache_capacity()==128,"default channel cache capacity changed");
        configure_rpc_channel_cache(2);
        auto retained=transport_detail::channel_for(endpoint);
        (void)transport_detail::channel_for(endpoint,true);
        (void)transport_detail::channel_for({"127.0.0.1",1});
        check(transport_detail::channel_for(endpoint)!=retained,"channel cache did not evict least recently used entry");
        grpc::ClientContext context;context.set_deadline(std::chrono::system_clock::now()+3s);
        wire::HealthResponse identity;
        check(wire::Transport::NewStub(retained)->Health(&context,wire::Empty{},&identity).ok() && identity.incarnation()==server->incarnation(),
            "eviction invalidated a retained channel");
        configure_rpc_channel_cache(128);
        bool invalid_capacity=false;
        try {configure_rpc_channel_cache(0);}catch(const std::invalid_argument &){invalid_capacity=true;}
        check(invalid_capacity && rpc_channel_cache_capacity()==128,"invalid cache capacity changed configuration");
        const auto serial_started = std::chrono::steady_clock::now();
        std::cerr << "START 60000 serial RPCs\n";
        for (unsigned i = 0; i < 60000; ++i)
            check(FixtureClient(endpoint).health() == server->incarnation(), "health changed");
        check(server->connection_stats().requests == 60001, "serial calls lost");
        std::cerr << "PASS 60000 serial RPCs ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - serial_started).count() << '\n';
        asynchronous_isolation(root, endpoint);
        std::vector<std::future<void>> callers;
        for (unsigned i = 0; i < 16; ++i) callers.push_back(std::async(std::launch::async, [&, i] {
            for (unsigned j = 0; j < 100; ++j) {
                const auto text = std::to_string(i) + ":" + std::to_string(j);
                check(FixtureClient(endpoint, 3000).service(text) == text, "concurrent responses crossed");
            }
        }));
        for (auto &future : callers) future.get();
        bool expired = false;
        const auto begin = std::chrono::steady_clock::now();
        try { FixtureClient(endpoint, 40).service("mutate"); } catch (const NetworkError &) { expired = true; }
        check(expired && std::chrono::steady_clock::now() - begin < 1s, "deadline not enforced");
        wait_for([&] { return mutations.load() == 1 && server->connection_stats().active == 0; });
        check(FixtureClient(endpoint).service("next") == "next" && mutations == 1, "unknown result replayed");
        callers.clear();
        for (unsigned i = 0; i < 40; ++i) callers.push_back(std::async(std::launch::async, [&] {
            try { check(FixtureClient(endpoint, 3000).service("hold") == "hold", "queued call changed"); }
            catch (const WorkerBusy &) { ++busy; }
        }));
        try { wait_for([&] { return held.load() == 6 && busy.load() > 0; }); }
        catch (...) {
            { std::lock_guard<std::mutex> lock(gate_mutex); release = true; }
            gate.notify_all(); throw;
        }
        auto cancellation=cspark::invoke_rpc<wire::Ack,wire::Worker::Stub>(endpoint,500,wire::TaskRequest{},&wire::Worker::Stub::CancelTask);
        check(cancellation.state()=="accepted","ordinary queue starvation blocked lifecycle RPC");
        { std::lock_guard<std::mutex> lock(gate_mutex); release = true; }
        gate.notify_all();
        for (auto &future : callers) future.get();
        check(busy > 0 && held <= 38, "dispatch queue was not bounded");
        const auto source = root / "source";
        { std::ofstream out(source); out << std::string(200000, 'x'); }
        server->publish("payload", source);
        FixtureClient(endpoint, 3000).download("payload", 200000, root / "download");
        check(fs::file_size(root / "download") == 200000, "artifact changed");
        const auto unavailable = [&](const std::string &key) {
            bool rejected=false;
            try {FixtureClient(endpoint).download(key,200000,root/(key+"-download"));}
            catch (const NetworkError &error) {rejected=std::string(error.what()).find("unknown or retired artifact")!=std::string::npos;}
            check(rejected,"failed publication exposed an artifact");
        };
        bool rejected=false;
        try {server->publish_batch({{"batch-conflict",source},{"payload",source}});}
        catch (const std::exception &) {rejected=true;}
        check(rejected,"batch overwrote an existing artifact");unavailable("batch-conflict");
        rejected=false;
        try {server->publish_batch({{"batch-missing",source},{"batch-last",root/"missing"}});}
        catch (const std::exception &) {rejected=true;}
        check(rejected,"batch accepted a missing later file");unavailable("batch-missing");
        rejected=false;
        try {server->publish_batch({{"batch-duplicate",source},{"batch-duplicate",source}});}
        catch (const std::exception &) {rejected=true;}
        check(rejected,"batch accepted duplicate keys");unavailable("batch-duplicate");
        server->publish_batch({{"batch-first",source},{"batch-second",source}});
        for (const auto &key : {"payload","batch-first","batch-second"}) {
            FixtureClient(endpoint).download(key,200000,root/(std::string(key)+"-verified"));
            check(fs::file_size(root/(std::string(key)+"-verified"))==200000,"batch changed existing or new artifact");
        }
        check(server->erase_artifacts("batch-"),"batch artifacts did not retire");
        unavailable("batch-first");unavailable("batch-second");
        for (unsigned i = 0; i < 128; ++i) {
            FixtureClient(endpoint, 3000).download("payload", 200000, root / "repeated");
            check(fs::file_size(root / "repeated") == 200000, "repeated download changed bytes");
            fs::remove(root / "repeated");
        }
        unsigned checks = 0; bool cancelled = false;
        try { FixtureClient(endpoint, 3000).download("payload", 200000, root / "cancelled",
            [&] { if (++checks == 3) throw std::runtime_error("cancel"); }); }
        catch (const std::runtime_error &) { cancelled = true; }
        check(cancelled && !fs::exists(root / "cancelled") && !fs::exists(root / "cancelled.download"), "partial artifact leaked");
        bool local_failure = false;
        try { FixtureClient(endpoint).download("payload", 200000, source); }
        catch (const NetworkError &) { throw std::runtime_error("local destination error became remote failure"); }
        catch (const std::runtime_error &) { local_failure = true; }
        check(local_failure, "existing local destination was overwritten");
        bool mismatch = false;
        try { FixtureClient(endpoint, 3000).download("payload", 1, root / "wrong-size"); }
        catch (const NetworkError &error) { mismatch = std::string(error.what()).find("artifact size mismatch") != std::string::npos; }
        check(mismatch && !fs::exists(root / "wrong-size.download"), "size mismatch accepted");
        const auto container = root / "container";
        { std::ofstream out(container, std::ios::binary); out << "PREFIX" << std::string(140000, 'b') << "SUFFIX"; }
        bool invalid_batch = false;
        try { server->publish_segments({{"segment-not-visible",container,6,140000},
            {"segment-invalid",container,UINT64_MAX,1}}); }
        catch (const std::exception &) { invalid_batch = true; }
        check(invalid_batch,"invalid segment batch accepted"); unavailable("segment-not-visible");
        invalid_batch = false;
        try { server->publish_segments({{"segment-not-visible",container,6,140000},
            {"payload",container,6,140000}}); }
        catch (const std::exception &) { invalid_batch = true; }
        check(invalid_batch,"conflicting segment batch accepted"); unavailable("segment-not-visible");
        server->publish_segments({{"middle",container,6,140000},{"empty-segment",container,140012,0}});
        RpcClient(server->endpoint()).download("middle", 140000, root / "middle");
        { std::ifstream in(root / "middle", std::ios::binary);
          const std::string bytes((std::istreambuf_iterator<char>(in)), {});
          check(bytes == std::string(140000,'b'), "segment download exposed neighboring payloads"); }
        RpcClient(server->endpoint()).download("empty-segment", 0, root / "empty-segment");
        check(fs::file_size(root / "empty-segment") == 0, "empty segment changed size");
        for (const auto &bounds : {std::pair<uint64_t,uint64_t>{140013,0}, {6,140007}, {UINT64_MAX,2}}) {
            bool invalid = false;
            try { server->publish_segment("invalid", container, bounds.first, bounds.second); }
            catch (const std::exception &) { invalid = true; }
            check(invalid, "invalid segment registration accepted");
        }
        checks = 0; cancelled = false;
        try { RpcClient(server->endpoint()).download("middle", 140000, root / "cancelled-segment",
            [&] { if (++checks == 3) throw std::runtime_error("cancel"); }); }
        catch (const std::runtime_error &) { cancelled = true; }
        check(cancelled && !fs::exists(root / "cancelled-segment.download"), "cancelled segment leaked staging");
        fs::resize_file(container, 10);
        bool segment_unavailable = false;
        try { RpcClient(server->endpoint()).download("middle", 140000, root / "truncated-segment"); }
        catch (const std::exception &) { segment_unavailable = true; }
        check(segment_unavailable && !fs::exists(root / "truncated-segment"), "truncated container served partial block");
        wait_for([&] { return server->erase_artifacts("middle"); });
        segment_unavailable = false;
        try { RpcClient(server->endpoint()).download("middle", 140000, root / "retired-segment"); }
        catch (const std::exception &) { segment_unavailable = true; }
        check(segment_unavailable, "retired segment remained readable");
        // Four stalled data streams must not occupy the control dispatch pool.
        const auto sparse = root / "sparse";
        { std::ofstream out(sparse); out.seekp(512LL * 1024 * 1024 - 1); out.put('\0'); }
        server->publish("sparse", sparse);
        auto stub = wire::Transport::NewStub(grpc::CreateChannel(endpoint.str(), grpc::InsecureChannelCredentials()));
        std::vector<std::unique_ptr<grpc::ClientContext>> contexts;
        std::vector<std::unique_ptr<grpc::ClientReader<wire::ArtifactChunk>>> readers;
        for (unsigned i = 0; i < 4; ++i) {
            contexts.push_back(std::make_unique<grpc::ClientContext>());
            contexts.back()->set_deadline(std::chrono::system_clock::now() + 10s);
            wire::ArtifactRequest request; request.set_key("sparse"); request.set_expected_bytes(512ULL * 1024 * 1024);
            readers.push_back(stub->Download(contexts.back().get(), request));
            wire::ArtifactChunk chunk;
            check(readers.back()->Read(&chunk), "file stream did not start");
        }
        check(!server->erase_artifacts("sparse"), "active file readers ignored");
        check(FixtureClient(endpoint, 500).health() == server->incarnation(), "data blocked control traffic");
        for (auto &context : contexts) context->TryCancel();
        for (auto &reader : readers) check(!reader->Finish().ok(), "cancelled stream succeeded");
        wait_for([&] { return server->connection_stats().active_files == 0; });
        check(server->erase_artifacts("sparse"), "file readers failed to drain");
        std::cerr << "PASS concurrency, deadlines, admission, file isolation and cancellation\n";
        // join must also drain artifact-owner callbacks before its caller can
        // destroy that owner's state (gRPC OnDone alone is insufficient).
        {
            std::promise<void> entered, release_cleanup;
            auto entered_future = entered.get_future();
            auto release_future = release_cleanup.get_future().share();
            NetworkServer closing({"127.0.0.1", 0}, "127.0.0.1", root / "closing");
            closing.set_artifact_drained_handler([&](const std::string &) {
                entered.set_value(); release_future.wait();
            });
            closing.publish("held", sparse); closing.start();
            auto closing_stub = wire::Transport::NewStub(grpc::CreateChannel(closing.endpoint().str(), grpc::InsecureChannelCredentials()));
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + 10s);
            wire::ArtifactRequest request; request.set_key("held"); request.set_expected_bytes(512ULL * 1024 * 1024);
            auto reader = closing_stub->Download(&context, request);
            wire::ArtifactChunk chunk;
            check(reader->Read(&chunk) && !closing.erase_artifacts("held"), "closing stream did not hold artifact");
            auto shutdown = std::async(std::launch::async, [&] { closing.stop(); closing.join(); });
            try {
                check(entered_future.wait_for(3s) == std::future_status::ready, "cleanup callback did not start");
                check(shutdown.wait_for(30ms) == std::future_status::timeout, "join returned before owner cleanup");
            } catch (...) { release_cleanup.set_value(); shutdown.wait(); throw; }
            release_cleanup.set_value(); shutdown.get();
            check(!reader->Finish().ok() && closing.connection_stats().active_files == 0, "shutdown did not drain stream");
        }
        std::cerr << "PASS shutdown owner cleanup barrier\n";
        // Reconnection preserves the new process incarnation without implicit business replay.
        stub.reset(); echo.reset(); server.reset();
        NetworkServer replacement(endpoint, endpoint.host, root / "replacement"); replacement.start();
        check(FixtureClient(endpoint, 3000).health() == replacement.incarnation(), "channel failed to reconnect");
        replacement.stop(); replacement.join();
        fs::remove_all(root);
        std::cout << "PASS gRPC unary/concurrency/deadline/unknown-result/file-isolation/cancellation/restart\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << " root=" << root << '\n'; return 1;
    }
}
