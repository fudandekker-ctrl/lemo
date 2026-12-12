#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/transport/client.hpp"
#include "lemo/transport/grpc.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <fstream>
#include <iostream>
#include <sys/resource.h>
#include <vector>

using namespace lemo;
namespace {
using Clock = std::chrono::steady_clock;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
struct FileLimit {
    rlimit original{};
    FileLimit() {
        check(getrlimit(RLIMIT_NOFILE, &original) == 0, "cannot inspect socket descriptor limit");
        if (original.rlim_cur < 4096) {
            auto next = original; next.rlim_cur = std::min<rlim_t>(4096, original.rlim_max);
            check(next.rlim_cur >= 4096 && setrlimit(RLIMIT_NOFILE, &next) == 0,
                "mock needs descriptor limit >=4096 for 1000 client/server socket pairs");
        }
    }
    ~FileLimit() { (void)setrlimit(RLIMIT_NOFILE, &original); }
};
class Probe final : public wire::Worker::CallbackService {
public:
    std::atomic<size_t> requests{0};
    grpc::ServerUnaryReactor *CloseQuery(grpc::CallbackServerContext *context,
        const wire::QueryRequest *request, wire::Ack *response) override {
        ++requests;
        response->set_state(request->query_id() + " " + context->peer());
        auto *reactor = context->DefaultReactor(); reactor->Finish(grpc::Status::OK); return reactor;
    }
};
struct Server {
    std::unique_ptr<grpc::Server> server;
    std::vector<int> ports;
    Server(Probe &probe, size_t count) : ports(count, 0) {
        grpc::ServerBuilder builder;
        for (auto &port : ports)
            builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&probe); server = builder.BuildAndStart();
        check(server && std::all_of(ports.begin(), ports.end(), [](int port) { return port > 0; }),
            "mock server did not bind its distinct local ports");
    }
    ~Server() { if (server) { server->Shutdown(); server->Wait(); } }
};
void reset_cache(size_t capacity) {
    configure_rpc_channel_cache(1);
    (void)transport_detail::channel_for({"127.0.0.1", 1});
    (void)transport_detail::channel_for({"127.0.0.1", 2});
    configure_rpc_channel_cache(capacity);
}
double percentile(std::vector<double> values, double q) {
    std::sort(values.begin(), values.end()); return values.at(static_cast<size_t>((values.size() - 1) * q));
}
size_t run_case(const std::vector<int> &ports, size_t workers, bool retained, unsigned round, std::ostream *csv,
              size_t capacity = 128, size_t requests = 1024) {
    reset_cache(capacity);
    std::vector<Endpoint> endpoints;
    for (size_t i = 0; i < workers; ++i)
        endpoints.push_back({"127.0.0.1", static_cast<uint16_t>(ports.at(i))});
    std::vector<std::shared_ptr<void>> owners;
    if (retained) for (const auto &endpoint : endpoints) owners.push_back(retain_rpc_peer(endpoint));
    std::vector<std::weak_ptr<grpc::Channel>> channels(workers);
    std::vector<std::string> peers(workers);
    std::vector<double> latencies;
    size_t created = 0, peer_changes = 0;
    for (const bool warm : {true, false}) {
        const auto begin = Clock::now();
        const size_t count = warm ? workers : requests;
        for (size_t i = 0; i < count; ++i) {
            const size_t index = i % workers;
            const auto started = Clock::now();
            bool fresh = false;
            {
                // Observe the production cache without retaining a channel
                // across requests. A second lookup in invoke_rpc is a hit.
                const auto before = channels[index].lock();
                auto channel = transport_detail::channel_for(endpoints[index]);
                fresh = channel != before; channels[index] = channel;
            }
            const auto label = "probe-" + std::to_string(index) + "-" + std::to_string(i);
            wire::QueryRequest request; request.set_query_id(label);
            const auto reply = invoke_rpc<wire::Ack, wire::Worker::Stub>(endpoints[index], 3000, request,
                &wire::Worker::Stub::CloseQuery);
            const auto ended = Clock::now();
            const auto prefix = label + " ";
            check(reply.state().compare(0, prefix.size(), prefix) == 0, "RPC mock returned a different request");
            const auto peer = reply.state().substr(prefix.size());
            check(peer.rfind("ipv4:", 0) == 0, "mock did not observe a real IPv4 TCP peer");
            const bool changed = !peers[index].empty() && peer != peers[index];
            peers[index] = peer;
            const double elapsed = std::chrono::duration<double, std::milli>(ended - started).count();
            if (!warm) { created += fresh; peer_changes += changed; latencies.push_back(elapsed); }
            if (csv) *csv << workers << ',' << capacity << ',' << retained << ',' << round << ',' << (warm ? "warm" : "measure")
                << ',' << i << ',' << index << ',' << elapsed << ',' << fresh << ',' << changed << ',' << peer << '\n';
        }
        if (!warm) {
            check(created == (!retained && workers > capacity ? requests : 0), "cyclic cache miss pattern changed");
            std::cout << "CHANNEL_RPC workers=" << workers << " capacity=" << capacity << " retained=" << retained << " round=" << round
                << " requests=" << count << " channel_created=" << created << " peer_changes=" << peer_changes
                << " wall_ms=" << std::chrono::duration<double, std::milli>(Clock::now() - begin).count()
                << " rpc_p50_ms=" << percentile(latencies,.5) << " rpc_p95_ms=" << percentile(latencies,.95) << '\n';
        }
    }
    return peer_changes;
}
}
int main(int argc, char **argv) {
    try {
        const bool functional = argc == 2 && std::string(argv[1]) == "--functional";
        check(argc == 1 || functional, "usage: transport_channel_reuse_test [--functional]");
        const auto capacity = rpc_channel_cache_capacity();
        struct Restore { size_t capacity; ~Restore() { reset_cache(capacity); } } restore{capacity};
        Probe probe;
        if (functional) {
            Server server(probe, 3);
            check(run_case(server.ports, 2, false, 0, nullptr, 2, 6) == 0,
                "cached channels did not reuse their TCP connection");
            check(run_case(server.ports, 3, false, 0, nullptr, 2, 6) > 0,
                "evicted channels did not reconnect through TCP");
            check(run_case(server.ports, 3, true, 0, nullptr, 2, 6) == 0,
                "retained channels did not reuse their TCP connection");
            check(probe.requests == 26, "functional TCP probe request count differs");
            return 0;
        }
        FileLimit descriptors;
        Server server(probe, 1000);
        std::ofstream csv;
        if (const auto *path = lemo::get_environment("LEMO_CHANNEL_RPC_OUTPUT")) {
            csv.open(path); check(bool(csv), "cannot open channel RPC evidence");
            csv << "workers,capacity,retained,round,phase,request,endpoint,elapsed_ms,channel_created,peer_changed,server_peer\n";
        }
        for (unsigned round = 0; round < 3; ++round) for (size_t workers : {size_t(100),size_t(1000)}) {
            if (round % 2) {
                run_case(server.ports, workers, true, round, csv.is_open() ? &csv : nullptr);
                run_case(server.ports, workers, false, round, csv.is_open() ? &csv : nullptr);
            } else {
                run_case(server.ports, workers, false, round, csv.is_open() ? &csv : nullptr);
                run_case(server.ports, workers, true, round, csv.is_open() ? &csv : nullptr);
            }
        }
        check(probe.requests == 6 * (100 + 1000) + 12 * 1024, "mock server request count differs");
        std::cout << "PASS channel RPC: one server, 100/1000 loopback ports, real TCP/gRPC, no Worker SQL\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
