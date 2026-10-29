#include "cspark/transport/client.hpp"
#include "cspark/transport/server.hpp"
#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <memory>
#include <poll.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace cspark;
namespace fs = std::filesystem;
using namespace std::chrono_literals;
namespace {
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
void receive(int fd, char *p, size_t n) {
    while (n) { auto got = recv(fd, p, n, 0); check(got > 0, "test peer stream ended"); p += got; n -= size_t(got); }
}
int connect_raw(Endpoint ep) {
    int fd = socket(AF_INET, SOCK_STREAM, 0); check(fd >= 0, "test socket");
    sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_port = htons(ep.port);
    check(inet_pton(AF_INET, ep.host.c_str(), &addr.sin_addr) == 1 &&
          connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0, "test connect");
    return fd;
}
void wait_for(const std::function<bool()> &predicate) {
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (!predicate()) { check(std::chrono::steady_clock::now() < deadline, "test state wait expired"); std::this_thread::sleep_for(1ms); }
}
void partial_response(const fs::path &) {
    int listener = socket(AF_INET, SOCK_STREAM, 0); check(listener >= 0, "test listener");
    sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    check(bind(listener, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0 && listen(listener, 4) == 0, "test bind");
    socklen_t length = sizeof(addr); getsockname(listener, reinterpret_cast<sockaddr *>(&addr), &length);
    Endpoint ep{"127.0.0.1", ntohs(addr.sin_port)};
    std::atomic<unsigned> actions{0}, connections{0};
    auto server = std::async(std::launch::async, [&] {
        for (unsigned i = 0; i < 2; ++i) {
            pollfd event{listener, POLLIN, 0}; check(poll(&event, 1, 3000) > 0, "missing explicit RPC");
            int fd = accept(listener, nullptr, nullptr); check(fd >= 0, "test accept"); ++connections;
            char header[13]; receive(fd, header, sizeof(header));
            uint64_t size = 0; for (unsigned j = 5; j < 13; ++j) size = (size << 8) | uint8_t(header[j]);
            check(size < 100, "test request too large"); std::string payload(size, '\0'); receive(fd, payload.data(), size);
            check(header[4] == 1 && payload == "CSPARK_RPC_REUSE 1", "missing read-only capability probe");
            header[4] = 0;
            check(send(fd, header, sizeof(header), 0) == sizeof(header) &&
                  send(fd, payload.data(), payload.size(), 0) == static_cast<ssize_t>(payload.size()), "test capability send");
            receive(fd, header, sizeof(header));
            size = 0; for (unsigned j = 5; j < 13; ++j) size = (size << 8) | uint8_t(header[j]);
            check(header[4] == 6 && size < 100, "missing explicit business request");
            payload.resize(size); receive(fd, payload.data(), size); ++actions;
            char response[15] = {'C','S','P','1',0,0,0,0,0,0,0,0,8,'o','k'};
            if (i) response[12] = 2;
            check(send(fd, response, sizeof(response), 0) == sizeof(response), "test response send"); close(fd);
        }
    });
    bool failed = false;
    try { RpcClient(ep).service("mutate"); } catch (const NetworkError &) { failed = true; }
    check(failed && actions == 1 && connections == 1, "unknown result was replayed or hidden");
    check(RpcClient(ep).service("next") == "ok", "partial stream returned to pool");
    server.get(); close(listener);
    check(actions == 2 && connections == 2, "connection failure changed action multiplicity");
}
} // namespace
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-rpc-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        std::atomic<unsigned> entered{0}; std::mutex gate_mutex; std::condition_variable gate; bool release = false;
        auto owned_server = std::make_unique<NetworkServer>(Endpoint{"127.0.0.1", 0}, "127.0.0.1", root / "server", [&](const std::string &value) {
            if (value == "hold") {
                ++entered; std::unique_lock<std::mutex> lock(gate_mutex); gate.wait(lock, [&] { return release; });
            }
            return value;
        });
        auto &server = *owned_server;
        server.start();
        // More requests than the host ephemeral range, with real client/server
        // counters proving reuse rather than accepting a lucky short-conn run.
        for (unsigned i = 0; i < 60000; ++i) check(RpcClient(server.endpoint()).health() == server.incarnation(), "health changed");
        auto stats = server.connection_stats(); check(stats.accepted == 1 && stats.requests == 60000, "serial RPC did not reuse exactly one connection");
        std::cerr << "PASS RPC serial reuse 60000\n";
        std::vector<std::future<void>> callers;
        for (unsigned i = 0; i < 16; ++i) callers.push_back(std::async(std::launch::async, [&, i] {
            for (unsigned j = 0; j < 100; ++j) {
                const auto value = std::to_string(i) + ":" + std::to_string(j);
                check(RpcClient(server.endpoint(), 3000).service(value) == value, "concurrent responses crossed streams");
            }
        }));
        for (auto &f : callers) f.get();
        check(server.connection_stats().accepted <= 4, "per-peer channel bound exceeded");
        std::cerr << "PASS RPC concurrent isolation\n";
        callers.clear();
        for (unsigned i = 0; i < 4; ++i) callers.push_back(std::async(std::launch::async, [&] {
            check(RpcClient(server.endpoint(), 3000).service("hold") == "hold", "held RPC changed");
        }));
        wait_for([&] { return entered == 4; }); bool bounded = false;
        try { RpcClient(server.endpoint(), 30).service("never sent"); } catch (const WorkerBusy &) { bounded = true; }
        std::cerr << "PASS RPC bounded busy acquisition; entering fork\n";
        const auto busy_child = fork(); check(busy_child >= 0, "busy test fork");
        if (!busy_child) {
            try { _exit(RpcClient(server.endpoint(), 1000).health() == server.incarnation() ? 0 : 1); }
            catch (...) { _exit(2); }
        }
        int busy_status = 0;
        check(waitpid(busy_child, &busy_status, 0) == busy_child && WIFEXITED(busy_status) && WEXITSTATUS(busy_status) == 0,
              "child inherited parent busy channels");
        { std::lock_guard<std::mutex> lock(gate_mutex); release = true; } gate.notify_all();
        for (auto &f : callers) f.get();
        check(bounded, "busy pool did not enforce bounded acquisition");
        std::cerr << "PASS RPC busy fork isolation\n";
        const auto before_idle = server.connection_stats().requests;
        std::vector<int> idle;
        for (unsigned i = 0; i < 24; ++i) idle.push_back(connect_raw(server.endpoint()));
        wait_for([&] { return server.connection_stats().idle >= 24; });
        check(RpcClient(server.endpoint()).health() == server.incarnation(), "idle channels monopolized RPC handlers");
        check(server.connection_stats().requests == before_idle + 1, "pool timeout sent business request");
        for (auto fd : idle) close(fd);
        std::cerr << "PASS RPC idle handler isolation\n";
        // A child must not borrow the parent's cached stream or inherited locks.
        const auto before_fork = server.connection_stats().accepted;
        const auto pid = fork(); check(pid >= 0, "test fork");
        if (!pid) {
            try { const auto ok = RpcClient(server.endpoint(), 3000).health() == server.incarnation(); _exit(ok ? 0 : 1); }
            catch (...) { _exit(2); }
        }
        int status = 0; check(waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0, "child reused inherited RPC state");
        check(server.connection_stats().accepted == before_fork + 1, "child did not create its own channel");
        check(RpcClient(server.endpoint()).health() == server.incarnation(), "child damaged parent channel");
        // An artifact holds its pooled connection until its complete body is
        // consumed; failed/cancelled streams must never return to the pool.
        const auto source = root / "source"; { std::ofstream out(source); out << std::string(200000, 'x'); }
        server.publish("payload", source);
        RpcClient(server.endpoint()).download("payload", 200000, root / "download");
        check(fs::file_size(root / "download") == 200000, "artifact bytes changed");
        for (const uint64_t expected : {199999ULL,200001ULL}) {
            const auto destination=root/("length-mismatch-"+std::to_string(expected));
            bool remote_failure=false;
            try {RpcClient(server.endpoint()).download("payload",expected,destination);}
            catch (const NetworkError &error) {remote_failure=std::string(error.what()).find("artifact size mismatch")!=std::string::npos;}
            check(remote_failure && !fs::exists(destination) && !fs::exists(destination.string()+".download"),
                "remote length mismatch lost its failure type or created partial output");
        }
        bool local_failure=false;
        try {RpcClient(server.endpoint()).download("payload",200000,source);}
        catch (const NetworkError &) {throw std::runtime_error("local destination error became a remote read failure");}
        catch (const std::runtime_error &) {local_failure=true;}
        check(local_failure,"existing local destination was overwritten");
        const auto unavailable = [&](const std::string &key) {
            bool rejected=false;
            try {RpcClient(server.endpoint()).download(key,200000,root/(key+"-download"));}
            catch (const NetworkError &error) {rejected=std::string(error.what()).find("unknown or retired artifact")!=std::string::npos;}
            check(rejected,"failed publication exposed an artifact");
        };
        bool rejected=false;
        try {server.publish_batch({{"batch-conflict",source},{"payload",source}});}
        catch (const std::exception &) {rejected=true;}
        check(rejected,"batch overwrote an existing artifact");unavailable("batch-conflict");
        rejected=false;
        try {server.publish_batch({{"batch-missing",source},{"batch-last",root/"missing"}});}
        catch (const std::exception &) {rejected=true;}
        check(rejected,"batch accepted a missing later file");unavailable("batch-missing");
        rejected=false;
        try {server.publish_batch({{"batch-duplicate",source},{"batch-duplicate",source}});}
        catch (const std::exception &) {rejected=true;}
        check(rejected,"batch accepted duplicate keys");unavailable("batch-duplicate");
        server.publish_batch({{"batch-first",source},{"batch-second",source}});
        for (const auto &key : {"payload","batch-first","batch-second"}) {
            RpcClient(server.endpoint()).download(key,200000,root/(std::string(key)+"-verified"));
            check(fs::file_size(root/(std::string(key)+"-verified"))==200000,"batch changed existing or new artifact");
        }
        check(server.erase_artifacts("batch-"),"batch artifacts did not retire");
        unavailable("batch-first");unavailable("batch-second");
        const auto before_downloads = server.connection_stats().accepted;
        for (unsigned i = 0; i < 128; ++i) {
            RpcClient(server.endpoint()).download("payload", 200000, root / "repeated");
            check(fs::file_size(root / "repeated") == 200000, "repeated download changed bytes");
            fs::remove(root / "repeated");
        }
        check(server.connection_stats().accepted <= before_downloads + 1,
              "serial file downloads created a connection per artifact");
        unsigned checks = 0; bool cancelled = false;
        try { RpcClient(server.endpoint()).download("payload", 200000, root / "cancelled", [&] { if (++checks == 3) throw std::runtime_error("cancel"); }); }
        catch (const std::runtime_error &) { cancelled = true; }
        check(cancelled && !fs::exists(root / "cancelled") && !fs::exists(root / "cancelled.download"), "cancelled stream leaked partial artifact");
        bool wrong_size = false;
        try { RpcClient(server.endpoint()).download("payload", 1, root / "wrong-size"); }
        catch (const std::exception &) { wrong_size = true; }
        check(wrong_size && !fs::exists(root / "wrong-size"), "wrong artifact size was accepted");
        RpcClient(server.endpoint()).download("payload", 200000, root / "after-error");
        check(fs::file_size(root / "after-error") == 200000, "failed file stream returned to pool");
        check(RpcClient(server.endpoint()).service("after-file") == "after-file", "file stream contaminated metadata channel");
        std::cerr << "PASS RPC file isolation\n";
        partial_response(root);
        const auto endpoint = server.endpoint(); owned_server.reset();
        NetworkServer replacement({endpoint.host, endpoint.port}, endpoint.host, root / "replacement"); replacement.start();
        check(RpcClient(endpoint).health() == replacement.incarnation(), "stale channel crossed server restart");
        replacement.stop(); replacement.join();
        {
            NetworkServer limited({"127.0.0.1", 0}, "127.0.0.1", root / "bounded"); limited.start();
            std::vector<int> clients;
            for (unsigned i = 0; i < 160; ++i) clients.push_back(connect_raw(limited.endpoint()));
            wait_for([&] { return limited.connection_stats().active == 128; });
            check(limited.connection_stats().accepted == 128, "server connection bound exceeded");
            for (auto fd : clients) close(fd);
            wait_for([&] { return limited.connection_stats().active == 0; });
        }
        {
            // Burst-connect more peers than the legacy 128-connection ceiling.
            NetworkServer large({"127.0.0.1",0},"127.0.0.1",root/"large",{},ServerOptions{512,64,6,512});large.start();
            std::vector<int> clients;
            for (unsigned i=0;i<320;++i) clients.push_back(connect_raw(large.endpoint()));
            wait_for([&]{return large.connection_stats().idle==clients.size();});
            for (auto fd:clients) {
                timeval timeout{3,0};setsockopt(fd,SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof(timeout));
                const char frame[13]={'C','S','P','1',1,0,0,0,0,0,0,0,0};
                check(send(fd,frame,sizeof(frame),0)==sizeof(frame),"large peer request send");
                char response[13];receive(fd,response,sizeof(response));uint64_t bytes=0;
                for (unsigned j=5;j<13;++j) bytes=(bytes<<8)|uint8_t(response[j]);
                check(response[4]==0 && bytes==large.incarnation().size(),"large peer response changed");
                std::string body(bytes,'\0');receive(fd,body.data(),body.size());check(body==large.incarnation(),"large peer session changed");
            }
            check(large.connection_stats().accepted==320 && large.connection_stats().requests==320,"large peer connections were rejected or duplicated");
            for (auto fd:clients) close(fd);
            wait_for([&]{return large.connection_stats().active==0;});
        }
        fs::remove_all(root);
        std::cout << "PASS bounded RPC reuse: 60000 serial calls, concurrent isolation, idle fairness, fork, unknown result, streaming and restart\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << " root=" << root << '\n'; return 1; }
}
