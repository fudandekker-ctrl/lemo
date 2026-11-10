#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include <csignal>
#include <chrono>
#include <thread>
#include <iostream>
namespace {
volatile std::sig_atomic_t stopping = 0;
void stop(int) { stopping = 1; }
}
// Raw Worker RPC fixture for unit/fault tests; not a production deployment entry.
int main(int argc, char **argv) {
    try {
        if(argc==3 && std::string(argv[1])=="capacity") {
            cspark::NetworkClient client(cspark::Endpoint::parse(argv[2]),1500);
            const auto capacity=client.capacity(client.health());
            std::cout<<"{\"slots\":"<<capacity.slots<<",\"running\":"<<capacity.running
                     <<",\"queued\":"<<capacity.queued<<"}\n";
            return 0;
        }
        if ((argc != 5 && argc != 6) || std::string(argv[1]) != "serve")
            throw std::invalid_argument("worker fixture expects serve HOST PORT ROOT [ADVERTISE]");
        size_t consumed = 0;
        const auto port = std::stoul(argv[3], &consumed);
        if (consumed != std::string(argv[3]).size() || port > 65535) throw std::invalid_argument("invalid fixture port");
        auto worker = std::make_unique<cspark::WorkerServer>(cspark::Endpoint{argv[2], static_cast<uint16_t>(port)}, argc == 6 ? argv[5] : argv[2], argv[4]);
        std::signal(SIGINT, stop); std::signal(SIGTERM, stop);
        worker->start();
        std::cout << "worker=" << worker->endpoint().str() << std::endl;
        while (!stopping) std::this_thread::sleep_for(std::chrono::milliseconds(50));
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
