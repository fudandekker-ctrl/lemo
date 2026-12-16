#include "lemo/worker/registration.hpp"
#include <atomic>
#include <csignal>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <thread>

// Real Worker and registration, with fault injection confined to this process.
int main(int argc, char **argv) {
    if (argc != 5 || std::string(argv[1]) != "worker" || std::string(argv[3]) != "127.0.0.1:0") return 2;
    const std::filesystem::path root(argv[4]);
    lemo::WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", root);
    worker.start();
    lemo::WorkerRegistration registration(lemo::Endpoint::parse(argv[2]), worker);
    std::cout << "worker=" << worker.endpoint().str() << " id=" << worker.worker_id()
              << " incarnation=" << worker.incarnation() << std::endl;
    std::thread arm([&] {
        while (!std::filesystem::exists(root / "arm-replacement"))
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        // The parent sends no query until the hook is installed. Earlier fixture
        // setup retains the production status notification callback unchanged.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (true) {
            const auto inventory = worker.inventory_value();
            if (inventory.registration_ready && inventory.active_attempts.empty()) break;
            if (std::chrono::steady_clock::now() >= deadline) {
                std::ofstream(root / "replacement-arm-error") << "Worker is not idle and registered\n";
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        const auto held = std::make_shared<std::atomic<bool>>(false);
        const auto notify = std::make_shared<lemo::WorkerServer::TaskStatusCallback>();
        const auto arming_thread = std::this_thread::get_id();
        *notify = worker.set_task_status_callback([root, held, notify, arming_thread](const lemo::TaskStatusUpdate &update) {
            if (*notify) (*notify)(update);
            // Installing a callback may replay an earlier unacknowledged notice.
            // Only a subsequent execution-thread transition is the fault gate.
            if (std::this_thread::get_id() == arming_thread) return;
            if (update.state != "running" || held->exchange(true)) return;
            // start_next_locked has selected the real Attempt; execution cannot
            // race past this synchronous callback into a successful result.
            std::ofstream evidence(root / "replacement-running.json");
            evidence << "{\"query_id\":" << std::quoted(update.identity.query_id)
                     << ",\"stage_id\":" << update.identity.stage_id
                     << ",\"task_id\":" << update.identity.task_id
                     << ",\"attempt_id\":" << update.identity.attempt_id
                     << ",\"state\":\"running\"}\n";
            evidence.close();
            std::raise(SIGSTOP);
        });
        std::ofstream(root / "replacement-armed") << "ready\n";
    });
    arm.join();
    worker.wait();
}
