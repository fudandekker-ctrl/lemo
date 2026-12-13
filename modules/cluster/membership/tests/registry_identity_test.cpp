#include "lemo/cluster/registry.hpp"
#include <iostream>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
int main(int argc, char **argv) {
    try {
        require(argc == 2, "expected a Registry identity case");
        unsigned reads = 0;
        lemo::ClusterRegistry registry(60000, 100, [&](const auto &, const auto &) {
            ++reads;
            lemo::WorkerInventory value;
            value.worker_id = "worker-a";
            value.duckdb_version = "v2.0.0";
            value.hash_semantics = "duckdb_hash_2_0_0";
            value.task_protocol = 5;
            value.remote_protocol = 10;
            value.slots = value.resource_config.slots;
            value.threads = value.resource_config.threads;
            value.memory_bytes = value.resource_config.memory_bytes;
            value.resource_revision = 1;
            return value;
        });
        const lemo::Endpoint endpoint{"127.0.0.1", 12345};
        const auto registration = registry.register_worker("worker-a", "incarnation-a", endpoint);
        const auto before = registry.members().front();
        const std::string name = argv[1];
        if (name == "retry") {
            require(registry.register_worker("worker-a", "incarnation-a", endpoint) == registration &&
                reads == 1, "lost ACK retry replaced registration or repeated verification");
        } else {
            bool rejected = false;
            try {
                if (name == "endpoint-conflict")
                    (void)registry.register_worker("worker-b", "incarnation-b", endpoint);
                else if (name == "identity-conflict")
                    (void)registry.register_worker("worker-a", "incarnation-a", {"127.0.0.1", 12346});
                else throw std::logic_error("unknown Registry identity case");
            } catch (const std::invalid_argument &error) {
                const std::string detail = error.what();
                rejected = detail.find(name == "endpoint-conflict" ?
                    "endpoint already belongs to another Worker" :
                    "live Worker ID already registered at another endpoint") != std::string::npos;
            }
            require(rejected && reads == 1, "identity conflict reached remote verification");
        }
        const auto members = registry.members();
        require(members.size() == 1 && members.front().worker.registration == registration &&
            members.front().worker.endpoint.str() == endpoint.str() &&
            members.front().reserved == before.reserved && members.front().occupied == before.occupied,
            "registration retry or conflict changed the existing member ledger");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
