#include "gtest_runner.hpp"
#include "lemo/cluster/registry.hpp"
#include <iostream>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
void run_contract(const std::string &name) {
        unsigned reads = 0;
        lemo::ClusterRegistry registry(60000, 100, [&](const auto &, const auto &) {
            ++reads;
            lemo::WorkerInventory value;
            value.worker_id = "worker-a";
            value.duckdb_version = "v2.0.0";
            value.hash_semantics = "duckdb_hash_2_0_0";
            value.task_protocol = lemo::current_task_protocol;
            value.remote_protocol = 10;
            value.slots = value.resource_config.slots;
            value.threads = value.resource_config.threads;
            value.memory_bytes = value.resource_config.memory_bytes;
            value.resource_revision = 1;
            return value;
        });
        const lemo::Endpoint endpoint{"127.0.0.1", 12345};
        const auto registration = registry.register_worker("worker-a", "incarnation-a", endpoint);
        const auto initial = registry.members();
        require(initial.size() == 1, "registration did not create exactly one member");
        const auto before = initial.front();
        if (name == "retry") {
            require(registry.register_worker("worker-a", "incarnation-a", endpoint) == registration &&
                reads == 1, "lost ACK retry replaced registration or repeated verification");
        } else if (name == "stale-incarnation" || name == "stale-registration") {
            auto inventory = before.inventory;
            inventory.resource_revision += 1;
            require(!registry.heartbeat_report("worker-a",
                name == "stale-incarnation" ? "incarnation-old" : "incarnation-a",
                name == "stale-registration" ? "registration-old" : registration, inventory),
                "stale sender updated the live member");
            const auto reported = registry.members();
            require(reported.size() == 1 && reported.front().inventory.resource_revision == before.inventory.resource_revision &&
                reads == 1, "stale report changed inventory or invoked reverse verification");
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
}
TEST(RegistryIdentity, StaleIncarnation) { run_contract("stale-incarnation"); }
TEST(RegistryIdentity, StaleRegistration) { run_contract("stale-registration"); }
TEST(RegistryIdentity, Retry) { run_contract("retry"); }
TEST(RegistryIdentity, EndpointConflict) { run_contract("endpoint-conflict"); }
TEST(RegistryIdentity, IdentityConflict) { run_contract("identity-conflict"); }
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
