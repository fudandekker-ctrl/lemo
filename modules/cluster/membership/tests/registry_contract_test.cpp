#include "gtest_runner.hpp"
#include "lemo/cluster/registry.hpp"
#include <atomic>

namespace {
class RegistryContract : public testing::Test {
protected:
    lemo::WorkerInventory inventory;
    std::unique_ptr<lemo::ClusterRegistry> registry;
    lemo::SchedulingWorker worker;
    lemo::SchedulingHooks hooks;
    std::atomic<unsigned> reads{0};
    void SetUp() override {
        inventory.worker_id = "worker"; inventory.duckdb_version = "v2.0.0";
        inventory.hash_semantics = "duckdb_hash_2_0_0"; inventory.task_protocol = lemo::current_task_protocol; inventory.remote_protocol = 10;
        inventory.resource_config.slots = 2; inventory.slots = 2;
        inventory.threads = inventory.resource_config.threads; inventory.memory_bytes = inventory.resource_config.memory_bytes;
        inventory.resource_revision = 1; inventory.snapshot_sequence = 1; inventory.task_status_protocol = 1;
        registry = std::make_unique<lemo::ClusterRegistry>(60000, 100, [&](const auto &, const auto &) { ++reads; return inventory; });
        registry->register_worker("worker", "inc", {"127.0.0.1", 12500});
        worker = registry->members().at(0).worker; hooks = registry->scheduling();
    }
    static lemo::TaskIdentity task(uint32_t id = 0, std::string query = "query") { return {query, 0, id, 0}; }
    lemo::ClusterMember member() { return registry->members().at(0); }
    void report() { EXPECT_TRUE(registry->heartbeat_report("worker", "inc", worker.registration, inventory)); }
};
TEST_F(RegistryContract, ReservationCapacityIdempotenceAndQueryIsolation) {
    EXPECT_TRUE(hooks.reserve(worker, task()));
    EXPECT_TRUE(hooks.reserve(worker, task()));
    EXPECT_TRUE(hooks.reserve(worker, task(1)));
    EXPECT_FALSE(hooks.reserve(worker, task(2)));
    EXPECT_EQ(member().reserved, 2u);
    EXPECT_EQ(member().occupied, 2u);
    hooks.release(worker, task()); hooks.release(worker, task());
    EXPECT_EQ(member().occupied, 1u);
    EXPECT_TRUE(hooks.reserve(worker, task(2, "other")));
    hooks.finish_query(worker, "query", true);
    EXPECT_EQ(member().reserved, 1u);
    EXPECT_EQ(member().occupied, 1u);
    hooks.finish_query(worker, "other", true);
    EXPECT_EQ(member().occupied, 0u);
}
TEST_F(RegistryContract, ActiveSnapshotAndReservationCountUnionOnce) {
    EXPECT_TRUE(hooks.reserve(worker, task()));
    inventory.snapshot_sequence = 2; inventory.active_attempts = {lemo::remote_task_key(task()), lemo::remote_task_key(task(1))}; report();
    EXPECT_EQ(member().reserved, 1u);
    EXPECT_EQ(member().occupied, 2u);
    hooks.release(worker, task());
    EXPECT_EQ(member().occupied, 2u);
    inventory.snapshot_sequence = 3; inventory.active_attempts.clear(); report();
    EXPECT_EQ(member().occupied, 0u);
}
TEST_F(RegistryContract, CompletionFenceRejectsStaleActivityUntilNewerAbsence) {
    EXPECT_TRUE(hooks.reserve(worker, task()));
    inventory.snapshot_sequence = 2; inventory.active_attempts = {lemo::remote_task_key(task())}; report();
    hooks.completed(worker, task(), 3);
    EXPECT_EQ(member().occupied, 0u);
    EXPECT_EQ(member().reserved, 0u);
    inventory.snapshot_sequence = 3; report();
    EXPECT_EQ(member().occupied, 0u);
    inventory.snapshot_sequence = 4; inventory.active_attempts.clear(); report();
    EXPECT_EQ(member().occupied, 0u);
    inventory.snapshot_sequence = 5; inventory.active_attempts = {lemo::remote_task_key(task())}; report();
    EXPECT_EQ(member().occupied, 1u);
    hooks.completed(worker, task(), 5);
    EXPECT_EQ(member().occupied, 1u);
}
TEST_F(RegistryContract, LegacyCompletionRetainsActiveUntilInventoryAbsence) {
    EXPECT_TRUE(hooks.reserve(worker, task()));
    inventory.snapshot_sequence = 2; inventory.active_attempts = {lemo::remote_task_key(task())}; report();
    hooks.completed(worker, task(), 0);
    EXPECT_EQ(member().occupied, 1u);
    inventory.snapshot_sequence = 3; inventory.active_attempts.clear(); report();
    EXPECT_EQ(member().occupied, 0u);
}
TEST_F(RegistryContract, StaleSnapshotCannotChangeResourcesOrActivity) {
    inventory.snapshot_sequence = 2; inventory.active_attempts = {lemo::remote_task_key(task())}; report();
    inventory.snapshot_sequence = 1; inventory.active_attempts.clear(); inventory.resource_revision = 99;
    inventory.slots = inventory.resource_config.slots = 8; report();
    EXPECT_EQ(member().inventory.resource_revision, 1u);
    EXPECT_EQ(member().worker.slots, 2u);
    EXPECT_EQ(member().occupied, 1u);
    EXPECT_EQ(reads, 1u);
}
TEST_F(RegistryContract, ChangedResourcesRequireNewRevisionAndPreserveLedgerOnRejection) {
    EXPECT_TRUE(hooks.reserve(worker, task())); inventory.snapshot_sequence = 2;
    inventory.slots = inventory.resource_config.slots = 3;
    EXPECT_THROW(registry->heartbeat_report("worker", "inc", worker.registration, inventory), std::invalid_argument);
    EXPECT_EQ(member().worker.slots, 2u);
    EXPECT_EQ(member().occupied, 1u);
    inventory.resource_revision = 2; report();
    EXPECT_EQ(member().worker.slots, 3u);
    EXPECT_EQ(member().occupied, 1u);
}
TEST_F(RegistryContract, CapabilityChangeRejectedBeforeSnapshotMutation) {
    inventory.snapshot_sequence = 2; inventory.result_lease_protocol = 1;
    EXPECT_THROW(registry->heartbeat_report("worker", "inc", worker.registration, inventory), std::invalid_argument);
    EXPECT_EQ(member().inventory.snapshot_sequence, 1u);
    EXPECT_EQ(member().worker.result_lease_protocol, 0u);
    inventory.result_lease_protocol = 0; report();
    EXPECT_EQ(member().inventory.snapshot_sequence, 2u);
}
TEST_F(RegistryContract, DrainFencesNewReservationsButKeepsExistingPublicationValid) {
    EXPECT_TRUE(hooks.reserve(worker, task())); registry->drain("worker", true);
    EXPECT_EQ(member().state, "draining");
    EXPECT_TRUE(hooks.discover().empty());
    EXPECT_FALSE(hooks.reserve(worker, task(1)));
    EXPECT_TRUE(hooks.valid(worker));
    unsigned publications = 0;
    EXPECT_TRUE(hooks.accept(worker, [&] { ++publications; }));
    EXPECT_EQ(publications, 1u);
    EXPECT_EQ(member().reserved, 1u); registry->drain("worker", false);
    EXPECT_EQ(member().state, "alive");
    EXPECT_TRUE(hooks.reserve(worker, task(1)));
}
TEST_F(RegistryContract, ReplacementFencesAllOldCallbacksAndPreservesDrainPolicy) {
    EXPECT_TRUE(hooks.reserve(worker, task())); registry->drain("worker", true);
    auto registration = registry->register_worker("worker", "new-inc", worker.endpoint);
    auto current = member().worker;
    EXPECT_NE(current.registration, worker.registration);
    EXPECT_EQ(current.registration, registration);
    EXPECT_EQ(member().state, "draining");
    EXPECT_EQ(member().occupied, 0u);
    EXPECT_FALSE(hooks.valid(worker));
    EXPECT_FALSE(hooks.reserve(worker, task()));
    bool published = false;
    EXPECT_FALSE(hooks.accept(worker, [&] { published = true; }));
    EXPECT_FALSE(published);
    registry->drain("worker", false);
    EXPECT_TRUE(hooks.reserve(current, task()));
    hooks.release(worker, task()); hooks.completed(worker, task(), 99); hooks.finish_query(worker, "query", true);
    EXPECT_EQ(member().reserved, 1u);
    EXPECT_EQ(member().occupied, 1u);
}
TEST_F(RegistryContract, MaintenanceBudgetSharesPhysicalSlotsAndReleasesExactlyOnce) {
    auto maintenance = registry->scheduling(50);
    EXPECT_EQ(registry->maintenance_slots(50), std::make_pair(uint64_t{0}, uint64_t{1}));
    EXPECT_TRUE(maintenance.reserve(worker, task()));
    EXPECT_TRUE(maintenance.reserve(worker, task()));
    EXPECT_FALSE(maintenance.reserve(worker, task(1)));
    EXPECT_FALSE(registry->maintenance_available(50));
    EXPECT_TRUE(hooks.reserve(worker, task(1)));
    EXPECT_EQ(member().occupied, 2u);
    maintenance.release(worker, task()); maintenance.release(worker, task());
    EXPECT_TRUE(registry->maintenance_available(50));
    EXPECT_EQ(member().occupied, 1u);
    EXPECT_FALSE(registry->scheduling(0).reserve(worker, task(2)));
}
TEST_F(RegistryContract, MembershipSnapshotChangesOnlyMembershipNotReservations) {
    uint64_t revision = 0; auto first = hooks.membership_snapshot(revision);
    ASSERT_TRUE(first);
    ASSERT_EQ(first->size(), 1u);
    EXPECT_TRUE(first->front().available);
    EXPECT_FALSE(hooks.membership_snapshot(revision));
    EXPECT_TRUE(hooks.reserve(worker, task()));
    EXPECT_FALSE(hooks.membership_snapshot(revision));
    EXPECT_EQ(hooks.offers().at(0).occupied, 1u);
    registry->drain("worker", true); auto drained = hooks.membership_snapshot(revision);
    ASSERT_TRUE(drained);
    ASSERT_EQ(drained->size(), 1u);
    EXPECT_FALSE(drained->front().available);
    EXPECT_FALSE(hooks.membership_snapshot(revision));
}
TEST_F(RegistryContract, StatusSenderRequiresExactIdentityAndCapability) {
    EXPECT_EQ(registry->task_status_sender("worker", "inc", worker.registration).registration, worker.registration);
    EXPECT_THROW(registry->task_status_sender("worker", "old", worker.registration), std::invalid_argument);
    EXPECT_THROW(registry->task_status_sender("worker", "inc", "old"), std::invalid_argument);
    EXPECT_EQ(member().inventory.snapshot_sequence, 1u);
}
TEST(RegistryValidation, InvalidTimeoutsRefuseBeforeThreadsStart) {
    for (int lease : {0, 499, 3600001}) { SCOPED_TRACE(lease);
    EXPECT_THROW(lemo::ClusterRegistry(lease, 100), std::invalid_argument); }
    EXPECT_THROW(lemo::ClusterRegistry(500, 0), std::invalid_argument);
    EXPECT_THROW(lemo::ClusterRegistry(500, 60001), std::invalid_argument);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
