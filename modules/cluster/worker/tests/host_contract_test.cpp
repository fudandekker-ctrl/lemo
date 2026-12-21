#include "gtest_runner.hpp"
#include "log_capture.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/worker/server.hpp"
#include "lemo/worker/worker.hpp"
#include "lemo/executor/executor.hpp"
#include <fstream>
#include <unistd.h>

namespace {
namespace fs = std::filesystem;
class WorkerHost : public testing::Test {
protected:
    fs::path root;
    std::map<std::string, std::optional<std::string>> previous;
    void env(const std::string &name, const char *value) {
        if (!previous.count(name)) { const char *old = getenv(name.c_str()); previous[name] = old ? std::optional<std::string>(old) : std::nullopt; }
        if (value) setenv(name.c_str(), value, 1); else unsetenv(name.c_str());
    }
    void SetUp() override {
        std::string pattern = (fs::temp_directory_path() / "lemo-cluster-ut-XXXXXX").string();
        auto *made = mkdtemp(pattern.data());
    ASSERT_NE(made, nullptr); root = made;
        for (const auto *name : {"LEMO_WORKER_RESOURCE_MODE", "LEMO_WORKER_SLOTS", "LEMO_WORKER_ENGINE_THREADS", "LEMO_WORKER_ENGINE_MEMORY_BYTES", "LEMO_WORKER_ENGINE_MAX_TEMP_BYTES", "LEMO_WORKER_ENGINE_PROCESS_PARTIAL_ENABLED", "LEMO_STORAGE_HDFS_RESULT_WRITE_BACKEND", "LEMO_STORAGE_RESULT_MODE", "LEMO_STORAGE_RESULT_ROOT_URI"}) env(name, nullptr);
        env("LEMO_WORKER_SHUFFLE_OUTPUT_MEMORY_BYTES", "0");
    }
    void TearDown() override {
        for (const auto &[name, value] : previous) if (value) setenv(name.c_str(), value->c_str(), 1); else unsetenv(name.c_str());
        if (!HasFailure()) fs::remove_all(root);
    }
};
TEST_F(WorkerHost, EnvironmentBudgetsPreserveExplicitZeroAndDefaults) {
    auto config = lemo::WorkerNode::environment_configuration();
    EXPECT_EQ(config.mode, "shared");
    EXPECT_FALSE(config.process_partial);
    EXPECT_EQ(config.slots, 2u);
    EXPECT_EQ(config.threads, 4u);
    EXPECT_EQ(config.memory_bytes, 512000000u);
    EXPECT_FALSE(config.max_temp_bytes);
    env("LEMO_WORKER_ENGINE_MAX_TEMP_BYTES", "0"); env("LEMO_WORKER_SLOTS", "64"); env("LEMO_WORKER_ENGINE_PROCESS_PARTIAL_ENABLED", "1");
    config = lemo::WorkerNode::environment_configuration();
    EXPECT_EQ(config.slots, 64u);
    ASSERT_TRUE(config.max_temp_bytes);
    EXPECT_EQ(*config.max_temp_bytes, 0u);
    EXPECT_TRUE(config.process_partial);
}
TEST_F(WorkerHost, UnsupportedResourceModeAndPartialFlagAreRejected) {
    env("LEMO_WORKER_RESOURCE_MODE", "fixed");
    EXPECT_THROW(lemo::WorkerNode::environment_configuration(), std::invalid_argument);
    env("LEMO_WORKER_RESOURCE_MODE", "shared");
    env("LEMO_WORKER_ENGINE_PROCESS_PARTIAL_ENABLED", "2");
    EXPECT_THROW(lemo::WorkerNode::environment_configuration(), std::invalid_argument);
    env("LEMO_WORKER_ENGINE_PROCESS_PARTIAL_ENABLED", "0");
    EXPECT_FALSE(lemo::WorkerNode::environment_configuration().process_partial);
}
TEST_F(WorkerHost, InvalidBudgetRefusesWithoutChangingNextConfiguration) {
    for (const auto *value : {"0", "65", "-1", "2x", "18446744073709551616"}) {
        SCOPED_TRACE(value); env("LEMO_WORKER_SLOTS", value);
    EXPECT_THROW(lemo::WorkerNode::environment_configuration(), std::invalid_argument);
    }
    env("LEMO_WORKER_SLOTS", "3");
    EXPECT_EQ(lemo::WorkerNode::environment_configuration().slots, 3u);
}
TEST_F(WorkerHost, NodeUsesOneInstanceWithIndependentConnectionsAndRejectsForeignExecutor) {
    lemo::WorkerResourceConfig config; config.threads = 1;
    lemo::WorkerNode node(root / "node", config), other(root / "other", config);
    auto first = node.open_task(), second = node.open_task(), foreign = other.open_task();
    EXPECT_EQ(first->instance(), second->instance());
    EXPECT_NE(first->instance(), foreign->instance());
    first->query("CREATE TEMP TABLE private_table AS SELECT 7 AS v");
    EXPECT_THROW(second->query("SELECT * FROM private_table"), std::exception);
    EXPECT_NO_THROW(second->query("SELECT 1"));
    EXPECT_THROW(node.execute({}, *foreign), std::invalid_argument);
    auto invalid = config; invalid.slots = 0;
    EXPECT_THROW(node.configure(invalid), std::invalid_argument);
    EXPECT_EQ(node.configuration(), config); auto next = config; next.slots = 3; node.configure(next);
    EXPECT_EQ(node.configuration(), next);
    auto third = node.open_task();
    EXPECT_EQ(third->instance(), first->instance());
    EXPECT_EQ(third->resources().memory_bytes, config.memory_bytes);
    EXPECT_EQ(third->resources().threads, config.threads);
    EXPECT_NO_THROW(first->query("SELECT * FROM private_table"));
    EXPECT_FALSE(node.remote_results_pending());
    EXPECT_TRUE(node.remote_results_drained("query"));
}
TEST_F(WorkerHost, StartupReportsSharedPolicyAndDistinguishesDefaultSpillFromZero) {
    env("LEMO_WORKER_ENGINE_THREADS", "2");
    env("LEMO_WORKER_ENGINE_MEMORY_BYTES", "64000000");
    env("LEMO_WORKER_PROCESS_MEMORY_BYTES", "1024");
    env("LEMO_WORKER_SLOTS", "3");
    env("LEMO_WORKER_ENGINE_PROCESS_PARTIAL_ENABLED", "1");
    struct Trace {
        int previous = lemo_query_trace_exchange(1);
        ~Trace() { lemo_query_trace_exchange(previous); }
    } trace;
    for (const bool disabled : {false, true}) {
        env("LEMO_WORKER_ENGINE_MAX_TEMP_BYTES", disabled ? "0" : nullptr);
        lemo::test::WorkerLogCapture logs;
        lemo::WorkerServer server({"127.0.0.1", 0}, "127.0.0.1", root / (disabled ? "disabled" : "default"));
        const auto policy = logs.text();
        for (const auto *field : {R"("event":"worker_resource_policy")", R"("worker_resource_mode":"shared")",
                                  R"("worker_slots":3,)", R"("worker_engine_threads":2,)",
                                  R"("worker_engine_memory_bytes":64000000,)", R"("worker_engine_process_partial_enabled":1,)",
                                  R"("worker_process_memory_bytes":1024)"}) {
            EXPECT_NE(policy.find(field), std::string::npos) << field;
        }
        EXPECT_NE(policy.find(disabled ? R"("worker_engine_max_temp_bytes_configured":1)" :
                                         R"("worker_engine_max_temp_bytes_configured":0)"), std::string::npos);
        EXPECT_EQ(policy.find(R"("worker_engine_max_temp_bytes":0)") != std::string::npos, disabled);
        if (!disabled) EXPECT_EQ(policy.find(R"("worker_engine_max_temp_bytes":)"), std::string::npos);
    }
}
TEST_F(WorkerHost, RegistrationSequenceRejectsLateAndConflictingReplies) {
    lemo::WorkerServer server({"127.0.0.1", 0}, "127.0.0.1", root / "server");
    const auto first = server.begin_cluster_registration(); const auto second = server.begin_cluster_registration();
    EXPECT_GT(second, first);
    EXPECT_THROW(server.set_cluster_registration("old", first), std::runtime_error);
    server.set_cluster_registration("current", second);
    EXPECT_NO_THROW(server.set_cluster_registration("current", second));
    EXPECT_THROW(server.set_cluster_registration("conflict", second), std::runtime_error);
    EXPECT_THROW(server.set_cluster_registration("../invalid"), std::runtime_error);
    const auto inventory = server.inventory_value();
    EXPECT_EQ(inventory.installed_registration, "current");
    EXPECT_TRUE(inventory.registration_ready);
    server.set_cluster_registration("");
    EXPECT_FALSE(server.inventory_value().registration_ready);
    EXPECT_EQ(server.resource_revision(), 1u);
}
TEST_F(WorkerHost, RootLockProtectsLiveOwnerAndBootJournalRetainsStableWorkerIdentity) {
    std::string id, incarnation, sequence; uint64_t generation = 0;
    { lemo::WorkerServer server({"127.0.0.1", 0}, "127.0.0.1", root / "server");
      id = server.worker_id(); incarnation = server.incarnation(); const auto inventory = server.inventory_value();
      sequence = inventory.boot_sequence_id; generation = inventory.boot_generation;
      EXPECT_FALSE(id.empty());
    EXPECT_FALSE(incarnation.empty());
      EXPECT_THROW((lemo::WorkerServer({"127.0.0.1", 0}, "127.0.0.1", root / "server")), std::exception); }
    lemo::WorkerServer restarted({"127.0.0.1", 0}, "127.0.0.1", root / "server");
    EXPECT_EQ(restarted.worker_id(), id);
    EXPECT_NE(restarted.incarnation(), incarnation);
    const auto inventory = restarted.inventory_value();
    EXPECT_EQ(inventory.previous_incarnation, incarnation);
    EXPECT_EQ(inventory.boot_sequence_id, sequence);
    EXPECT_EQ(inventory.boot_generation, generation + 1);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
