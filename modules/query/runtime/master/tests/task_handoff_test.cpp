#include "gtest_runner.hpp"
#include "shared_worker_fixture.hpp"
#include "../../../../../tests/native_task_plan_fixture.hpp"
#include "../../../../../tests/native_resource_fixture.hpp"
#include "../../../../cluster/worker/src/task_definition_cache.hpp"
#include "../../../../cluster/protocol/src/task_replay.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/master/scheduler_backend.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/master/output_tracker.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "lemo/transport/detail/runtime.hpp"
#include "lemo/transport/grpc.hpp"
#include <transport.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <future>
#include <optional>
#include <thread>
#include "../src/query/result_retention.hpp"

namespace {
using namespace lemo;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}

template <class Predicate> void await(Predicate completed) {
    const auto end = std::chrono::steady_clock::now() + 5s;
    while (!completed()) {
        check(std::chrono::steady_clock::now() < end, "submit completion deadline expired");
        std::this_thread::yield();
    }
}

class Environment {
public:
    Environment(const char *name, const char *value) : name_(name) {
        if (const auto *old = lemo::get_environment(name)) old_ = old;
        check(setenv(name, value, 1) == 0, "cannot set test cache budget");
    }
    ~Environment() {
        if (old_)
            setenv(name_, old_->c_str(), 1);
        else
            unsetenv(name_);
    }

private:
    const char *name_;
    std::optional<std::string> old_;
};

RemoteTask task_value(const NativeQuery &query, const TableCatalog &tables) {
    RemoteTask task;
    task.spec.identity = {"definition-query", 0, 0, 0};
    task.registration = "registration";
    task.spec.computation_base = make_task_computation_base(test::fixed_task_fragment(query, tables));
    task.spec.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
    task.spec.output_directory = "/remote/output";
    return task;
}

std::unique_ptr<NetworkSchedulerBackend> backend(const Endpoint &endpoint, bool enabled) {
    SchedulingWorker worker{endpoint, "incarnation", "registration", 4};
    worker.task_protocol = WorkerInventory{}.task_protocol;
    worker.task_definition_protocol = 1;
    worker.broadcast_metadata_protocol = enabled ? 1 : 0;
    SchedulingHooks hooks;
    hooks.master_session = "owner";
    hooks.discover = [worker] { return std::vector<SchedulingWorker>{worker}; };
    hooks.valid = [](const auto &) { return true; };
    auto value = std::make_unique<NetworkSchedulerBackend>(1000, hooks, enabled);
    value->initialize();
    return value;
}

RemoteTask broadcast_task_value() {
    const StorageSchema schema{{1, "value", {}, false}};
    const TableDefinition table({"/fixture/input.parquet"}, logical_scalar_schema(schema));
    auto task = task_value(test::scan_query_fixture("metadata_input", table), {{"metadata_input", table}});
    const auto port = task.spec.computation_base->fragment().sources.at(0).port;
    task.spec.inputs = {{"/network/input-0.parquet", 128}};
    task.spec.input_ports = {{port, {0}}};
    task.files = {
        {{"127.0.0.1", 1234}, "selected", 128, {"127.0.0.1", 1235}, "backup", InputOrigin::ExchangeOutput}};
    task.input_sha256 = {{0, std::string(64, 'a')}};
    task.broadcast_inputs = task.input_sha256;
    BroadcastObject object;
    object.id = std::string(64, 'b');
    object.port = port;
    object.schema = schema;
    object.blocks = {{0, {task.spec.identity.query_id, 7, 0, 0}, "producer-incarnation", 0, 0}};
    object.version = broadcast_version(task, object);
    task.broadcasts = {object};
    task.broadcast_metadata_eligible = true;
    return task;
}

#include "submission_move_contracts.hpp"
#include "computation_replay_contracts.hpp"
#include "native_broadcast_metadata_contracts.hpp"
#include "broadcast_replay_body_contracts.hpp"
#include "result_retention_contracts.hpp"

TEST(TaskHandoff, SubmissionRetriesPreserveTheOriginalEnvelope) { submission_move_cases(); }
TEST(TaskHandoff, ComputationReplayRespectsIdentityAndQuota) { computation_replay_cases(); }
TEST(TaskHandoff, BroadcastMetadataRestoresOrderedInputs) { native_broadcast_metadata_cases(); }
TEST(TaskHandoff, BroadcastReplayPreservesCanonicalBytesAndLifetime) { broadcast_replay_body_cases(); }

class RetentionRpc : public testing::TestWithParam<RetentionMode> {};
TEST_P(RetentionRpc, TracksHoldsAndDrainsOutstandingRequests) {
    lemo::test::FixtureDirectory root("lemo-retention-");
    result_retention_contracts(root.path, GetParam());
    root.remove();
}

INSTANTIATE_TEST_SUITE_P(TaskHandoff, RetentionRpc,
                         testing::Values(RetentionMode::Parallel, RetentionMode::Serial, RetentionMode::Cancel,
                                         RetentionMode::Failure, RetentionMode::Renew, RetentionMode::Timeout),
                         [](const auto &info) {
                             switch (info.param) {
                             case RetentionMode::Parallel:
                                 return "Parallel";
                             case RetentionMode::Serial:
                                 return "Serial";
                             case RetentionMode::Cancel:
                                 return "Cancel";
                             case RetentionMode::Failure:
                                 return "Failure";
                             case RetentionMode::Renew:
                                 return "Renew";
                             case RetentionMode::Timeout:
                                 return "Timeout";
                             }
                             return "Unknown";
                         });
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
