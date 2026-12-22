#include "gtest_runner.hpp"
#include "../src/task_runtime.hpp"
#include "lemo/transport/endpoint.hpp"

namespace {
using Runtime = lemo::worker_detail::TaskRuntime;
struct GateCase { const char *name; int mode; };
class RuntimeGate : public testing::TestWithParam<GateCase> {};
TEST_P(RuntimeGate, RefusalLeavesNoReceiptQueueOrExecution) {
    Runtime runtime; Runtime::Admission gate{false, true, false, true, "reg", 1, 7};
    lemo::RemoteTask task; task.registration = "reg"; task.spec.identity = {"query", 0, 1, 0};
    switch (GetParam().mode) {
        case 0: gate.stopping = true; break;
        case 1: gate.registration.clear(); break;
        case 2: gate.reconciling = true; break;
        case 3: task.registration = "stale"; break;
        case 4: gate.resource_ready = false; break;
        case 5: gate.slots = 0; break;
    }
    unsigned contexts = 0;
    EXPECT_THROW(runtime.admit_locked(task, "proof", gate, [&](auto &, const auto &) { ++contexts; }), std::exception);
    EXPECT_EQ(contexts, 0u);
    EXPECT_TRUE(runtime.receipts_locked().empty());
    EXPECT_FALSE(runtime.has_queued_locked());
    EXPECT_TRUE(runtime.active_locked().empty());
    EXPECT_EQ(runtime.total_executions_locked(), 0u);
    gate = {false, true, false, true, "reg", 1, 7}; task.registration = "reg";
    EXPECT_TRUE(runtime.admit_locked(task, "proof", gate, [](auto &, const auto &) {}).inserted);
}
INSTANTIATE_TEST_SUITE_P(Admission, RuntimeGate, testing::Values(
    GateCase{"Stopping", 0}, GateCase{"RegistrationPending", 1}, GateCase{"Reconciling", 2},
    GateCase{"StaleRegistration", 3}, GateCase{"ResourcesUnavailable", 4}, GateCase{"NoSlots", 5}),
    [](const auto &info) { return info.param.name; });
TEST(TaskRuntimeBoundary, ContextFailureDoesNotReserveIdentityOrSlot) {
    Runtime runtime; Runtime::Admission gate{false, true, false, true, "reg", 1, 7};
    lemo::RemoteTask task; task.registration = "reg"; task.spec.identity = {"query", 0, 1, 0};
    EXPECT_THROW(runtime.admit_locked(task, "proof", gate, [](auto &, const auto &) { throw std::runtime_error("context"); }), std::runtime_error);
    EXPECT_TRUE(runtime.receipts_locked().empty());
    EXPECT_TRUE(runtime.active_locked().empty());
    EXPECT_FALSE(runtime.has_queued_locked());
    auto entry = runtime.admit_locked(task, "proof", gate, [](auto &, const auto &) {}).entry;
    EXPECT_EQ(entry->resource_revision, 7u);
    EXPECT_EQ(runtime.queued_locked(), 1u);
}
struct FailureCase { const char *name; lemo::TaskFailureCategory category; const char *state; };
class RuntimeFailure : public testing::TestWithParam<FailureCase> {};
TEST_P(RuntimeFailure, FailureReceiptAndSlotExitAreSeparate) {
    Runtime runtime; Runtime::Admission gate{false, false, false, true, "", 1, 1};
    lemo::RemoteTask task; task.spec.identity = {"query", 0, 1, 0};
    auto entry = runtime.admit_locked(task, "proof", gate, [](auto &, const auto &) {}).entry;
    ASSERT_EQ(runtime.start_next_locked(), entry);
    runtime.fail_locked(*entry, {GetParam().category, "fixed failure",
        GetParam().category == lemo::TaskFailureCategory::Fetch ? std::optional<uint32_t>{3} : std::nullopt, {}});
    EXPECT_EQ(entry->state(), GetParam().state);
    ASSERT_TRUE(entry->failure);
    EXPECT_EQ(entry->failure->message, "fixed failure");
    EXPECT_EQ(entry->executions(), 1u);
    EXPECT_EQ(runtime.running_locked(), 1u);
    EXPECT_EQ(runtime.cancel_locked(lemo::remote_task_key(task.spec.identity)).state, "terminal");
    EXPECT_FALSE(entry->cancelled());
    runtime.execution_exited_locked(*entry);
    EXPECT_EQ(runtime.running_locked(), 0u);
    EXPECT_TRUE(entry->artifacts->cleanup_pending_locked());
    EXPECT_THROW(runtime.forget_cleaned_locked(lemo::remote_task_key(task.spec.identity)), std::runtime_error);
    entry->artifacts.reset();
    EXPECT_EQ(runtime.forget_cleaned_locked(lemo::remote_task_key(task.spec.identity)), entry);
    EXPECT_FALSE(runtime.forget_cleaned_locked(lemo::remote_task_key(task.spec.identity)));
}
INSTANTIATE_TEST_SUITE_P(Failures, RuntimeFailure, testing::Values(
    FailureCase{"Execution", lemo::TaskFailureCategory::Execution, "failed"},
    FailureCase{"Infrastructure", lemo::TaskFailureCategory::Infrastructure, "lost"},
    FailureCase{"Fetch", lemo::TaskFailureCategory::Fetch, "fetch_failed"}), [](const auto &info) { return info.param.name; });
TEST(TaskRuntimeBoundary, QueryCloseIsScopedAndPublishedExecutionKeepsSlot) {
    Runtime runtime; Runtime::Admission gate{false, false, false, true, "", 2, 1};
    lemo::RemoteTask a; a.spec.identity = {"a", 0, 1, 0}; auto b = a; b.spec.identity.query_id = "b";
    auto first = runtime.admit_locked(a, "a", gate, [](auto &, const auto &) {}).entry;
    auto second = runtime.admit_locked(b, "b", gate, [](auto &, const auto &) {}).entry;
    EXPECT_FALSE(runtime.has_active_query_locked("a"));
    EXPECT_FALSE(runtime.has_active_query_locked("b"));
    ASSERT_EQ(runtime.start_next_locked(), first); runtime.succeed_locked(*first);
    EXPECT_FALSE(runtime.close_query_locked("a"));
    EXPECT_TRUE(first->cancelled());
    EXPECT_EQ(first->state(), "succeeded");
    EXPECT_TRUE(first->is_active());
    EXPECT_TRUE(runtime.has_active_query_locked("a"));
    EXPECT_FALSE(runtime.has_active_query_locked("b"));
    EXPECT_EQ(runtime.running_locked(), 1u);
    EXPECT_EQ(second->state(), "queued");
    EXPECT_EQ(runtime.queued_locked(), 1u);
    ASSERT_EQ(runtime.start_next_locked(), second);
    runtime.execution_exited_locked(*first);
    EXPECT_FALSE(runtime.has_active_query_locked("a"));
    EXPECT_TRUE(runtime.has_active_query_locked("b"));
    EXPECT_EQ(runtime.running_locked(), 1u);
    EXPECT_FALSE(second->cancelled()); runtime.succeed_locked(*second); runtime.execution_exited_locked(*second);
    EXPECT_FALSE(runtime.has_active_query_locked("b"));
}
TEST(TaskRuntimeBoundary, CloseAndDrainMatchOnlyTheExactQueryAndAttempt) {
    Runtime runtime;
    Runtime::Admission gate{false, false, false, true, "", 4, 1};
    const auto admit = [&](lemo::TaskIdentity identity) {
        lemo::RemoteTask task;
        task.spec.identity = identity;
        return runtime.admit_locked(task, "proof", gate, [](auto &, const auto &) {}).entry;
    };
    const std::string query = "q-port-";
    const auto shorter = admit({"q", 0, 0, 0});
    const auto longer = admit({query + "1", 0, 0, 0});
    const auto high = admit({query, UINT32_MAX, UINT32_MAX, UINT32_MAX});
    const auto zero = admit({query, 0, 0, 0});
    const auto key = lemo::remote_task_key(zero->identity);
    const auto suffix = lemo::output_suffix(1, 3);
    EXPECT_FALSE(runtime.closing_output_locked(key + suffix));
    EXPECT_FALSE(runtime.close_query_locked(query));
    EXPECT_FALSE(runtime.close_query_locked(query));
    EXPECT_TRUE(zero->cancelled());
    EXPECT_TRUE(high->cancelled());
    EXPECT_FALSE(shorter->cancelled());
    EXPECT_FALSE(longer->cancelled());
    EXPECT_EQ(runtime.queued_locked(), 2u);
    EXPECT_TRUE(runtime.closing_output_locked(key + suffix));
    EXPECT_TRUE(runtime.closing_output_locked(lemo::remote_task_key(high->identity) + suffix));
    EXPECT_FALSE(runtime.closing_output_locked(lemo::remote_task_key(longer->identity) + suffix));
    EXPECT_FALSE(runtime.closing_output_locked(key + "1" + suffix));
    EXPECT_FALSE(runtime.closing_output_locked(key));
    zero->artifacts.reset();
    ASSERT_EQ(runtime.forget_cleaned_locked(key), zero);
    EXPECT_FALSE(runtime.closing_output_locked(key + suffix));
    std::vector<std::string> remaining;
    runtime.for_each_query_receipt_locked(lemo::worker_detail::QueryLookup(query),
        [&](const auto &receipt_key, const auto &) { remaining.push_back(receipt_key); });
    EXPECT_EQ(remaining, std::vector<std::string>{lemo::remote_task_key(high->identity)});
}
TEST(TaskRuntimeBoundary, InvalidCloseDoesNotInstallACancellationMark) {
    Runtime runtime;
    for (const auto &query : {std::string(), std::string(81, 'q')}) {
        EXPECT_THROW(runtime.close_query_locked(query), std::runtime_error);
        EXPECT_FALSE(runtime.query_closed_locked(query));
    }
    EXPECT_TRUE(runtime.closing_queries_locked().empty());
}
TEST(TaskRuntimeBoundary, RetirementKeepsCurrentRegistrationAndReplayRemainsDeduplicated) {
    Runtime runtime; Runtime::Admission gate{false, false, false, true, "", 2, 1};
    lemo::RemoteTask a; a.spec.identity = {"a", 0, 1, 0}; a.registration = "old";
    auto b = a; b.spec.identity.query_id = "b"; b.registration = "current";
    auto old = runtime.admit_locked(a, "a", gate, [](auto &, const auto &) {}).entry;
    auto current = runtime.admit_locked(b, "b", gate, [](auto &, const auto &) {}).entry;
    std::vector<std::string> retired; runtime.retire_registration_locked("current", [&](const auto &q) { retired.push_back(q); });
    EXPECT_EQ(retired, std::vector<std::string>{"a"});
    EXPECT_TRUE(old->registration_retired());
    EXPECT_EQ(old->state(), "cancelled");
    EXPECT_FALSE(current->registration_retired());
    EXPECT_FALSE(current->cancelled());
    EXPECT_EQ(runtime.queued_locked(), 1u);
    ASSERT_EQ(runtime.start_next_locked(), current);
    EXPECT_EQ(runtime.total_executions_locked(), 1u);
    EXPECT_FALSE(runtime.admit_locked(b, "b", gate, [](auto &, const auto &) {}).inserted);
    runtime.succeed_locked(*current); runtime.execution_exited_locked(*current);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
