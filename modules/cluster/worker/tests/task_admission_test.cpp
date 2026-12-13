#include "gtest_runner.hpp"
#include "../src/task_runtime.hpp"
#include "lemo/transport/endpoint.hpp"
#include <iostream>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
static int run_contract_scenario(int argc, char **argv) {
    try {
        require(argc == 2, "expected a Task admission case");
        using lemo::worker_detail::TaskRuntime;
        TaskRuntime runtime;
        TaskRuntime::Admission gate{false, true, false, true, "current", 1, 7};
        lemo::RemoteTask task;
        task.spec.identity = {"admission", 0, 0, 0};
        task.registration = "current";
        const std::string name = argv[1];
        std::string expected;
        bool busy = false;
        if (name == "stopping") {
            gate.stopping = true;
            expected = "Worker stopping";
        } else if (name == "registration-pending") {
            gate.registration.clear();
            expected = "worker registration pending";
            busy = true;
        } else if (name == "reconciling") {
            gate.reconciling = true;
            expected = "worker registration reconciling";
            busy = true;
        } else if (name == "stale-registration") {
            task.registration = "stale";
            expected = "cluster registration changed";
        } else if (name == "context-failure") {
            expected = "context failure";
        } else {
            throw std::runtime_error("unknown Task admission case");
        }
        unsigned context_calls = 0;
        bool rejected = false;
        const auto context = [&](auto &, const auto &) {
            ++context_calls;
            if (name == "context-failure") throw std::logic_error("context failure");
        };
        try {
            (void)runtime.admit_locked(task, "canonical", gate, context);
        } catch (const lemo::WorkerBusy &error) {
            rejected = busy && error.what() == expected;
        } catch (const lemo::NetworkError &error) {
            rejected = !busy && error.what() == expected;
        } catch (const std::logic_error &error) {
            rejected = name == "context-failure" && error.what() == expected;
        }
        require(rejected, "Task admission rejected through an unexpected boundary");
        require(context_calls == (name == "context-failure" ? 1u : 0u) &&
            runtime.receipts_locked().empty() && runtime.active_locked().empty() &&
            runtime.queued_locked() == 0 && runtime.total_executions_locked() == 0,
            "failed Task admission left context, receipt, capacity or execution side effects");
        gate = {false, true, false, true, "current", 1, 7};
        task.registration = "current";
        const auto accepted = runtime.admit_locked(task, "canonical", gate, [](auto &, const auto &) {});
        require(accepted.inserted && runtime.queued_locked() == 1 &&
            runtime.receipts_locked().size() == 1 && runtime.active_locked().size() == 1,
            "failed admission prevented a subsequent valid retry");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(TaskAdmissionTest, context_failure) {
    char program[] = "task_admission_test";
    char scenario[] = "context-failure";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(TaskAdmissionTest, reconciling) {
    char program[] = "task_admission_test";
    char scenario[] = "reconciling";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(TaskAdmissionTest, registration_pending) {
    char program[] = "task_admission_test";
    char scenario[] = "registration-pending";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(TaskAdmissionTest, stale_registration) {
    char program[] = "task_admission_test";
    char scenario[] = "stale-registration";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(TaskAdmissionTest, stopping) {
    char program[] = "task_admission_test";
    char scenario[] = "stopping";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
