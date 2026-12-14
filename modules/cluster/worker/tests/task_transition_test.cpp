#include "gtest_runner.hpp"
#include "../src/task_runtime.hpp"
#include "lemo/transport/endpoint.hpp"
#include <iostream>

namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
}
void run_contract(const std::string &name) {
        using lemo::worker_detail::TaskRuntime;
        lemo::TaskFailureCategory category;
        std::string terminal;
        if (name == "execution") { category = lemo::TaskFailureCategory::Execution; terminal = "failed"; }
        else if (name == "fetch") { category = lemo::TaskFailureCategory::Fetch; terminal = "fetch_failed"; }
        else if (name == "infrastructure") { category = lemo::TaskFailureCategory::Infrastructure; terminal = "lost"; }
        else throw std::runtime_error("unknown Task transition case");
        for (const bool cancel_first : {false, true}) {
            TaskRuntime runtime;
            TaskRuntime::Admission gate{false, false, false, true, {}, 1, 1};
            lemo::RemoteTask task;
            task.spec.identity = {"transition", 1, 0, 0};
            const auto key = lemo::remote_task_key(task.spec.identity);
            const auto context = [](auto &, const auto &) {};
            const auto entry = runtime.admit_locked(task, "canonical", gate, context).entry;
            require(entry && runtime.has_queued_locked(), "admission returned no queued receipt");
            require(runtime.start_next_locked() == entry, "wrong queued Attempt started");
            if (cancel_first) runtime.cancel_locked(key);
            lemo::TaskFailure failure{category, "original cause", {}, {}};
            if (category == lemo::TaskFailureCategory::Fetch) failure.input = 0;
            runtime.fail_locked(*entry, failure);
            if (cancel_first) {
                require(entry->state() == "cancelled" && !entry->failure &&
                    entry->cancellation_reason == "original cause",
                    "prior cancellation did not win over the arriving failure");
            } else {
                require(entry->state() == terminal && entry->failure &&
                    entry->failure->category == category && entry->detail() == "original cause",
                    "failure classification or cause was lost");
                require(runtime.cancel_locked(key).state == "terminal" && !entry->cancelled() &&
                    entry->state() == terminal && entry->failure->category == category,
                    "late cancellation overwrote the failure winner");
            }
            require(runtime.running_locked() == 1 && runtime.receipts_locked().size() == 1 &&
                runtime.total_executions_locked() == 1,
                "terminal observation released capacity before execution exit");
            runtime.execution_exited_locked(*entry);
            require(runtime.running_locked() == 0 && runtime.active_locked().empty() &&
                entry->artifacts && entry->artifacts->cleanup_pending_locked() && runtime.receipts_locked().size() == 1,
                "execution exit confused slot release and receipt cleanup");
            const auto replay = runtime.admit_locked(task, "canonical", gate, context);
            require(!replay.inserted && replay.entry == entry && !runtime.has_queued_locked() &&
                runtime.total_executions_locked() == 1,
                "terminal replay re-executed an Attempt");
        }
        std::cout << "PASS " << name << '\n';
}
TEST(TaskTransition, Execution) { run_contract("execution"); }
TEST(TaskTransition, Fetch) { run_contract("fetch"); }
TEST(TaskTransition, Infrastructure) { run_contract("infrastructure"); }
int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
