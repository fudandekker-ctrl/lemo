#include "cspark/master/fifo_queue.hpp"
#include "cspark/master/scheduling.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/master/stage_execution.hpp"
#include <filesystem>
#include <iostream>
#include <set>
#include <thread>
#include <unistd.h>

using namespace cspark;
namespace fs = std::filesystem;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("invalid transition accepted");
}
void fifo() {
    FifoTaskQueue queue;
    const auto first = queue.admit("first"), second = queue.admit("second");
    SchedulingWorker worker{{"127.0.0.1", 1}, "instance", "generation", 1};
    std::set<std::string> reservations;
    SchedulingHooks ledger;
    ledger.discover = [&] { return std::vector<SchedulingWorker>{worker}; };
    ledger.can_reserve = [&](const SchedulingWorker &, const TaskIdentity &t) {
        return reservations.count(remote_task_key(t)) || reservations.empty();
    };
    ledger.reserve = [&](const SchedulingWorker &w, const TaskIdentity &t) {
        if (!ledger.can_reserve(w, t)) return false;
        reservations.insert(remote_task_key(t)); return true;
    };
    ledger.release = [&](const SchedulingWorker &, const TaskIdentity &t) { reservations.erase(remote_task_key(t)); };
    auto a = queue.scheduling(first, ledger), b = queue.scheduling(second, ledger);
    TaskIdentity one{"q1", 0, 0, 0}, two{"q2", 0, 0, 0}, retry{"q1", 0, 0, 1};
    std::vector<SchedulingCandidate> candidates{{worker, true, 0}};
    b.ready(two, candidates);
    check(reserve_worker(candidates, 0, two, b).has_value(), "idle earlier query blocked capacity");
    ledger.release(worker, two);
    // Membership became available after the earlier query published readiness.
    a.ready(one, {}); b.ready(two, candidates);
    check(!reserve_worker(candidates, 0, two, b), "younger query overtook ready predecessor on node join");
    a.ready(one, candidates);
    check(reserve_worker(candidates, 0, one, a).has_value(), "FIFO head not admitted");
    check(!reserve_worker(candidates, 0, two, b) && reservations.size() == 1, "capacity oversubscribed");
    a.ready(retry, candidates); ledger.release(worker, one);
    check(!reserve_worker(candidates, 0, two, b), "retry lost query priority");
    queue.close(first); queue.close(first);
    check(reserve_worker(candidates, 0, two, b).has_value(), "cancelled query retained queue ownership");
    ledger.release(worker, two);
    check(!reserve_worker(candidates, 0, retry, a), "closed query admitted work");
    queue.close(second);
    check(queue.describe() == "CSPARK_SCHEDULING 1 FIFO 0" && reservations.empty(), "queue did not converge");
    // Different Worker eligibility: unusable earlier work cannot block spare capacity.
    const auto third = queue.admit("third"), fourth = queue.admit("fourth");
    auto c = queue.scheduling(third, ledger), d = queue.scheduling(fourth, ledger);
    c.ready(one, {{worker, false, 0}}); d.ready(two, candidates);
    check(reserve_worker(candidates, 0, two, d).has_value(), "ineligible predecessor blocked usable capacity");
    ledger.release(worker, two); c.withdraw(one); queue.close(third); queue.close(fourth);
}
void stages(const fs::path &root) {
    const auto plan = aggregate_plan({root / "source.parquet"}, 2);
    const auto order = validate_plan(plan);
    check(order.size() >= 2, "expected stage dependency fixture");
    const auto parent = order.front(), child = order.back();
    StageExecutionIdentity first;
    {
        StageExecutionState state(plan, "query", root);
        rejects([&] { state.begin(child, {}); });
        rejects([&] { state.begin(parent, {999999}); });
        first = state.begin(parent, {});
        rejects([&] { state.begin(parent, {}); });
        state.complete(first);
        for (size_t i = 1; i < order.size(); ++i) state.complete(state.begin(order[i], {}));
        state.invalidate(parent);
        const auto second = state.begin(parent, {});
        check(second.round > first.round, "stage round reused");
        rejects([&] { state.complete(first); });
        state.complete(second);
        state.invalidate(parent);
        const auto third = state.begin(parent, {});
        state.fail(third, true, "cancelled");
        rejects([&] { state.complete(third); });
    }
    {
        StageExecutionState restored(plan, "query", root);
        // Persisted state does not authorize output reuse, but reserves round IDs.
        rejects([&] { restored.begin(child, {}); });
        const auto next = restored.begin(parent, {});
        check(next.round > first.round + 2, "recovery reused stage identity");
        restored.abort(true);
        rejects([&] { restored.complete(next); });
    }
}
int main() {
    const auto root = fs::temp_directory_path() / ("cspark-control-" + std::to_string(getpid()));
    try {
        fs::create_directories(root);
        fifo(); stages(root);
        fs::remove_all(root);
        std::cout << "PASS FIFO priority, idle capacity, cancellation, retries, stage epochs and recovery\n";
        return 0;
    } catch (const std::exception &e) { std::cerr << e.what() << " root=" << root << '\n'; return 1; }
}
