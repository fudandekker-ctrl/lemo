#pragma once
#include "../../../../../tests/scheduler_backend_fixture.hpp"
#include <atomic>
#include <filesystem>
#include <future>
#include <stdexcept>
#include <vector>

namespace lemo::test::control {
namespace fs = std::filesystem;
class AsyncGate {
public:
    std::atomic<bool> entered{false};
    std::promise<void> promise;
    std::shared_future<void> release = promise.get_future().share();
    void wait() {
        entered.store(true);
        if (release.wait_for(std::chrono::seconds(10)) != std::future_status::ready)
            throw std::runtime_error("async test gate deadline");
    }
    void open() { if (!opened.exchange(true)) promise.set_value(); }
    ~AsyncGate() { open(); }
private:
    std::atomic<bool> opened{false};
};
class AsyncBackend : public lemo::test::SchedulerBackendFixture {
public:
    std::vector<SchedulingNode> nodes{{{{"127.0.0.1",1},"instance",true,3,"generation"}}};
    AsyncGate *submit_gate=nullptr, *status_gate=nullptr;
    void initialize() override { for (auto &node : nodes) node.task_protocol = WorkerInventory{}.task_protocol; }
    void refresh() override {}
    std::vector<SchedulingNode> &workers() override { return nodes; }
    void submit(size_t, const RemoteTask &) override { if(submit_gate)submit_gate->wait(); }
    RemoteStatus status(size_t, const TaskIdentity &id) override {
        if(status_gate)status_gate->wait();
        return {"succeeded",1,{},ResultManifest{id,{{0,fs::path("/objects")/(remote_task_key(id)+"-port-0-part-0"),1,100}}},{}};
    }
    void cancel(size_t, const TaskIdentity &) override {}
    bool close_query(size_t, const std::string &) override { return true; }
};
} // namespace lemo::test::control

void check(bool ok, const char *message);
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("invalid transition accepted");
}
lemo::RemoteTask simulated_task(const std::string &query, uint32_t stage, uint32_t task);
void dispatch_budget_contract();
void dispatch_pipeline_contract(const std::filesystem::path &root);
void cancelled_pipeline_preparation();
void target_binding_reservation_contract();

void busy_admission_contracts();
void busy_admission_rpc(const std::filesystem::path &root);

void remote_result_cost(const std::filesystem::path &root);

void offer_alignment_contracts();
void dispatch_timing_contract();
void batch_finalization_probe();

int result_progress_probe(int argc, char **argv);

void scheduler_event_contracts();

void fetch_failure_recovery_contracts(const std::filesystem::path &root);
