#pragma once
#include "lemo/query/compiled_query.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/async_log.hpp"
#include <exception>
#include <functional>
#include <map>
#include <set>
#include <memory>
#include <optional>
#include <vector>

namespace lemo {
// Query-owned registration and source object cleanup. Stage transitions,
// Attempts, selected outputs and publication remain with their current owners.
class NativeJobExecution {
    struct StageIndex;
public:
    // Prepared on the existing query control turn. Keeps the exact graph and
    // compilation versions together; it cannot dispatch or select outputs.
    class PlanInstallation {
    public:
        PlanInstallation(PlanInstallation &&) noexcept = default;
    private:
        friend class NativeJobExecution;
        PlanInstallation() = default;
        const NativeJobExecution *owner_ = nullptr;
        std::shared_ptr<const ExecutionPlanSnapshot> base_, next_;
        std::shared_ptr<const StageIndex> base_index_, next_index_;
        std::set<int32_t> retired_stage_ids_;
    };
    NativeJobExecution(std::shared_ptr<const NativeJobCompilation>,
        std::shared_ptr<const ExecutionPlanSnapshot>, std::shared_ptr<StageOutputTracker>, AsyncLogFile);
    // With an observer installed, destruction without explicit post-detach
    // close is a fatal owner-contract violation; no finalizer settles it.
    ~NativeJobExecution();
    NativeJobExecution(const NativeJobExecution &) = delete;
    NativeJobExecution &operator=(const NativeJobExecution &) = delete;
    void before_begin(std::shared_ptr<const ExecutionPlanSnapshot>, uint32_t stage,
        uint64_t next_round, const std::vector<uint32_t> &missing);
    // Serialized with the original DAG installation. Only uninstantiated source
    // Stages can change; existing objects retain their input domain and parents.
    // Graph replacements carry fresh, validated Stage metadata. Read-only
    // revisions retain it. Listener/action ownership always stays with this Job.
    PlanInstallation prepare_plan(const ValidatedAdaptivePlan &,
        std::shared_ptr<const NativeJobCompilation> = {}) const;
    PlanInstallation prepare_fragment_read(const AdaptivePlanState::PreparedRevision &) const;
    void install_plan(PlanInstallation);
    void stage_completed(uint32_t stage, uint64_t round);
    // The coordinator collects the current snapshots in execution Stage ID
    // order before winning cancellation. Recheck them before notifying Jobs.
    void exchanges_prepared(const PreparedExchangeOutputs &receipt);
    void prepare_result(std::shared_ptr<const ExecutionPlanSnapshot>,
        std::shared_ptr<const Materialization>);
    void prepare_table_result(std::shared_ptr<const ExecutionPlanSnapshot>);
    void published(const FileFingerprint &, bool remote) noexcept;
    // Called after the coordinator's complete table handoff wins cancellation.
    // Catalog/TM still owns the subsequent durable table commit.
    void table_handed_off() noexcept;
    // Call only after TaskSchedulerQuery::detach has fenced graph access.
    void close(std::exception_ptr error) noexcept;
    std::function<bool()> prepare_task_metrics(const TaskSpec &, const ResultManifest &) const;
    std::shared_ptr<const scheduler::ActiveJob> job() const;
    std::exception_ptr action_failure() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace lemo
