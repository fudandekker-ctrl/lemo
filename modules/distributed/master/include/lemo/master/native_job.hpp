#pragma once
#include "lemo/master/compiled_query.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/async_log.hpp"
#include <exception>
#include <functional>
#include <map>
#include <set>
#include <memory>
#include <optional>
#include <vector>

namespace lemo::scheduler {
struct NativeStageProvenance;
class ActiveJob;
class JobListener;
}
namespace lemo {
class LocalProperties;
class StageOutputTracker;
struct Materialization;
class ValidatedAdaptivePlan;

// Observes the original native action, not QueryService cursor/archive or table
// transaction publication. A receipt may coexist with a listener/action error:
// the committed result is never revoked by that error.
struct NativeResultActionPublication {
    std::shared_ptr<const ExecutionPlanSnapshot> definition;
    uint64_t stage_round = 0;
    FileFingerprint publication;
    bool remote = false;
};
class NativeResultActionObserver {
public:
    virtual ~NativeResultActionObserver() = default;
    virtual void finished(std::optional<NativeResultActionPublication>, std::exception_ptr) = 0;
};

// A source Stage may share an execution Stage with another source Shuffle.
// The source identity and the selected EP coordinates remain explicit.
struct NativeCompiledStage {
    int32_t id = 0;
    uint32_t execution_stage = 0;
    uint32_t output_port = 0;
    std::optional<uint32_t> exchange;
    std::optional<int32_t> shuffle_id;
    std::shared_ptr<const scheduler::NativeStageProvenance> provenance;
    std::vector<int32_t> parents;
    bool broadcast = false; // A build collection ResultStage, never a synthetic Shuffle.
};
struct NativeJobCompilation {
    int32_t result_stage = 0;
    std::vector<NativeCompiledStage> stages;
    std::shared_ptr<const ExecutionPlanValidation> definition;
    std::shared_ptr<const LocalProperties> properties;
    // Each execution gets its own listener; no completion cells enter artifacts.
    std::function<std::shared_ptr<scheduler::JobListener>()> make_listener;
    std::function<void(const std::shared_ptr<const scheduler::ActiveJob> &)> registered;
    std::function<void(std::exception_ptr)> action_failed;
    // Each execution owns its observer until explicit post-detach close, even
    // after terminal notification. No observer is stored in qualified RDD cores.
    std::function<std::unique_ptr<NativeResultActionObserver>(
        std::shared_ptr<const ExecutionPlanSnapshot>)> make_result_observer;
    // Prepare local, already-authenticated metric files on the result pool;
    // returned commit performs no engine work under the completion fence.
    using MetricsPreparation = std::function<std::function<bool()>(const TaskSpec &, const ResultManifest &, bool)>;
    std::function<MetricsPreparation()> make_metrics_completion;

};

// Metadata delivered after the existing publication fence has committed.
// The selected manifest is borrowed from the original materialization owner.
struct NativeResultPartitionReceipt {
    uint32_t output_id = 0;
    std::shared_ptr<const ResultManifest> selected;
    std::shared_ptr<const ExecutionPlanSnapshot> definition;
    uint64_t stage_round = 0; // Observed from the existing DAG, not inferred from a manifest.
    FileFingerprint publication;
    bool remote = false;
};

// Query-owned registration and source object cleanup. Stage transitions,
// Attempts, selected outputs and publication remain with their current owners.
class NativeJobExecution {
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
        std::shared_ptr<const NativeJobCompilation> base_compilation_, next_compilation_;
        std::map<int32_t,const NativeCompiledStage *> definitions_;
        std::set<int32_t> retired_stage_ids_;
        bool graph_ = false;
    };
    NativeJobExecution(std::shared_ptr<const NativeJobCompilation>,
        std::shared_ptr<const ExecutionPlanSnapshot>, std::shared_ptr<StageOutputTracker>, AsyncLogFile);
    // With an observer installed, destruction without explicit post-detach
    // close is a fatal owner-contract violation; no finalizer settles it.
    ~NativeJobExecution();
    NativeJobExecution(const NativeJobExecution &) = delete;
    NativeJobExecution &operator=(const NativeJobExecution &) = delete;
    // Serialized with the original DAG installation. Only uninstantiated source
    // Stages can change; existing objects retain their input domain and parents.
    // Graph replacements carry fresh, validated Stage metadata. Read-only
    // revisions retain it. Listener/action ownership always stays with this Job.
    void replace_unstarted_plan(const ValidatedAdaptivePlan &,
        std::shared_ptr<const NativeJobCompilation> = {});
    void before_begin(std::shared_ptr<const ExecutionPlanSnapshot>, uint32_t stage,
        uint64_t next_round, const std::vector<uint32_t> &missing);
    PlanInstallation prepare_plan(const ValidatedAdaptivePlan &,
        std::shared_ptr<const NativeJobCompilation> = {}) const;
    void install_plan(PlanInstallation);
    void stage_completed(uint32_t stage, uint64_t round);
    void prepare_result(std::shared_ptr<const ExecutionPlanSnapshot>,
        std::shared_ptr<const Materialization>);
    void published(const FileFingerprint &, bool remote) noexcept;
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
