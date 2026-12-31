#pragma once
#include "lemo/plan/plan.hpp"
#include "lemo/common/fingerprint.hpp"
#include <exception>
#include <functional>
#include <optional>
#include <memory>
#include <map>
#include <utility>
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
// Only the read application can issue this attachment, while it still
// owns the fixed input and the newly validated plan. The provenance shared
// object itself is the per-compilation identity, never an EP or RDD id.
class FragmentJobBinding final {
public:
    using Writers = std::map<std::pair<uint32_t, uint32_t>, // EP stage and output port
        std::shared_ptr<const scheduler::NativeStageProvenance>>;
private:
    friend class NativeReadPlanningApplication;
    FragmentJobBinding(std::shared_ptr<const ExecutionPlanValidation> proof,
            std::shared_ptr<const scheduler::NativeStageProvenance> origin,
            Writers producers, std::optional<uint32_t> coalesce)
        : definition(std::move(proof)), provenance(std::move(origin)), writers(std::move(producers)),
          coalesce_result(coalesce) {}
public:
    const std::shared_ptr<const ExecutionPlanValidation> definition;
    const std::shared_ptr<const scheduler::NativeStageProvenance> provenance;
    const Writers writers;
    // EP stage authorized for a single native read revision before its first attempt.
    const std::optional<uint32_t> coalesce_result;
};
struct NativeJobCompilation {
    enum class Action { Result, TableWrite, ExchangePreparation };
    Action action = Action::Result;
    // The source AQE action has already selected this frozen native graph.
    // DAG output recovery remains active; legacy native rule selection does not.
    bool source_plan_selected = false;
    int32_t result_stage = 0;
    // Execution Stage ids, restricted to actual Exchange producers. The
    // original Result remains a schema/lineage description and is not run.
    std::vector<uint32_t> preparation_stages;
    std::vector<NativeCompiledStage> stages;
    std::shared_ptr<const ExecutionPlanValidation> definition;
    std::shared_ptr<const LocalProperties> properties;
    std::shared_ptr<const FragmentJobBinding> fragment;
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

// A complete selected table partition handed to the existing write publisher.
// This is neither a query-result file receipt nor confirmation of table commit.
struct NativeTablePartitionReceipt {
    uint32_t output_id = 0;
    std::shared_ptr<const ResultManifest> selected;
    std::shared_ptr<const ExecutionPlanSnapshot> definition;
    uint64_t stage_round = 0;
};

} // namespace lemo
