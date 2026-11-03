#pragma once
#include "cspark/master/plan_comparison.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/master/planning.hpp"

namespace cspark {
namespace physical { class PhysicalNode; }
class AqeTelemetry;
class ControlTimings;
struct AdaptiveResultPlan;
struct Materialization;
struct AdaptivePhysicalPlan;
struct AdaptiveOptimizationOptions;
// Live query authority: validates adaptive revisions without recovery records.
class AdaptivePlanState {
public:
    AdaptivePlanState(const ExecutionPlan &original, std::string query);
    explicit AdaptivePlanState(std::shared_ptr<const ExecutionPlanSnapshot> original);
    const std::map<uint32_t,std::shared_ptr<const physical::PhysicalNode>> &physical_revisions() const { return physical_revisions_; }
    ValidatedAdaptivePlan validated_plan() const { return {current_state_, previous_state_ ? previous_state_ : current_state_, computations_}; }
    // Runtime-owned generation and admission share one candidate. The predicate
    // receives small copied metadata sharing the immutable computation graph.
    std::optional<AdaptivePlanRevision> select_and_append(const ExecutionPlan &current,
        uint32_t stage, const Materialization &source, const Materialization *secondary,
        const AdaptiveOptimizationOptions &options, AdaptiveDecisionDiagnostic *diagnostic,
        const AdaptivePhysicalPlan *physical, const std::function<bool(AdaptivePlanRevision)> &admit,
        AqeTelemetry *telemetry = nullptr, ControlTimings *control = nullptr);
    bool append(const ExecutionPlan &current, const Materialization &source,
        const AdaptiveResultPlan &decision, const Materialization *secondary = nullptr,
        AqeTelemetry *telemetry = nullptr, const AdaptivePhysicalPlan *physical = nullptr,
        const AdaptiveOptimizationOptions *options = nullptr);
private:
    std::string query_, original_sha256_;
    std::shared_ptr<const ExecutionPlanSnapshot> current_state_, previous_state_;
    std::vector<uint32_t> computations_;
    std::map<uint32_t,std::shared_ptr<const physical::PhysicalNode>> physical_revisions_;
    uint64_t bytes_ = 0;
    uint32_t revisions_ = 0;
};
enum class QueryFence { None, Cancelled, Failed, Publishing };
// Immutable terminal intent, serialized by the coordinator's terminal mutex.
void write_query_fence(const std::filesystem::path &directory, const std::string &query, QueryFence fence);
QueryFence read_query_fence(const std::filesystem::path &directory, const std::string &query);
// Records expected bytes before final publication. Only fixed query artifacts are allowed.
void save_query_publication(const std::filesystem::path &directory, const std::string &query,
                            const std::string &artifact, const std::filesystem::path &staged);
} // namespace cspark
