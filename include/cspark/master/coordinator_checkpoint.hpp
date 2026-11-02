#pragma once
#include "cspark/master/plan_comparison.hpp"
#include "cspark/plan/native_adaptive.hpp"
#include "cspark/storage/immutable_file.hpp"

namespace cspark {
class AqeTelemetry;
struct CoalescedResultPlan;
struct Materialization;
// Live query authority: validates adaptive revisions without recovery records.
class AdaptivePlanState {
public:
    AdaptivePlanState(const ExecutionPlan &original, std::string query, NativeAdaptiveInspector inspector = {});
    ValidatedAdaptivePlan validated_plan() const { return {current_state_, query_}; }
    bool append(const ExecutionPlan &current, const Materialization &source,
        const CoalescedResultPlan &decision, const Materialization *secondary = nullptr,
        AqeTelemetry *telemetry = nullptr);
private:
    std::string query_, original_sha256_;
    ExecutionPlan current_state_;
    NativeAdaptiveInspector native_inspector_;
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
