#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/master/planning.hpp"
#include <iomanip>
#include <algorithm>
#include <sstream>

namespace cspark {
namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(std::string("adaptive state: ") + message);
}
constexpr uint64_t adaptive_file_limit = 32ULL*1024*1024;
constexpr uint64_t adaptive_total_limit = 64ULL*1024*1024;
std::string adaptive_text(const ExecutionPlan &original,
    const Materialization &source, const CoalescedResultPlan &decision, const Materialization *secondary,
    const std::string &original_sha256, AqeTelemetry *telemetry, ExecutionPlan *validated,
    const NativeAdaptiveInspector &inspector) {
    require(bool(decision.secondary_source) == bool(secondary), "adaptive source count mismatch");
    require(unsigned(decision.broadcast_right)+unsigned(decision.skew_left)+unsigned(decision.skew_pair)+unsigned(decision.skew_consumers) <= 1, "ambiguous adaptive transformation");
    require(!(decision.broadcast_right || decision.skew_left || decision.skew_pair || decision.skew_consumers) || secondary, "Join decision requires both sources");
    AqeTelemetry::Scope candidate_timer(telemetry, AqeTelemetry::RecordCandidate);
    const auto consumer = std::find_if(original.stages.begin(),original.stages.end(),[&](const auto &s){return s.id == decision.consumer_stage;});
    const auto candidate = consumer != original.stages.end() && !consumer->shuffle_reads.empty() ?
        coalesce_shuffle_reads(original,decision.consumer_stage,source,secondary,decision.target_bytes) : decision.skew_consumers ? split_skew_join_with_consumers(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        decision.skew_pair ? split_paired_skew_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        decision.skew_left ? split_skew_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        decision.broadcast_right ? broadcast_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        secondary ? coalesce_join_partitions(original, decision.consumer_stage, source, *secondary, decision.target_bytes, inspector) :
        coalesce_stage_partitions(original, decision.consumer_stage, source, decision.target_bytes);
    require(candidate.has_value() && candidate->producer_generation == decision.producer_generation &&
        candidate->producer_stage == decision.producer_stage && candidate->original_plan_sha256 == decision.original_plan_sha256 &&
        candidate->broadcast_right == decision.broadcast_right && candidate->skew_left == decision.skew_left && candidate->skew_pair == decision.skew_pair && candidate->skew_consumers == decision.skew_consumers && candidate->revised_stages == decision.revised_stages && candidate->task_groups == decision.task_groups &&
        candidate->selected == decision.selected && candidate->query_id == decision.query_id, "adaptive decision differs from materialization");
    candidate_timer.stop();
    AqeTelemetry::Scope encode_timer(telemetry, AqeTelemetry::RecordPlanEncode);
    auto encoded_plan = encode_plan(decision.plan, decision.query_id, validated);
    encode_timer.stop();
    AqeTelemetry::Scope candidate_check(telemetry, AqeTelemetry::RecordCandidateCheck);
    require(same_adaptive_plan(candidate->plan, decision.plan), "adaptive decision differs from materialization");
    if (secondary) require(candidate->secondary_source && candidate->secondary_source->stage == decision.secondary_source->stage &&
        candidate->secondary_source->generation == decision.secondary_source->generation &&
        candidate->secondary_source->selected == decision.secondary_source->selected, "adaptive secondary source mismatch");
    candidate_check.stop();
    AqeTelemetry::Scope base_digest(telemetry, AqeTelemetry::RecordBaseDigest);
    require(original_sha256 == decision.original_plan_sha256,
        "adaptive original plan digest mismatch");
    base_digest.stop();
    AqeTelemetry::Scope payload_encode(telemetry, AqeTelemetry::RecordPayloadEncode);
    std::ostringstream out;
    out << "CSPARK_RESULT_COALESCING " << (decision.skew_consumers ? 7 : (decision.skew_pair ? 6 : (decision.skew_left ? 5 : (decision.broadcast_right ? 4 : (secondary ? 3 : 2))))) << '\n' << std::quoted(decision.query_id) << ' '
        << std::quoted(decision.original_plan_sha256) << ' ';
    if (decision.skew_consumers) out << std::quoted("skew_consumers") << ' ';
    else if (decision.skew_pair) out << std::quoted("skew_pair") << ' ';
    else if (decision.skew_left) out << std::quoted("skew_left") << ' ';
    else if (decision.broadcast_right) out << std::quoted("broadcast_right") << ' ';
    out << candidate->consumer_stage << ' ' << candidate->producer_stage << ' '
        << candidate->producer_generation << ' ' << decision.target_bytes << ' ' << decision.selected.size() << '\n';
    for (const auto &id : decision.selected) out << id.task_id << ' ' << id.attempt_id << '\n';
    if (secondary) {
        const auto &binding = *candidate->secondary_source;
        out << binding.stage << ' ' << binding.generation << ' ' << binding.selected.size() << '\n';
        for (const auto &id : binding.selected) out << id.task_id << ' ' << id.attempt_id << '\n';
    }
    out << std::quoted(encoded_plan) << '\n';
    const auto text = out.str(); require(text.size() <= 32 * 1024 * 1024, "adaptive record too large");
    return text;
}
} // namespace

AdaptivePlanState::AdaptivePlanState(const ExecutionPlan &original, std::string query, NativeAdaptiveInspector inspector)
    : query_(std::move(query)), native_inspector_(std::move(inspector)) {
    const auto bytes = encode_plan(original, query_);
    original_sha256_ = fingerprint_bytes(bytes).sha256;
    current_state_ = decode_plan(bytes, query_);
}
bool AdaptivePlanState::append(const ExecutionPlan &current, const Materialization &source,
    const CoalescedResultPlan &decision, const Materialization *secondary,
    AqeTelemetry *telemetry, AdaptiveDiagnostics *) {
    if (revisions_ >= 64) return false;
    require(decision.query_id == query_ && same_adaptive_plan(current, current_state_), "adaptive current plan differs from live state");
    ExecutionPlan next;
    const auto payload = adaptive_text(current, source, decision, secondary, original_sha256_, telemetry, &next,native_inspector_);
    if (payload.size() > adaptive_file_limit || payload.size() > adaptive_total_limit - bytes_) return false;
    current_state_ = std::move(next);
    bytes_ += payload.size(); ++revisions_;
    return true;
}

} // namespace cspark
