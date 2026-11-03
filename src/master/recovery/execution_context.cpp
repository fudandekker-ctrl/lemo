#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/master/planning.hpp"
#include <iomanip>
#include <algorithm>
#include <sstream>
#include "cspark/master/control_timings.hpp"

namespace cspark {
namespace {
void require(bool value, const char *message) {
    if (!value) throw std::runtime_error(std::string("adaptive state: ") + message);
}
constexpr uint64_t adaptive_file_limit = 32ULL*1024*1024;
constexpr uint64_t adaptive_total_limit = 64ULL*1024*1024;
std::string materialization_evidence(const Materialization &source) {
    std::ostringstream out;out<<source.generation<<' '<<encode_stage_statistics(source.statistics);
    for(const auto &block:source.blocks) {
        const auto &id=block.producer;const auto &file=block.output;
        out<<std::quoted(id.query_id)<<' '<<id.stage_id<<' '<<id.task_id<<' '<<id.attempt_id<<' '
            <<file.port<<' '<<file.partition<<' '<<std::quoted(file.path.string())<<' '<<file.rows<<' '<<file.bytes<<'\n';
    }
    return out.str();
}
template<class Writer> void revision_header(Writer &out, const AdaptiveResultPlan &decision) {
    out << "CSPARK_ADAPTIVE_REVISION " << (decision.secondary_source ? 3 : 2) << '\n' << wire_quoted(decision.query_id) << ' '
        << wire_quoted(decision.original_plan_sha256) << ' ';
    out << decision.consumer_stage << ' ' << decision.producer_stage << ' '
        << decision.producer_generation << ' ' << decision.target_bytes << ' ' << decision.selected.size() << '\n';
    for (const auto &id : decision.selected) out << id.task_id << ' ' << id.attempt_id << '\n';
    if (decision.secondary_source) {
        const auto &binding = *decision.secondary_source;
        out << binding.stage << ' ' << binding.generation << ' ' << binding.selected.size() << '\n';
        for (const auto &id : binding.selected) out << id.task_id << ' ' << id.attempt_id << '\n';
    }
}
std::string revision_text(const AdaptiveResultPlan &decision, const std::string &encoded_plan,
    AqeTelemetry *telemetry) {
    AqeTelemetry::Scope payload_encode(telemetry, AqeTelemetry::RecordPayloadEncode);
    std::ostringstream out; revision_header(out, decision);
    out << std::quoted(encoded_plan) << '\n';
    const auto text = out.str(); require(text.size() <= adaptive_file_limit, "adaptive record too large");
    return text;
}
uint64_t revision_size(const AdaptiveResultPlan &decision, AqeTelemetry *telemetry) {
    AqeTelemetry::Scope payload_size(telemetry, AqeTelemetry::RecordPayloadEncode);
    WireSizeCounter counter; revision_header(counter, decision);
    counter << decision.snapshot->wire_size().quoted() << '\n';
    return counter.size().bytes;
}
std::string adaptive_text(const ExecutionPlan &original,
    const Materialization &source, const AdaptiveResultPlan &decision, const Materialization *secondary,
    const std::string &original_sha256, AqeTelemetry *telemetry, ExecutionPlan *validated, const AdaptivePhysicalPlan *physical, const AdaptiveOptimizationOptions *options, std::shared_ptr<const physical::PhysicalNode> *physical_node) {
    require(bool(decision.secondary_source) == bool(secondary), "adaptive source count mismatch");
    AqeTelemetry::Scope candidate_timer(telemetry, AqeTelemetry::RecordCandidate);
    const auto consumer = std::find_if(original.stages.begin(),original.stages.end(),[&](const auto &s){return s.id == decision.consumer_stage;});
    require(decision.rule==AdaptiveRule::Coalesce || (physical && options && secondary),"missing physical AQE context");
    const auto candidate = decision.rule!=AdaptiveRule::Coalesce ? replan_physical_stage(*physical,original,decision.consumer_stage,source,*secondary,*options) : consumer != original.stages.end() && !consumer->shuffle_reads.empty() ?
        coalesce_shuffle_reads(original,decision.consumer_stage,source,secondary,decision.target_bytes) :
        coalesce_stage_partitions(original,decision.consumer_stage,source,decision.target_bytes);
    require(candidate.has_value() && candidate->rule==decision.rule && candidate->producer_generation == decision.producer_generation &&
        candidate->producer_stage == decision.producer_stage && candidate->original_plan_sha256 == decision.original_plan_sha256 &&
        candidate->revised_stages == decision.revised_stages && candidate->task_groups == decision.task_groups &&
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
    *physical_node=candidate->selected_node;
    candidate_check.stop();
    AqeTelemetry::Scope base_digest(telemetry, AqeTelemetry::RecordBaseDigest);
    require(original_sha256 == decision.original_plan_sha256,
        "adaptive original plan digest mismatch");
    base_digest.stop();
    return revision_text(*candidate,encoded_plan,telemetry);
}
} // namespace

AdaptivePlanState::AdaptivePlanState(const ExecutionPlan &original, std::string query)
    : AdaptivePlanState(make_plan_snapshot(original,query)) {}
AdaptivePlanState::AdaptivePlanState(std::shared_ptr<const ExecutionPlanSnapshot> original)
    : query_(original ? original->query() : std::string{}), current_state_(std::move(original)) {
    require(bool(current_state_), "missing original plan snapshot");
    original_sha256_ = fingerprint_bytes(current_state_->wire()).sha256;
}
std::optional<AdaptivePlanRevision> AdaptivePlanState::select_and_append(const ExecutionPlan &current,
    uint32_t stage, const Materialization &source, const Materialization *secondary,
    const AdaptiveOptimizationOptions &options, AdaptiveDecisionDiagnostic *diagnostic,
    const AdaptivePhysicalPlan *physical, const std::function<bool(AdaptivePlanRevision)> &admit,
    AqeTelemetry *telemetry, ControlTimings *control) {
    std::optional<ControlTimings::Scope> selection_timer;
    if(control)selection_timer.emplace(*control,ControlTimings::AqeDecision);
    if(revisions_>=64)return {};
    const auto proof=validated_plan();
    const auto revision=revisions_;
    const auto source_evidence=materialization_evidence(source);
    const auto secondary_evidence=secondary?materialization_evidence(*secondary):std::string{};
    require(proof.matches(current,source.statistics.query_id),"adaptive current plan differs from live state");
    AqeTelemetry::Scope candidate_timer(telemetry,AqeTelemetry::RecordCandidate);
    auto decision=physical && secondary ? replan_physical_stage(*physical,current,stage,source,*secondary,options,&proof) : std::nullopt;
    if(!decision)decision=select_adaptive_plan(current,stage,source,secondary,options,diagnostic,&proof);
    candidate_timer.stop();
    if(!decision)return {};
    require(decision->snapshot && decision->snapshot->query()==query_, "missing candidate snapshot");
    AdaptivePlanRevision candidate{decision->snapshot, decision->revised_stages, decision->rule};
    if(admit && !admit(candidate))return {};
    require(revisions_==revision && proof.matches(current,query_) &&
        source_evidence==materialization_evidence(source) &&
        secondary_evidence==(secondary?materialization_evidence(*secondary):std::string{}),
        "adaptive input changed during admission");
    if(selection_timer)selection_timer->stop();
    std::optional<ControlTimings::Scope> record_timer;
    if(control)record_timer.emplace(*control,ControlTimings::AqeRecord);
    require(decision->query_id==query_ && decision->original_plan_sha256==original_sha256_,"adaptive source identity differs");
    const auto payload_size=revision_size(*decision,telemetry);
    if(payload_size>adaptive_file_limit || payload_size>adaptive_total_limit-bytes_) {
        if(diagnostic)diagnostic->coalesce_reason="revision-budget";
        return {};
    }
    computations_.clear();
    if(decision->rule!=AdaptiveRule::Coalesce)computations_.push_back(decision->consumer_stage);
    if(decision->selected_node)physical_revisions_.insert_or_assign(decision->consumer_stage,decision->selected_node);
    previous_state_=current_state_;current_state_=decision->snapshot;bytes_+=payload_size;++revisions_;
    return candidate;
}
bool AdaptivePlanState::append(const ExecutionPlan &current, const Materialization &source,
    const AdaptiveResultPlan &decision, const Materialization *secondary,
    AqeTelemetry *telemetry, const AdaptivePhysicalPlan *physical, const AdaptiveOptimizationOptions *options) {
    if (revisions_ >= 64) return false;
    require(decision.query_id == query_ && same_adaptive_plan(current, current_state_->plan()), "adaptive current plan differs from live state");
    ExecutionPlan next;
    std::shared_ptr<const physical::PhysicalNode> selected_node;
    const auto payload = adaptive_text(current, source, decision, secondary, original_sha256_, telemetry, &next, physical, options, &selected_node);
    if (payload.size() > adaptive_file_limit || payload.size() > adaptive_total_limit - bytes_) return false;
    computations_.clear();
    if(decision.rule!=AdaptiveRule::Coalesce)computations_.push_back(decision.consumer_stage);
    if(selected_node)physical_revisions_.insert_or_assign(decision.consumer_stage,std::move(selected_node));
    auto next_state = make_plan_snapshot(std::move(next), query_, current_state_);
    previous_state_ = current_state_;
    current_state_ = std::move(next_state);
    bytes_ += payload.size(); ++revisions_;
    return true;
}

} // namespace cspark
