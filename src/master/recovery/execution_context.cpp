#include "cspark/master/adaptive_plan_state.hpp"
#include "cspark/master/planning.hpp"
#include <iomanip>
#include <sstream>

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
    for (const auto &id : source.statistics.selected)
        if (const auto *empty = source.blocks.empty_buckets(id.task_id))
            for (const auto &port : empty->ports()) {
                out << "empty " << id.task_id << ' ' << id.attempt_id << ' ' << port.first << ' ' << port.second.buckets;
                for (auto word : port.second.words) out << ' ' << word;
                out << '\n';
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
uint64_t revision_size(const AdaptiveResultPlan &decision) {
    WireSizeCounter counter; revision_header(counter, decision);
    counter << decision.snapshot->wire_size().quoted() << '\n';
    return counter.size().bytes;
}
} // namespace

AdaptivePlanState::AdaptivePlanState(const ExecutionPlan &original, std::string query)
    : AdaptivePlanState(make_plan_snapshot(original,query)) {}
AdaptivePlanState::AdaptivePlanState(std::shared_ptr<const ExecutionPlanSnapshot> original)
    : query_(original ? original->query() : std::string{}), current_state_(std::move(original)) {
    require(bool(current_state_), "missing original plan snapshot");
    original_sha256_ = current_state_->sha256();
}
std::optional<AdaptivePlanState::PreparedRevision> AdaptivePlanState::prepare_revision(const ExecutionPlan &current,
    uint32_t stage, const Materialization &source, const Materialization *secondary,
    const AdaptiveOptimizationOptions &options, AdaptiveDecisionDiagnostic *diagnostic,
    const AdaptivePhysicalPlan *physical, const std::function<bool(AdaptivePlanRevision)> &admit,
    const AdaptiveShuffleStatistics *statistics) const {
    if(diagnostic)*diagnostic={};
    if(revisions_>=64) {
        if(diagnostic)diagnostic->outcome="revision-count-limit";
        return {};
    }
    const auto proof=validated_plan();
    const auto revision=revisions_;
    const auto source_evidence=materialization_evidence(source);
    const auto secondary_evidence=secondary?materialization_evidence(*secondary):std::string{};
    require(proof.matches(current,source.statistics.query_id),"adaptive current plan differs from live state");
    auto decision=physical && secondary ? replan_physical_stage(*physical,current,stage,source,*secondary,options,&proof,diagnostic) : std::nullopt;
    if(!decision)decision=select_adaptive_plan(current,stage,source,secondary,options,diagnostic,&proof,statistics);

    if(!decision)return {};
    require(decision->snapshot && decision->snapshot->query()==query_, "missing candidate snapshot");
    AdaptivePlanRevision candidate{decision->snapshot, decision->revised_stages, decision->rule};
    if(diagnostic)diagnostic->candidate=decision->rule;
    if(admit && !admit(candidate)) {
        if(diagnostic)diagnostic->outcome="worker-capability-rejected";
        return {};
    }
    require(revisions_==revision && proof.matches(current,query_) &&
        source_evidence==materialization_evidence(source) &&
        secondary_evidence==(secondary?materialization_evidence(*secondary):std::string{}),
        "adaptive input changed during admission");

    require(decision->query_id==query_ && decision->original_plan_sha256==original_sha256_,"adaptive source identity differs");
    const auto payload_size=revision_size(*decision);
    if(payload_size>adaptive_file_limit || payload_size>adaptive_total_limit-bytes_) {
        if(diagnostic)diagnostic->outcome="revision-byte-limit";
        return {};
    }
    std::vector<uint32_t> computations;
    if(decision->rule==AdaptiveRule::Broadcast || decision->rule==AdaptiveRule::Skew)
        computations.push_back(decision->consumer_stage);
    if(diagnostic)diagnostic->outcome="admitted";
    return PreparedRevision(this, std::move(candidate),
        ValidatedAdaptivePlan(decision->snapshot, current_state_, computations), payload_size, revision);
}

void AdaptivePlanState::commit_revision(PreparedRevision prepared,
    const std::function<void(const PreparedRevision &)> &install) {
    require(prepared.owner_ == this && prepared.base_revision_ == revisions_ &&
        prepared.proof_.base_ == current_state_ && prepared.proof_.snapshot_,
        "prepared revision no longer follows installed plan");
    require(bool(install), "missing revision installation");
    install(prepared);
    previous_state_ = std::move(current_state_);
    current_state_ = std::move(prepared.proof_.snapshot_);
    computations_.swap(prepared.proof_.computations_);
    bytes_ += prepared.bytes_;
    ++revisions_;
}

} // namespace cspark
