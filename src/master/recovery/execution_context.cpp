#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/master/planning.hpp"
#include <iomanip>
#include <algorithm>
#include <set>
#include <sstream>

namespace lemo {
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
    out << "LEMO_ADAPTIVE_REVISION " << (decision.secondary_source ? 3 : 2) << '\n' << wire_quoted(decision.query_id) << ' '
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

std::optional<AdaptivePlanState::PreparedRevision> AdaptivePlanState::prepare_source_revision(
        SourceAdaptiveRevision source_candidate, const CurrentMaterialization &current_source,
        const std::function<bool(AdaptivePlanRevision)> &admit, AdaptiveDecisionDiagnostic *diagnostic) const {
    if (diagnostic) *diagnostic = {};
    if (revisions_ >= 64) { if (diagnostic) diagnostic->outcome = "revision-count-limit"; return {}; }
    const auto base = current_state_;
    const auto revision = revisions_;
    auto &decision = source_candidate.decision;
    require(source_candidate.base == base && decision.snapshot && decision.snapshot->query() == query_,
        "source candidate does not follow the current EP snapshot");
    require(decision.query_id == query_ && decision.original_plan_sha256 == original_sha256_,
        "source candidate changed query/original definition identity");
    require(bool(current_source) && !source_candidate.sources.empty(), "source candidate requires actual selected materializations");
    std::set<uint32_t> source_ids;
    std::vector<std::string> evidence;
    for (const auto &source : source_candidate.sources) {
        require(source && source->generation && source->statistics.query_id == query_ &&
            source_ids.insert(source->statistics.stage_id).second &&
            current_source(source->statistics.stage_id) == source, "source candidate uses stale or foreign materialization");
        evidence.push_back(materialization_evidence(*source));
    }
    const auto primary = std::find_if(source_candidate.sources.begin(), source_candidate.sources.end(), [&](const auto &source) {
        return source->statistics.stage_id == decision.producer_stage;
    });
    require(primary != source_candidate.sources.end() && (*primary)->generation == decision.producer_generation &&
        (*primary)->statistics.selected == decision.selected, "source primary materialization binding differs");
    if (decision.secondary_source) {
        const auto &binding = *decision.secondary_source;
        const auto secondary = std::find_if(source_candidate.sources.begin(), source_candidate.sources.end(), [&](const auto &source) {
            return source->statistics.stage_id == binding.stage;
        });
        require(secondary != source_candidate.sources.end() && (*secondary)->generation == binding.generation &&
            (*secondary)->statistics.selected == binding.selected, "source secondary materialization binding differs");
    }
    require(decision.rule == AdaptiveRule::Coalesce || decision.rule == AdaptiveRule::Broadcast ||
        decision.rule == AdaptiveRule::Skew || decision.rule == AdaptiveRule::NonEquiSplit,
        "source candidate has no supported revision kind");
    std::set<uint32_t> revised;
    for (auto id : decision.revised_stages) require(revised.insert(id).second, "duplicate source revised stage");
    require(!revised.empty() && revised.count(decision.consumer_stage), "source candidate omits its consumer stage");
    using Comparison = plan_comparison_detail::Comparison;
    require(Comparison::same_header(base->plan(), decision.snapshot->plan()) &&
        base->plan().stages.size() == decision.snapshot->plan().stages.size(), "source candidate changed the closed EP stage/header domain");
    std::set<uint32_t> computations;
    for (auto id : source_candidate.changed_computations)
        require(revised.count(id) && computations.insert(id).second, "source computation domain differs from revised stages");
    std::set<uint32_t> found;
    for (const auto &old : base->plan().stages) {
        const auto next = std::find_if(decision.snapshot->plan().stages.begin(), decision.snapshot->plan().stages.end(),
            [&](const auto &stage) { return stage.id == old.id; });
        require(next != decision.snapshot->plan().stages.end(), "source candidate changed Stage identity");
        if (!revised.count(old.id)) require(Comparison::same(old, *next), "source candidate changed an undeclared Stage");
        else {
            found.insert(old.id);
            require(Comparison::sequence(old.exchanges, next->exchanges) && Comparison::optional(old.table_output, next->table_output),
                "source candidate changed a producer layout or table action");
            if (!computations.count(old.id)) require(Comparison::optional(old.native_fragment, next->native_fragment) &&
                Comparison::sequence(old.native_variants, next->native_variants), "source candidate changed undeclared computation");
        }
    }
    require(found == revised, "source candidate declares an absent revised Stage");
    AdaptivePlanRevision candidate{decision.snapshot, decision.revised_stages, decision.rule};
    if (diagnostic) diagnostic->candidate = decision.rule;
    const bool admitted = !admit || admit(candidate);
    require(current_state_ == base && revisions_ == revision, "source candidate base changed during admission");
    for (size_t i = 0; i < source_candidate.sources.size(); ++i) {
        const auto &source = source_candidate.sources[i];
        require(current_source(source->statistics.stage_id) == source && materialization_evidence(*source) == evidence[i],
            "source selected materialization changed during admission");
    }
    if (!admitted) { if (diagnostic) diagnostic->outcome = "worker-capability-rejected"; return {}; }
    const auto payload_size = revision_size(decision);
    if (payload_size > adaptive_file_limit || payload_size > adaptive_total_limit - bytes_) {
        if (diagnostic) diagnostic->outcome = "revision-byte-limit";
        return {};
    }
    if (diagnostic) diagnostic->outcome = "admitted";
    PreparedRevision prepared(this, std::move(candidate),
        ValidatedAdaptivePlan(decision.snapshot, base, source_candidate.changed_computations), payload_size, revision);
    for (auto &source : source_candidate.sources) {
        const auto stage = source->statistics.stage_id;
        const auto generation = source->generation;
        auto selected = source->statistics.selected;
        prepared.source_fences_.push_back({std::move(source), stage, generation, std::move(selected)});
    }
    return prepared;
}

void AdaptivePlanState::commit_revision(PreparedRevision prepared,
    const std::function<void(const PreparedRevision &)> &install, const CurrentMaterialization &current_source) {
    require(prepared.owner_ == this && prepared.base_revision_ == revisions_ &&
        prepared.proof_.base_ == current_state_ && prepared.proof_.snapshot_,
        "prepared revision no longer follows installed plan");
    require(bool(install), "missing revision installation");
    if (!prepared.source_fences_.empty()) {
        require(bool(current_source), "source revision commit requires fresh materialization checks");
        for (const auto &fence : prepared.source_fences_)
            require(current_source(fence.stage) == fence.source && fence.source->generation == fence.generation &&
                fence.source->statistics.stage_id == fence.stage && fence.source->statistics.selected == fence.selected,
                "source materialization invalidated before revision commit");
    }
    install(prepared);
    previous_state_ = std::move(current_state_);
    current_state_ = std::move(prepared.proof_.snapshot_);
    computations_.swap(prepared.proof_.computations_);
    bytes_ += prepared.bytes_;
    ++revisions_;
}

} // namespace lemo
