#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/adaptive/native_planning.hpp"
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
    require(current_state_->plan().historical_stages.empty(),"initial adaptive plan cannot claim historical Stages");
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

std::optional<AdaptivePlanState::PreparedRevision> AdaptivePlanState::prepare_fragment_coalesce(
        uint32_t stage, std::shared_ptr<const Materialization> source,
        std::shared_ptr<const Materialization> secondary, const AdaptiveOptimizationOptions &options,
        AdaptiveDecisionDiagnostic *diagnostic, const std::function<bool(AdaptivePlanRevision)> &admit) const {
    const auto base = current_state_;
    require(source && stage == base->plan().result_stage && !revisions_, "invalid fragment read base");
    auto rules = options;
    rules.broadcast = rules.skew = rules.non_equi_split = false;
    auto prepared = prepare_revision(base->plan(), stage, *source, secondary.get(), rules, diagnostic, nullptr, admit);
    if (!prepared) return {};
    const auto &decision = prepared->revision();
    require(decision.rule == AdaptiveRule::Coalesce && decision.revised_stages.size() == 1 &&
        decision.revised_stages.front() == stage, "fragment revision must only coalesce the Result");
    // Recheck the exact winning map attempts at commit, after Worker admission.
    const auto retain = [&](const auto &writer) {
        prepared->source_fences_.push_back({writer, writer->statistics.stage_id, writer->generation,
            writer->statistics.selected});
    };
    retain(source);
    if (secondary) retain(secondary);
    prepared->fragment_read_ = true;
    return prepared;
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
        decision.rule == AdaptiveRule::Skew || decision.rule == AdaptiveRule::NonEquiSplit ||
        decision.rule == AdaptiveRule::SourceReplan || decision.rule == AdaptiveRule::LocalRead,
        "source candidate has no supported revision kind");
    const bool graph_replacement = decision.rule == AdaptiveRule::SourceReplan;
    require(graph_replacement || !source_candidate.native_job,
        "source read revision cannot replace native Job compilation");
    std::set<uint32_t> revised;
    for (auto id : decision.revised_stages) require(revised.insert(id).second, "duplicate source revised stage");
    require(!revised.empty() && (revised.count(decision.consumer_stage) ||
        (graph_replacement && std::find(source_candidate.retired_stages.begin(),source_candidate.retired_stages.end(),
            decision.consumer_stage)!=source_candidate.retired_stages.end())), "source candidate omits its consumer stage");
    using Comparison = plan_comparison_detail::Comparison;
    require(Comparison::same_header(base->plan(), decision.snapshot->plan()),
        "source candidate changed the query/result header");
    require(graph_replacement || base->plan().historical_stages==decision.snapshot->plan().historical_stages,
        "source read revision changed historical Stage membership");
    require(graph_replacement || base->plan().stages.size() == decision.snapshot->plan().stages.size(),
        "source read revision changed the closed EP Stage domain");
    std::set<uint32_t> retired;
    for (auto id : source_candidate.retired_stages)
        require(graph_replacement && retired.insert(id).second && !revised.count(id) && !source_ids.count(id),
            "source retirement overlaps revised or selected Stage domain");
    require(graph_replacement || retired.empty(), "source read revision cannot retire Stages");
    std::set<uint32_t> computations;
    for (auto id : source_candidate.changed_computations)
        require(revised.count(id) && computations.insert(id).second, "source computation domain differs from revised stages");
    std::set<uint32_t> found;
    std::set<uint32_t> removed;
    for (const auto &old : base->plan().stages) {
        require(!graph_replacement || !old.table_output, "source graph replacement cannot own table actions");
        const auto next = std::find_if(decision.snapshot->plan().stages.begin(), decision.snapshot->plan().stages.end(),
            [&](const auto &stage) { return stage.id == old.id; });
        if (next == decision.snapshot->plan().stages.end()) {
            require(graph_replacement && retired.count(old.id), "source candidate omitted an undeclared Stage");
            removed.insert(old.id);
            continue;
        }
        require(!retired.count(old.id), "source retired Stage remains in candidate");
        if (!revised.count(old.id)) require(Comparison::same(old, *next), "source candidate changed an undeclared Stage");
        else {
            require(!source_ids.count(old.id), "source candidate rewrites a selected materialization");
            found.insert(old.id);
            require(Comparison::sequence(old.exchanges, next->exchanges) && Comparison::optional(old.table_output, next->table_output),
                "source candidate changed a producer layout or table action");
            if (graph_replacement) for (const auto &exchange : old.exchanges)
                require(stage_output_schema(old,exchange.port) == stage_output_schema(*next,exchange.port),
                    "source graph changed the Schema of a retained cut");
            if (!computations.count(old.id)) require(Comparison::optional(old.native_fragment, next->native_fragment) &&
                Comparison::sequence(old.native_variants, next->native_variants), "source candidate changed undeclared computation");
        }
    }
    require(removed == retired, "source retirement names a foreign Stage");
    for(auto id:decision.snapshot->plan().historical_stages) {
        const auto old=std::find_if(base->plan().stages.begin(),base->plan().stages.end(),[&](const auto &stage) { return stage.id==id; });
        require(old!=base->plan().stages.end() && !revised.count(id) && !retired.count(id),
            "source historical domain must retain an unchanged existing Stage");
    }
    if(!decision.snapshot->plan().historical_stages.empty()) {
        std::map<uint32_t,const PlanStage *> next, previous;
        for(const auto &stage:decision.snapshot->plan().stages)next.emplace(stage.id,&stage);
        for(const auto &stage:base->plan().stages)previous.emplace(stage.id,&stage);
        std::set<uint32_t> active;
        const std::function<void(uint32_t)> visit=[&](uint32_t id) {
            if(!active.insert(id).second)return;
            for(const auto &task:next.at(id)->tasks)for(const auto &input:task.inputs)
                if(input.producer)visit(input.producer->stage_id);
        };
        visit(decision.snapshot->plan().result_stage);
        std::set<uint32_t> historical;
        const std::function<void(uint32_t)> retain=[&](uint32_t id) {
            if(!historical.insert(id).second)return;
            for(const auto &task:next.at(id)->tasks)for(const auto &input:task.inputs)
                if(input.producer)retain(input.producer->stage_id);
        };
        for(auto id:decision.snapshot->plan().historical_stages)retain(id);
        for(const auto &stage:next)if(!active.count(stage.first) || historical.count(stage.first)) {
            require(previous.count(stage.first) && !revised.count(stage.first) &&
                Comparison::same(*stage.second,*previous.at(stage.first)),
                "source historical ancestry must preserve the complete base definition");
            if (std::any_of(stage.second->exchanges.begin(),stage.second->exchanges.end(),
                    [](const auto &exchange) { return exchange.kind==ExchangeKind::Broadcast; }))
                require(!graph_replacement || source_ids.count(stage.first),"historical Broadcast requires a selected build materialization");
        }
    }
    if (graph_replacement) {
        require(decision.task_groups.empty(), "source graph replacement is not a reducer grouping decision");
        for (const auto &next : decision.snapshot->plan().stages) {
            require(!next.table_output, "source graph replacement cannot introduce table actions");
            const auto old = std::find_if(base->plan().stages.begin(),base->plan().stages.end(),
                [&](const auto &stage) { return stage.id == next.id; });
            for (const auto &exchange : next.exchanges) {
                if (exchange.kind == ExchangeKind::Hash) continue;
                // The prefix compiler can keep a selected RoundRobin cut
                // when replacing its consumer with a rectangular Hash writer.
                const bool retained_round_robin = exchange.kind == ExchangeKind::RoundRobin &&
                    source_ids.count(next.id) && old != base->plan().stages.end() && !revised.count(next.id);
                require(source_candidate.native_job && (retained_round_robin ||
                    (exchange.kind == ExchangeKind::Broadcast && exchange.buckets == 1)),
                    "source graph replacement requires a certified Hash, Broadcast or retained RoundRobin cut");
            }
            if (old == base->plan().stages.end()) {
                require(revised.count(next.id) && computations.count(next.id) && !retired_stage_ids_.count(next.id),
                    "source graph has an unsigned or reused new Stage identity");
                found.insert(next.id);
            }
        }
        const auto result = decision.snapshot->plan().result_stage;
        const auto find_result = [&](const ExecutionPlan &plan) -> const PlanStage & {
            const auto stage = std::find_if(plan.stages.begin(),plan.stages.end(),
                [&](const auto &value) { return value.id == result; });
            require(stage != plan.stages.end(), "source graph lost its unique Result");
            return *stage;
        };
        require(stage_output_schema(find_result(base->plan()),base->plan().result_port) ==
            stage_output_schema(find_result(decision.snapshot->plan()),decision.snapshot->plan().result_port),
            "source graph replacement changed Result Schema");
    }
    require(found == revised, "source candidate declares an absent revised Stage");
    AdaptivePlanRevision candidate{decision.snapshot, decision.revised_stages, decision.rule,
        source_candidate.retired_stages, std::move(source_candidate.native_job)};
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
        ValidatedAdaptivePlan(decision.snapshot, base, source_candidate.changed_computations,
            graph_replacement, source_candidate.retired_stages), payload_size, revision);
    prepared.retired_stage_ids_.insert(retired.begin(),retired.end());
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
    graph_replacement_ = prepared.proof_.graph_replacement_;
    retired_stages_.swap(prepared.proof_.retired_stages_);
    retired_stage_ids_.swap(prepared.retired_stage_ids_);
    bytes_ += prepared.bytes_;
    ++revisions_;
}

} // namespace lemo
