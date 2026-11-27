#include "lemo/cli/native_source_replan.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/plan/comparison.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/rdd/map_output_statistics.hpp"
#include <algorithm>
#include <numeric>
#include <set>
#include <tuple>

namespace lemo {
namespace {
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
[[noreturn]] void unsupported(const std::string &message) {
    throw execution::UnsupportedQueryExecutionPath("source read replay: " + message);
}
struct ReadLayout { std::vector<uint32_t> boundaries, padding; };
ReadLayout ordinary_boundaries(const NativeSourceReplanCompilation::Input &input,
        const ExecutionPlan &base, const std::shared_ptr<const MapOutputStatistics> &statistics) {
    const auto producer = std::find_if(base.stages.begin(),base.stages.end(),[&](const auto &stage) {
        return stage.id == input.producer_stage;
    });
    require(producer != base.stages.end(),"source read replay lost its original producer");
    if (input.partition_specs.empty()) {
        if (!producer->tasks.empty()) unsupported("zero-partition read would omit real mapper outputs");
        return {};
    }
    if (input.partition_specs.size()==1) {
        const auto *range = dynamic_cast<const execution::CoalescedPartitionSpec *>(input.partition_specs.front().get());
        if (range && range->start_reducer_index==0 && range->end_reducer_index==0) {
            if (!producer->tasks.empty()) unsupported("empty reducer spec would omit real mapper outputs");
            return {{0,0},{}};
        }
    }
    ReadLayout layout{{0},{}};
    uint32_t previous_end = 0;
    const auto prove_empty = [&](uint32_t begin,uint32_t end) {
        if (begin==end) return;
        if (!producer->tasks.empty() && !statistics) unsupported("omitted reducers need current published MapStats");
        if (statistics) require(statistics->shuffle_id()==input.shuffle_id &&
            statistics->bytes_by_partition_id().size()==input.buckets,"source padding statistics changed their actual Shuffle domain");
        for (auto bucket=begin;bucket<end;++bucket) {
            if (statistics && statistics->bytes_by_partition_id()[bucket]) unsupported("source omitted a nonempty reducer");
            layout.padding.push_back(bucket);
        }
    };
    for (const auto &spec : input.partition_specs) {
        const auto *range = dynamic_cast<const execution::CoalescedPartitionSpec *>(spec.get());
        if (!range) unsupported("mapper/split specifications need their native input-domain lowering");
        require(range->start_reducer_index>=0 && range->end_reducer_index>range->start_reducer_index &&
            uint32_t(range->start_reducer_index)>=previous_end && uint32_t(range->end_reducer_index)<=input.buckets,
            "source ordinary read specs changed or overlapped original reducer coordinates");
        const auto begin = uint32_t(range->start_reducer_index);
        prove_empty(previous_end,begin);
        if (previous_end) layout.boundaries.push_back(begin);
        previous_end = uint32_t(range->end_reducer_index);
    }
    prove_empty(previous_end,input.buckets);
    layout.boundaries.push_back(input.buckets);
    // The shared source-layout proof also checks ordinary reducer reads. Add
    // only the omitted cells already justified by this exact MapStats/zero-map
    // witness; unknown or nonempty cells are never padding.
    auto ranges=input.read_ranges;
    for (auto reducer:layout.padding) ranges.push_back({0,input.mappers,reducer,reducer+1});
    require(complete_shuffle_read_layout(input.mappers,input.buckets,ranges),
        "source read replay has overlapping or incomplete mapper/reducer coverage");
    return layout;
}
} // namespace

void NativeSourceReplanCompilation::replay_reads(execution::PlanningOwnerAccess &access,
        NativeSourceReplanPrefix &prefix) const {
    validate_current_inputs(access);
    require(prefix.base_==base_ && prefix.definition_ && prefix.native_job_ && !prefix.read_specs_replayed_,
        "source read replay requires its unconsumed actual prefix");
    using Key = std::tuple<uint32_t,uint32_t,uint32_t>;
    struct Fact { size_t input; const NativeResultPlanBinding::ReadInput *read; };
    std::map<Key,Fact> facts;
    std::vector<std::vector<uint32_t>> boundaries;
    std::vector<bool> changed;
    const std::set<uint32_t> editable(prefix.revised_.begin(),prefix.revised_.end());
    std::set<uint32_t> consumers;
    for (size_t i=0;i<inputs_.size();++i) {
        const auto &input = inputs_[i];
        const auto source = access.cast<const execution::adaptive::ShuffleQueryStageExec>(access.borrow(boundaries_[i].stage));
        const auto statistics = source->is_materialized()?source->map_stats():execution::adaptive::ShuffleQueryStageExec::MapStatsPtr{};
        auto layout = ordinary_boundaries(input,base_->plan(),statistics);
        boundaries.push_back(std::move(layout.boundaries));
        if (!layout.padding.empty()) prefix.padding_.push_back({i,std::move(layout.padding),statistics});
        std::vector<uint32_t> original(size_t(input.buckets)+1);
        std::iota(original.begin(),original.end(),0);
        changed.push_back(boundaries.back()!=original);
        for (const auto &read : input.native_reads) {
            const auto stage = prefix.stage_ids_.at(read.stage);
            require(editable.count(stage),"source read replay targets an authenticated prefix Stage");
            consumers.insert(stage);
            const auto inserted = facts.emplace(Key{stage,read.task,read.port},Fact{i,&read});
            if (!inserted.second) {
                const auto previous = inserted.first->second.input;
                require(boundaries.at(previous)==boundaries.back() &&
                    inputs_[previous].producer_stage==input.producer_stage &&
                    inputs_[previous].output_port==input.output_port && inputs_[previous].shuffle_id==input.shuffle_id,
                    "distinct source read specs were collapsed into one native Task input");
            }
        }
    }
    std::vector<SourceShuffleReadBoundaries> requests;
    std::set<Key> consumed;
    for (auto stage : consumers) {
        const auto &analysis = prefix.definition_->shuffle_read_analysis(stage);
        for (const auto &group : analysis.groups) {
            const std::vector<uint32_t> *selected = nullptr;
            bool revised = false, complete = true;
            std::vector<Key> members;
            for (const auto &port : group.inputs) for (size_t j=0;j<group.tasks.size();++j) {
                const Key key{stage,group.tasks[j],port.port};
                const auto found = facts.find(key);
                if (found==facts.end()) { complete=false; continue; }
                const auto &fact = found->second;
                require(prefix.exchange_ids_.at(fact.read->exchange)==port.exchange && fact.read->read_group==port.read_group &&
                    fact.read->original_partition==group.boundaries.at(j) && group.boundaries.at(j+1)==group.boundaries[j]+1,
                    "source read proof changed its original native reducer occurrence");
                const auto &layout = boundaries.at(fact.input);
                if (selected && *selected!=layout) unsupported("joint native inputs have different source-selected reducer layouts");
                selected = &layout; revised = revised || changed.at(fact.input); members.push_back(key);
            }
            if (!revised) continue;
            if (!complete || !selected) unsupported("joint read group includes an input without source occurrence evidence");
            requests.push_back({stage,group.id,*selected});
            consumed.insert(members.begin(),members.end());
        }
    }
    for (size_t i=0;i<inputs_.size();++i) if (changed[i]) for (const auto &read : inputs_[i].native_reads)
        if (!consumed.count({prefix.stage_ids_.at(read.stage),read.task,read.port}))
            unsupported("changed source occurrence has no certified complete native read group");
    if (!requests.empty()) {
        auto validation = prefix.native_job_->definition;
        std::string reason;
        auto replayed = replay_source_shuffle_read_boundaries(prefix.definition_,requests,validation,&reason);
        if (!replayed) unsupported(reason);
        // This compiler may only edit its newly lowered suffix. A source read
        // decision never thaws an existing recovery/selection contract.
        for (auto id : prefix.retained_) {
            const auto find = [&](const ExecutionPlan &plan) -> const PlanStage & {
                const auto stage = std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &value) { return value.id==id; });
                require(stage!=plan.stages.end(),"source read replay lost a retained Stage"); return *stage;
            };
            require(plan_comparison_detail::Comparison::same(find(prefix.definition_->plan()),find(replayed->plan())),
                "source read replay changed an authenticated prefix");
        }
        auto job = std::make_shared<NativeJobCompilation>(*prefix.native_job_);
        job->definition = std::move(validation);
        prefix.definition_ = std::move(replayed); prefix.native_job_ = std::move(job);
    }
    validate_current_inputs(access);
    for (const auto &padding : prefix.padding_) if (padding.statistics) {
        const auto source = access.cast<const execution::adaptive::ShuffleQueryStageExec>(access.borrow(boundaries_.at(padding.input).stage));
        require(source->is_materialized() && source->map_stats()==padding.statistics,
            "source padding publication changed during input replay");
    }
    prefix.read_specs_replayed_ = true;
}
void NativeSourceReplanCompilation::validate_prefix(execution::PlanningOwnerAccess &access,
        const NativeSourceReplanPrefix &prefix) const {
    validate_current_inputs(access);
    require(prefix.base_==base_ && prefix.definition_ && prefix.native_job_ && prefix.read_specs_replayed_ &&
        execution_plan_matches_validation(prefix.definition_->plan(),prefix.native_job_->definition),
        "source prefix validation requires its actual compiled definition and read proof");
    for (const auto &padding : prefix.padding_) {
        const auto source=access.cast<const execution::adaptive::ShuffleQueryStageExec>(access.borrow(boundaries_.at(padding.input).stage));
        if (padding.statistics) {
            if (!source->is_materialized() || source->map_stats()!=padding.statistics)
                throw execution::UnsupportedQueryExecutionPath("source empty-reducer proof changed during native admission");
        } else if (source->runtime()->num_mappers(source->shuffle())!=0 ||
                (source->is_materialized() && source->map_stats())) {
            throw execution::UnsupportedQueryExecutionPath("source empty-reducer proof lost its zero-map domain");
        }
    }
}
} // namespace lemo
