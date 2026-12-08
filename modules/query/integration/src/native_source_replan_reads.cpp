#include "lemo/cli/native_source_replan.hpp"
#include "lemo/cli/native_aqe_task_plan.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/plan/comparison.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/catalyst/plans/physical/partitioning.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include "lemo/rdd/map_output_statistics.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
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

void NativeSourceReplanCompilation::replay_skew_join_reads(NativeSourceReplanPrefix &prefix, uint32_t format) const {
    const auto &base = prefix.definition_->plan();
    const auto stage = std::find_if(base.stages.begin(),base.stages.end(),[&](const auto &value) {
        return value.id == base.result_stage;
    });
    if (inputs_.size()!=2 || stage==base.stages.end() || stage->tasks.empty() || stage->table_output ||
            !stage->exchanges.empty() || !stage->native_fragment || !stage->native_variants.empty() ||
            std::find(prefix.revised_.begin(),prefix.revised_.end(),stage->id)==prefix.revised_.end())
        unsupported("Skew Join requires an isolated native Result");
    auto fragment=*stage->native_fragment;
    const bool outer = format==left_outer_skew_join_format || format==right_outer_skew_join_format;
    const bool ordered = format==ordered_inner_skew_join_format;
    const auto ordinary_format = ordered ? 65u : 2u;
    if (is_native_region(fragment) && (outer || ordered || format==27)) {
        auto access=execution::CurrentAccess::get();
        const auto sql=access.cast<const execution::SQLPlanningRDD>(rdd(access));
        const auto root=sql ? access.cast<const NativeNarrowPlanningRDD>(sql->sql_rdd()) : nullptr;
        const auto join=root ? access.cast<const NativeJoinPlanningRDD>(root->parent()) : nullptr;
        const auto hash=join ? access.cast<const execution::joins::ShuffledHashJoinExec>(join->region()) : nullptr;
        const bool supported_kind = hash && (outer ? terminal_skew_join_format(access,hash)==format :
            bool(access.cast<const catalyst::InnerLike>(hash->join_type())));
        const auto merge=join ? access.cast<const execution::joins::SortMergeJoinExec>(join->region()) : nullptr;
        const auto shuffled=join ? access.cast<const execution::joins::ShuffledJoin>(join->region()) : nullptr;
        const bool eligible = ordered ? merge && access.cast<const catalyst::Inner>(merge->join_type()) : supported_kind;
        if (!eligible || shuffled->left_keys().size()!=1 || shuffled->right_keys().size()!=1 ||
                execution::adaptive::OptimizeShuffleWithLocalRead::probe_shuffle_input(root->region())==root->region())
            unsupported("Skew Join can fold only the terminal column Project over an eligible single-key shuffled Join");
        const auto region=decode_native_region(fragment);
        if (region.nodes.size()!=2 || region.outputs.size()!=1 || region.outputs[0].port!=0 || region.outputs[0].node!=2 ||
                region.nodes[0].fragment.format_version!=ordinary_format || region.nodes[1].fragment.partitioning.scope!=NativePartitionScope::RowLocal ||
                region.nodes[1].inputs.size()!=1 || region.nodes[1].inputs[0].node!=1)
            unsupported("Skew Join Result contains extra native computations");
        const auto fused=compile_native_rdd_region(*root,fragment.output_schema);
        const auto &compiled=fused.computation->fragment();
        if (compiled.output_schema!=fragment.output_schema || compiled.sources.size()!=2 || fragment.sources.size()!=2 ||
                !(compiled.partitioning==region.nodes[0].fragment.partitioning))
            unsupported("folded Skew Join changed its output or Hash contract");
        for (size_t side=0;side<inputs_.size();++side) {
            if (inputs_[side].native_reads.empty()) unsupported("folded Skew Join lost its input witness");
            const auto port=inputs_[side].native_reads.front().port;
            const auto original=std::find_if(fragment.sources.begin(),fragment.sources.end(),
                [&](const auto &source) { return source.port==port; });
            if (original==fragment.sources.end() || compiled.sources[side].port!=port ||
                    compiled.sources[side].schema!=original->schema)
                unsupported("folded Skew Join changed its authenticated input ports");
        }
        fragment=compiled;
    }
    if (fragment.format_version!=ordinary_format ||
            fragment.partitioning.scope!=NativePartitionScope::HashJoin || !fragment.output_lineage.empty())
        unsupported("Skew Join requires an isolated native Result");
    const auto &left=inputs_[0];
    const auto &right=inputs_[1];
    const auto split=format==left_outer_skew_join_format ? ShuffleJoinSplit::Left :
        format==right_outer_skew_join_format ? ShuffleJoinSplit::Right : ShuffleJoinSplit::Both;
    if (!left.mappers || !right.mappers || left.buckets!=right.buckets || left.read_ranges.size()>4096 ||
            !complete_shuffle_join_layout(left.mappers,right.mappers,left.buckets,
                left.read_ranges,right.read_ranges,split))
        unsupported("invalid or oversized source Skew Join pair layout");

    const PlanShuffleDomains domains(base);
    std::vector<PlanInputPort> ports;
    for (const auto &input : inputs_) {
        if (input.native_reads.size()!=input.buckets || input.native_reads.empty())
            unsupported("Skew Join occurrence has no complete native reducer witness");
        const auto port=input.native_reads.front().port;
        std::set<uint32_t> buckets;
        for (const auto &read : input.native_reads) {
            if (prefix.stage_ids_.at(read.stage)!=stage->id || read.port!=port || read.read_group ||
                    prefix.exchange_ids_.at(read.exchange)!=input.exchange_id ||
                    read.original_partition>=input.buckets || !buckets.insert(read.original_partition).second)
                unsupported("Skew Join read moved away from its authenticated cut");
        }
        const auto &domain=domains.domain({input.producer_stage,0,0,input.output_port});
        if (domain.exchange!=input.exchange_id || domain.kind!=ExchangeKind::Hash ||
                domain.buckets!=input.buckets || domain.maps->size()!=input.mappers)
            unsupported("Skew Join changed its installed mapper or reducer domain");
        ports.push_back({port,{},PartitionReadKind::PartitionPairs,input.exchange_id});
    }
    if (ports[0].port==ports[1].port || std::any_of(stage->tasks.begin(),stage->tasks.end(),[&](const auto &task) {
            return !plan_comparison_detail::Comparison::sequence(task.output_ports,stage->tasks.front().output_ports) ||
                task.input_ports.size()!=2;
        })) unsupported("Skew Join changed its native input or output roles");

    auto revised=base;
    auto &result=revised.stages.at(size_t(stage-base.stages.begin()));
    fragment.format_version=format;
    fragment.partition_pairs=true;
    result.checked_computations={make_task_computation_base(fragment)};
    result.native_fragment=std::move(fragment);
    result.shuffle_reads.clear();
    result.tasks.clear();
    for (size_t i=0;i<left.read_ranges.size();++i) {
        PlanTask task;
        task.id=uint32_t(i);
        task.output_ports=stage->tasks.front().output_ports;
        for (size_t side=0;side<inputs_.size();++side) {
            const auto &input=inputs_[side];
            const auto &range=input.read_ranges[i];
            if (range.reducer_end!=range.reducer_begin+1)
                unsupported("Skew Join pair spans multiple reducers");
            const auto &domain=domains.domain({input.producer_stage,0,0,input.output_port});
            PlanInput selected;
            selected.producer=ProducerPartition{input.producer_stage,domain.maps->at(range.map_begin),
                range.reducer_begin,input.output_port};
            selected.shuffle=SharedShuffleRead{range.map_begin,range.map_end,range.reducer_end};
            auto port=ports[side];
            port.inputs.push_back(uint32_t(task.inputs.size()));
            task.inputs.push_back(std::move(selected));
            task.input_ports.push_back(std::move(port));
        }
        result.tasks.push_back(std::move(task));
    }
    std::shared_ptr<const ExecutionPlanValidation> validation;
    PlanValidationReuse reuse;
    validate_plan_reusing(revised,prefix.native_job_->definition,validation,reuse);
    auto job=std::make_shared<NativeJobCompilation>(*prefix.native_job_);
    job->definition=validation;
    prefix.definition_=make_plan_snapshot_from_validation(std::move(revised),base_->query(),validation);
    prefix.native_job_=std::move(job);
}

void NativeSourceReplanCompilation::replay_rectangles(NativeSourceReplanPrefix &prefix,const Input &input) const {
    const auto &base=prefix.definition_->plan();
    if (input.native_reads.empty()) unsupported("rectangles require their actual native read occurrence");
    const auto consumer=prefix.stage_ids_.at(input.native_reads.front().stage);
    const auto stage=std::find_if(base.stages.begin(),base.stages.end(),[&](const auto &current) {
        return current.id==consumer;
    });
    if (stage==base.stages.end() || stage->table_output ||
            (stage->id==base.result_stage ? !stage->exchanges.empty() :
                stage->exchanges.size()!=1 || stage->exchanges.front().kind!=ExchangeKind::Hash) ||
            !stage->native_fragment || !stage->native_variants.empty() ||
            stage->native_fragment->partitioning.scope!=NativePartitionScope::RowLocal ||
            stage->native_fragment->topn || stage->native_fragment->offset || stage->native_fragment->rank ||
            stage->native_fragment->range || !stage->native_fragment->output_lineage.empty() ||
            stage->tasks.size()!=input.buckets || input.native_reads.size()!=input.buckets ||
            stage->tasks.empty() || input.read_ranges.empty() || input.read_ranges.size()>4096 ||
            std::find(prefix.revised_.begin(),prefix.revised_.end(),stage->id)==prefix.revised_.end())
        unsupported("rectangles need a fresh row-local Result or Hash writer");
    const PlanShuffleDomains domains(base);
    const auto &domain=domains.domain({input.producer_stage,0,0,input.output_port});
    if (domain.exchange!=input.exchange_id ||
            (domain.kind!=ExchangeKind::Hash && domain.kind!=ExchangeKind::RoundRobin) ||
            domain.buckets!=input.buckets || domain.maps->size()!=input.mappers || !input.mappers ||
            !complete_shuffle_read_layout(input.mappers,input.buckets,input.read_ranges))
        unsupported("terminal rectangles differ from the complete installed Shuffle read domain");

    const auto &prototype=stage->tasks.front();
    std::map<uint32_t,const NativeResultPlanBinding::ReadInput *> witnesses;
    for (const auto &read : input.native_reads) {
        if (prefix.stage_ids_.at(read.stage)!=stage->id || read.read_group ||
                prefix.exchange_ids_.at(read.exchange)!=input.exchange_id ||
                !witnesses.emplace(read.task,&read).second)
            unsupported("terminal rectangle read moved away from its certified occurrence");
    }
    std::set<uint32_t> reducers;
    for (const auto &task : stage->tasks) {
        const auto found=witnesses.find(task.id);
        if (found==witnesses.end() || task.inputs.size()!=1 || task.input_ports.size()!=1 ||
                task.input_ports.front().port!=prototype.input_ports.front().port ||
                !plan_comparison_detail::Comparison::sequence(task.output_ports,prototype.output_ports))
            unsupported("terminal rectangle changed the task computation or public output");
        const auto &read=*found->second;
        const auto &port=task.input_ports.front();
        const auto &selected=task.inputs.front();
        if (port.kind!=PartitionReadKind::Shuffle || port.read_group || port.port!=read.port ||
                port.exchange!=domain.exchange || port.inputs!=std::vector<uint32_t>{0} ||
                !selected.producer || !selected.shuffle || selected.producer->stage_id!=domain.stage ||
                selected.producer->port!=domain.port || selected.producer->partition!=read.original_partition ||
                selected.shuffle->map_begin || selected.shuffle->map_end!=input.mappers ||
                selected.shuffle->bucket_end!=read.original_partition+1 ||
                !reducers.insert(read.original_partition).second)
            unsupported("terminal rectangle has no complete ordinary reducer witness");
    }

    auto revised=base;
    auto &target=revised.stages.at(size_t(stage-base.stages.begin()));
    target.tasks.clear();
    target.shuffle_reads.clear();
    for (const auto &range : input.read_ranges) {
        if (range.map_begin==range.map_end || range.reducer_begin==range.reducer_end)
            unsupported("terminal rectangle cannot issue an empty mapper Task");
        auto task=prototype;
        task.id=uint32_t(target.tasks.size());
        if (task.partition_id) task.partition_id=task.id;
        task.input_ports.front().kind=PartitionReadKind::MapRange;
        auto &selected=task.inputs.front();
        selected.producer=ProducerPartition{domain.stage,domain.maps->at(range.map_begin),range.reducer_begin,domain.port};
        selected.shuffle=SharedShuffleRead{range.map_begin,range.map_end,range.reducer_end};
        target.tasks.push_back(std::move(task));
    }
    if (consumer!=base.result_stage) {
        // The new writer routes every row afresh. Only a downstream complete
        // mapper-domain read can be rebound without choosing another layout.
        const auto &output=target.exchanges.front();
        for (auto &child : revised.stages) {
            bool rebound=false;
            for (auto &task : child.tasks) for (auto &selected : task.inputs) {
                if (!selected.producer || selected.producer->stage_id!=consumer) continue;
                if (std::find(prefix.revised_.begin(),prefix.revised_.end(),child.id)==prefix.revised_.end() ||
                        selected.producer->port!=output.port || !selected.shuffle ||
                        selected.shuffle->map_begin || selected.shuffle->map_end!=stage->tasks.size())
                    unsupported("rectangular writer has a downstream read of the original mapper subdomain");
                selected.producer->task_id=target.tasks.front().id;
                selected.shuffle->map_end=uint32_t(target.tasks.size());
                rebound=true;
            }
            if (rebound && !child.shuffle_reads.empty())
                child.shuffle_reads=analyze_physical_shuffle_reads(revised,child).groups;
        }
    }
    std::shared_ptr<const ExecutionPlanValidation> validation;
    PlanValidationReuse reuse;
    validate_plan_reusing(revised,prefix.native_job_->definition,validation,reuse);
    auto job=std::make_shared<NativeJobCompilation>(*prefix.native_job_);
    job->definition=validation;
    prefix.definition_=make_plan_snapshot_from_validation(std::move(revised),base_->query(),validation);
    prefix.native_job_=std::move(job);
}

void NativeSourceReplanCompilation::replay_reads(execution::PlanningOwnerAccess &access,
        NativeSourceReplanPrefix &prefix) const {
    validate_current_inputs(access);
    require(prefix.base_==base_ && prefix.definition_ && prefix.native_job_ && !prefix.read_specs_replayed_,
        "source read replay requires its unconsumed actual prefix");
    if (const auto join=terminal_source_skew_join(access,candidate(access))) {
        replay_skew_join_reads(prefix,terminal_skew_join_format(access,join));
        validate_current_inputs(access);
        prefix.read_specs_replayed_=true;
        return;
    }
    const auto terminal=access.cast<const execution::adaptive::AQEShuffleReadExec>(
        terminal_row_local_input(access,candidate(access)));
    if (terminal && (terminal->is_local_read() || terminal->has_skewed_partition())) {
        const auto source=access.cast<const execution::adaptive::ShuffleQueryStageExec>(terminal->child());
        if (!source || !source->is_materialized() || inputs_.size()!=1 ||
                !access.matches_identity(inputs_.front().node,terminal) ||
                !terminal->output_ordering().empty())
            unsupported("terminal rectangle requires its actual materialized source");
        replay_rectangles(prefix,inputs_.front());
        validate_current_inputs(access);
        prefix.read_specs_replayed_=true;
        return;
    }
    std::set<size_t> rectangular_writers;
    candidate(access)->foreach([&](const auto &node) {
        const auto writer=access.cast<const execution::exchange::ShuffleExchangeExec>(node);
        if (!writer || !access.cast<const catalyst::HashPartitioning>(writer->output_partitioning())) return;
        const auto read=access.cast<const execution::adaptive::AQEShuffleReadExec>(
            terminal_row_local_input(access,writer->child()));
        if (!read || (!read->is_local_read() && !read->has_skewed_partition())) return;
        const auto source=access.cast<const execution::adaptive::ShuffleQueryStageExec>(read->child());
        if (!source || !source->is_materialized() || !read->output_ordering().empty())
            unsupported("rectangular Hash writer requires its exact materialized source");
        const auto input=std::find_if(inputs_.begin(),inputs_.end(),[&](const auto &value) {
            return access.matches_identity(value.node,read);
        });
        if (input==inputs_.end() || input->paths.size()!=1)
            unsupported("rectangular Hash writer requires one authenticated read occurrence");
        rectangular_writers.insert(size_t(input-inputs_.begin()));
    });
    for (auto input : rectangular_writers) replay_rectangles(prefix,inputs_[input]);

    using Key = std::tuple<uint32_t,uint32_t,uint32_t>;
    struct Fact { size_t input; const NativeResultPlanBinding::ReadInput *read; };
    std::map<Key,Fact> facts;
    std::vector<std::vector<uint32_t>> boundaries;
    std::vector<bool> changed;
    const std::set<uint32_t> editable(prefix.revised_.begin(),prefix.revised_.end());
    std::set<uint32_t> consumers;
    for (size_t i=0;i<inputs_.size();++i) {
        if (rectangular_writers.count(i)) {
            boundaries.emplace_back();
            changed.push_back(false);
            continue;
        }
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
