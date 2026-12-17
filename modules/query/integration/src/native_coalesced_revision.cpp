#include "lemo/cli/native_aqe_task_plan.hpp"
#include "source_join_coalescing.hpp"
#include "lemo/cli/native_adaptive_result_action.hpp"
#include "lemo/cli/native_source_replan.hpp"
#include "lemo/cli/native_aqe_shuffle_read.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include "lemo/plan/comparison.hpp"
#include "lemo/plan/shuffle_read_layout.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/native_planning/compilation_identity.hpp"
#include "lemo/common/log_record.hpp"
#include <algorithm>
#include <iostream>
#include <map>
#include <set>

namespace lemo {
namespace {
namespace e = execution;
namespace a = execution::adaptive;
void require(bool value, const char *message) { if (!value) throw std::logic_error(message); }
const PlanStage &stage_at(const ExecutionPlan &plan,uint32_t id) {
    const auto found=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s) { return s.id==id; });
    require(found!=plan.stages.end(),"source replan has an absent Stage");return *found;
}
bool installed_terminal_rectangles(e::PlanningOwnerAccess &access,e::SparkPlan::Ptr plan,const PlanStage &terminal) {
    if (const auto join=terminal_source_skew_join(access,plan))
        return terminal.native_fragment && terminal.native_fragment->partition_pairs &&
            terminal.native_fragment->format_version==terminal_skew_join_format(access,join);
    const auto read=access.cast<const a::AQEShuffleReadExec>(terminal_row_local_input(access,plan));
    return read && (read->is_local_read() || read->has_skewed_partition()) && !terminal.tasks.empty() &&
        terminal.tasks.front().input_ports.size()==1 &&
        terminal.tasks.front().input_ports.front().kind==PartitionReadKind::MapRange;
}
std::optional<AdaptiveResultPlan> terminal_rectangular_read(
        const std::shared_ptr<const ExecutionPlanSnapshot> &base,
        const Materialization &source, uint32_t exchange, uint32_t maps, uint32_t buckets,
        const e::PartitionSpecs &specs,bool broadcast_probe) {
    const auto &plan = base->plan();
    const auto &terminal = stage_at(plan,plan.result_stage);
    const auto &producer = stage_at(plan,source.statistics.stage_id);
    const auto edge = std::find_if(producer.exchanges.begin(),producer.exchanges.end(),[&](const auto &value) {
        return value.id == exchange && value.kind == ExchangeKind::Hash && value.buckets == buckets;
    });
    if (edge == producer.exchanges.end() || producer.tasks.size() != maps || !maps || specs.empty() ||
            terminal.tasks.size() != buckets || terminal.table_output || !terminal.exchanges.empty()) return {};
    const auto &prototype = terminal.tasks.front();
    const auto probe = std::find_if(prototype.input_ports.begin(),prototype.input_ports.end(),
        [&](const auto &port) { return port.kind == PartitionReadKind::Shuffle && port.exchange == exchange; });
    const size_t arity=broadcast_probe?2:1;
    if (prototype.input_ports.size()!=arity || prototype.inputs.size()!=arity ||
            probe == prototype.input_ports.end() || probe->inputs.size() != 1 || probe->read_group) return {};
    const auto computation = base->task_base(terminal.id,prototype.native_variant);
    const auto &region = computation->region();
    if (!broadcast_probe) {
        const auto &fragment=computation->computation()->fragment();
        if (region || fragment.partitioning.scope!=NativePartitionScope::RowLocal || fragment.sources.size()!=1 ||
                fragment.topn || fragment.offset || fragment.rank || fragment.range || !fragment.output_lineage.empty()) return {};
    } else if (region) {
        size_t eligible = 0, observed = 0;
        for (size_t i = 0; i < region->nodes.size(); ++i) {
            const auto &node = region->nodes[i];
            for (const auto &input : node.inputs) if (!input.node && input.nodes.empty() && input.external == probe->port) {
                ++observed;
                const auto &contract = node.fragment.partitioning;
                if ((contract.scope == NativePartitionScope::BroadcastJoin && native_probe_port(contract,input.port)) ||
                        broadcast_probe_leaf(*region,i)) ++eligible;
            }
        }
        if (eligible != 1 || observed != 1) return {};
    } else {
        const auto &contract = computation->computation()->fragment().partitioning;
        if (contract.scope != NativePartitionScope::BroadcastJoin || !native_probe_port(contract,probe->port)) return {};
    }
    const size_t port_index = size_t(probe - prototype.input_ports.begin());
    const auto *build=broadcast_probe?&prototype.input_ports[1-port_index]:nullptr;
    if (build) {
        if (build->kind!=PartitionReadKind::Broadcast || build->inputs.size()!=1 ||
                !prototype.inputs.at(build->inputs.front()).shuffle) return {};
        const auto &build_ref=prototype.inputs.at(build->inputs.front()).producer;
        if (!build_ref || build_ref->stage_id==producer.id ||
            !std::any_of(stage_at(plan,build_ref->stage_id).exchanges.begin(),stage_at(plan,build_ref->stage_id).exchanges.end(),
                [&](const auto &value) { return value.id==build->exchange && value.kind==ExchangeKind::Broadcast &&
                    value.port == build_ref->port; })) return {};
    }

    using Compare = plan_comparison_detail::Comparison;
    const PlanShuffleDomains domains(plan);
    std::set<uint32_t> original_buckets;
    for (const auto &task : terminal.tasks) {
        if (task.native_variant!=prototype.native_variant || task.input_ports.size()!=arity ||
                task.inputs.size()!=arity || !Compare::sequence(task.output_ports,prototype.output_ports) ||
                !Compare::same(task.input_ports[port_index],*probe) ||
                (build && (!Compare::same(task.input_ports[1-port_index],*build) ||
                    !Compare::same(task.inputs.at(build->inputs.front()),prototype.inputs.at(build->inputs.front()))))) return {};
        const auto &input = task.inputs.at(probe->inputs.front());
        if (!input.producer || !input.shuffle || input.producer->stage_id != producer.id ||
                input.producer->port != edge->port || input.shuffle->map_begin != 0 ||
                input.shuffle->map_end != maps || input.shuffle->bucket_end != input.producer->partition+1 ||
                !original_buckets.insert(input.producer->partition).second) return {};
    }
    const auto &domain = domains.check(prototype.inputs.at(probe->inputs.front()));
    std::vector<ShuffleReadRectangle> ranges;
    if (specs.size()>4096) return {};
    for (const auto &spec : specs) {
        const auto read = e::shuffle_partition_range(*spec,int32_t(maps),int32_t(buckets));
        if (read.first_map==read.end_map || read.first_reducer==read.end_reducer) return {};
        ranges.push_back({uint32_t(read.first_map),uint32_t(read.end_map),
            uint32_t(read.first_reducer),uint32_t(read.end_reducer)});
    }
    if (!complete_shuffle_read_layout(maps,buckets,ranges)) return {};

    AdaptiveResultPlan result{plan,producer.id,source.generation,source.statistics.query_id,
        source.statistics.plan_sha256,source.statistics.selected,{}};
    auto &target = result.plan.stages.at(size_t(&terminal-plan.stages.data()));
    target.tasks.clear();
    target.shuffle_reads.clear();
    for (const auto &range : ranges) {
        PlanTask task = prototype;
        task.id = uint32_t(target.tasks.size());
        if (task.partition_id) task.partition_id = task.id;
        auto &input = task.inputs.at(probe->inputs.front());
        input.producer = ProducerPartition{producer.id,domain.maps->at(range.map_begin),range.reducer_begin,edge->port};
        input.shuffle = SharedShuffleRead{range.map_begin,range.map_end,range.reducer_end};
        task.input_ports[port_index].kind = PartitionReadKind::MapRange;
        target.tasks.push_back(std::move(task));
    }
    result.consumer_stage = terminal.id;
    result.revised_stages = {terminal.id};
    result.rule = AdaptiveRule::LocalRead;
    result.snapshot = make_plan_snapshot(std::move(result.plan),result.query_id,base);
    return result;
}

struct LoweredReplan {
    SourceAdaptiveRevision revision;
    std::unique_ptr<NativeSourceReplanCompilation> compilation;
    std::unique_ptr<NativeSourceReplanPrefix> prefix;
    e::PlanningRoot<const NativeSourceShuffleStageRegistry> registry;
    e::PlanningRoot<const e::SparkPlan> physical;
};
// Source cost or cache selection precedes this compiler/prefix path. Numeric
// identity, imported cuts and read specs all come from its signed product.
LoweredReplan lower_source_replan(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr controller,
        std::shared_ptr<const ExecutionPlanSnapshot> initial,std::shared_ptr<const ExecutionPlanSnapshot> base,
        const std::shared_ptr<const NativeJobCompilation> &job,
        const std::map<uint32_t,std::shared_ptr<const Materialization>> &sources,
        NativeSourceReplanIds &identities) {
    controller->validate_stage_reuse_selection();
    const auto candidate=controller->provisional_replan_plan();
    require(candidate && job,"source graph replan requires a real provisional PP and compilation");
    const auto expected=controller->input_plan()->output(),actual=candidate->output();
    require(expected.size()==actual.size(),"source graph changed public output arity");
    for (size_t i=0;i<expected.size();++i)
        require(expected[i]->expr_id()==actual[i]->expr_id() && expected[i]->data_type()==actual[i]->data_type(),
            "source graph changed public ExprId or type");
    auto compilation=NativeSourceReplanCompilation::compile(access,controller->context()->session(),controller->registry(),base,
        candidate,{physical::PlanId(native_physical::compilation_identity()),0},
        physical::SessionId(native_physical::compilation_identity()),
        stage_output_schema(stage_at(base->plan(),base->plan().result_stage),base->plan().result_port),controller->context());
    std::set<uint32_t> frozen;
    for (const auto &b : controller->registry()->bindings())
        if (controller->registry()->has_admitted_shuffle(b.exchange)) frozen.insert(b.producer_stage);
    for (const auto &entry : sources) frozen.insert(entry.first);
    auto prefix=compilation->merge_prefix(access,*job,std::vector<uint32_t>(frozen.begin(),frozen.end()),identities);
    auto registry=controller->registry()->prepare_revision(*prefix);
    compilation->validate_prefix(access,*prefix);
    SourceAdaptiveRevision revision;
    revision.base=base;revision.native_job=prefix->native_job();
    revision.decision.snapshot=prefix->definition();revision.decision.rule=AdaptiveRule::SourceReplan;
    revision.decision.consumer_stage=prefix->definition()->plan().result_stage;
    revision.decision.revised_stages=prefix->revised_stages();
    revision.changed_computations=prefix->revised_stages();revision.retired_stages=prefix->retired_stages();
    revision.decision.query_id=base->query();revision.decision.original_plan_sha256=initial->sha256();
    for (const auto &entry : sources) revision.sources.push_back(entry.second);
    require(!revision.sources.empty(),"source graph replan has no actual materialization fence");
    const auto &primary=revision.sources.front();
    revision.decision.producer_stage=primary->statistics.stage_id;
    revision.decision.producer_generation=primary->generation;revision.decision.selected=primary->statistics.selected;
    return {std::move(revision),std::move(compilation),std::move(prefix),access.export_root(registry),access.export_root(candidate)};
}
class CoalescedRevisionDriver final : public NativeAdaptiveRevisionDriver {
public:
    CoalescedRevisionDriver(e::PlanningOwnerAccess &access, NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base,bool allow_coalescing=true,
            std::shared_ptr<const NativeJobCompilation> job = {})
        : original_(access.export_root(controller->input_plan())), initial_(base), admitted_(std::move(base)), allow_coalescing_(allow_coalescing), job_(std::move(job)) {
        if (allow_coalescing_ && initial_->plan().stages.size() >= 3) controller->enable_shuffle_admission();
        if (job_) {
            identities_=std::make_unique<NativeSourceReplanIds>(*initial_,*job_);
            controller->enable_replan_admission();
        }
    }
    bool needs_result_admission() const override { return true; }
    void set_replanning_enabled(bool value) override { enabled_ = value; }
    void completed(uint32_t stage, std::shared_ptr<const Materialization> source) override {
        require(source && source->statistics.stage_id == stage && source->statistics.query_id == initial_->query(),
            "native source receipt uses another execution");
        if (stage == initial_->plan().result_stage || result_submitted_) return;
        require(source->statistics.plan_sha256 == initial_->sha256(),"native source producer uses another original definition");
        sources_.insert_or_assign(stage,std::move(source));
    }
    void invalidated(const TaskIdentity &identity) override {
        if (closed_ || result_submitted_) return; // Native DAG owns submitted Result read recovery.
        require(identity.query_id == initial_->query(),"native source invalidation uses another execution");
        const auto source=sources_.find(identity.stage_id);
        if(source==sources_.end() || std::find(source->second->statistics.selected.begin(),
                source->second->statistics.selected.end(),identity)==source->second->statistics.selected.end())return;
        sources_.erase(source);
        pending_.reset(); candidate_ = {}; fallback_ = {}; receipt_.reset(); replan_.reset();
    }
    std::unique_ptr<SourceAdaptiveRevision> prepare(e::PlanningOwnerAccess &access,
            NativeAdaptiveSparkPlanExec::NativePtr controller, std::shared_ptr<const ExecutionPlanSnapshot> base,
            uint32_t stage, uint32_t) override {
        require(!closed_ && base == admitted_,"source candidate uses another admitted EP");
        if (result_submitted_) return {};
        if (controller->provisional_replan_plan()) {
            require(job_ && identities_ && !pending_ && !receipt_ && !replan_,"source graph replan lacks its native installation owner");
            // Graph installation is fenced by actual completed native output.
            // Before the first completion, optional cross-cut cache reuse keeps
            // the original installed producer through an explicit false receipt.
            if (!enabled_ || sources_.empty()) { receipt_=false;return {}; }
            try {
                replan_.emplace(lower_source_replan(access,controller,initial_,base,job_,sources_,*identities_));
            } catch (const e::UnsupportedQueryExecutionPath &) {
                // Optional source choice cannot discard the last installed
                // computation when its selected input domain cannot lower.
                // Real schema/ownership/contract failures still propagate.
                receipt_=false;
                return {};
            } catch (const e::UnsupportedNativePreparation &) {
                receipt_=false;
                return {};
            } catch (const NativePartitionProofUnavailable &) {
                // No new computation has been installed. A missing native
                // capability proof rejects only this optional source choice;
                // malformed identities and contradictory bucket proofs still
                // propagate through their original error paths.
                receipt_=false;
                return {};
            }
            pending_=replan_->revision.decision.snapshot;
            return std::make_unique<SourceAdaptiveRevision>(replan_->revision);
        }
        const bool intermediate = stage != base->plan().result_stage;
        auto provisional = intermediate ? controller->provisional_shuffle_plan() : controller->provisional_result_plan();
        if (intermediate && !provisional) return {};
        auto before = intermediate ? controller->conservative_shuffle_plan() : controller->conservative_result_plan();
        if (intermediate) {
            auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(before);
            require(bool(exchange),"intermediate admission has no actual Exchange");
            // An independent native sibling may reach its submission fence
            // while the source traversal is waiting for another Exchange.
            // It must neither consume that receipt nor fail the whole Job.
            if (controller->registry()->binding_for(exchange).producer_stage != stage) return {};
        }
        require(provisional && !pending_ && !receipt_,"source Result candidate is missing or already awaiting a receipt");
        pending_shuffle_ = intermediate;
        terminal_local_read_ = false;
        if (!intermediate) {
            const auto &terminal=stage_at(base->plan(),stage);
            if (installed_terminal_rectangles(access,before,terminal)) {
                // The source graph already installed these Task coordinates.
                require(before==access.borrow(original_),"installed source read lost its physical plan");
                fallback_=access.export_root(before);
                installed_=false;
                receipt_=false;
                return {};
            }
        }
        auto original = intermediate ? native_adaptive_task_plan(access,before) : access.borrow(original_);
        if (!intermediate) {
            // Rebuild the original lowered computation using only exact source
            // Stage identities already materialized by this action. A rejected
            // computation rewrite must not accidentally execute on the old EP.
            std::vector<e::PlanningBorrow<const a::ShuffleQueryStageExec>> stages;
            std::set<const e::SparkPlan *> visited;
            const std::function<void(e::SparkPlan::Ptr)> collect_stages = [&](e::SparkPlan::Ptr node) {
                if (!visited.insert(&*node).second) return;
                if (const auto source=access.cast<const a::ShuffleQueryStageExec>(node)) {
                    stages.push_back(source);
                    collect_stages(source->shuffle()->child());
                } else if (const auto source=access.cast<const a::BroadcastQueryStageExec>(node)) {
                    collect_stages(source->broadcast()->child());
                } else for (auto child:node->children()) collect_stages(child);
            };
            collect_stages(before);
            const std::function<e::SparkPlan::Ptr(e::SparkPlan::Ptr)> restore = [&](e::SparkPlan::Ptr node) -> e::SparkPlan::Ptr {
                const auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(node);
                if (!exchange) {
                    e::SparkPlan::Children children;
                    bool changed=false;
                    for (auto child:node->children()) {
                        auto restored=restore(child);changed|=restored!=child;children.push_back(restored);
                    }
                    if (!changed) return node;
                    if (const auto broadcast=access.cast<const e::exchange::BroadcastExchangeLike>(node))
                        return controller->with_installed_broadcast_child(broadcast,children.at(0));
                    return node->make_copy(std::move(children));
                }
                const auto expected = controller->registry()->binding_for(exchange);
                auto found = std::find_if(stages.begin(),stages.end(),[&](const auto &s) {
                    // Source may have rebuilt the outer Exchange around an inner
                    // Stage. Only the registry's exact original domain connects
                    // those issued identities; equality cannot choose a producer.
                    return controller->registry()->binding_for(s->shuffle()).exchange == expected.exchange;
                });
                require(found != stages.end() && (*found)->is_materialized(),"conservative Result lost its exact source Shuffle Stage");
                auto lineage = access.cast<const NativeShuffledPlanningRDD>((*found)->read_source());
                require(bool(lineage),"conservative Result lacks its original lowered reader");
                validate_native_aqe_shuffle_reader(expected.exchange,lineage,expected.shuffle_id,
                    int32_t(lineage->parent()->get_num_partitions()),int32_t(expected.buckets));
                require(native_adaptive_task_plan(access,(*found)->plan())->fast_equals(*native_adaptive_task_plan(access,node)),
                    "conservative Result Stage changed its original lowered computation");
                return *found;
            };
            fallback_ = access.export_root(restore(original));
        }
        auto reject = [&]() -> std::unique_ptr<SourceAdaptiveRevision> { installed_ = false; receipt_ = false; return {}; };
        const auto original_computation=native_adaptive_task_plan(access,original);
        std::vector<e::PlanningBorrow<const a::AQEShuffleReadExec>> reads;
        provisional->foreach([&](const auto &node) {
            if (auto read = access.cast<const a::AQEShuffleReadExec>(node)) reads.push_back(read);
        });
        const bool same_before = allow_coalescing_ && enabled_ &&
            native_adaptive_task_plan(access,before)->fast_equals(*original_computation);
        const bool same_candidate = same_before && native_adaptive_task_plan(access,provisional)->fast_equals(*original_computation);
        if (!intermediate) capture_log([&] {
            LogRecord record("master", "native_read", "DEBUG", "source_coalescing_candidate");
            const auto terminal = terminal_row_local_input(access,provisional);
            record.field("reads", uint64_t(reads.size())).field("same_before", same_before)
                .field("same_candidate", same_candidate)
                .field("terminal", terminal ? terminal->node_name() : std::string{});
            emit_log(std::clog,std::move(record));
        });
        if (!same_candidate) return reject();
        const auto coalesced_boundaries = [](const e::PartitionSpecs &specs, uint32_t buckets) {
            std::vector<uint32_t> boundaries{0};
            for (const auto &spec : specs) {
                const auto *group = dynamic_cast<const e::CoalescedPartitionSpec *>(spec.get());
                if (!group || group->start_reducer_index < 0 ||
                        uint32_t(group->start_reducer_index) != boundaries.back() ||
                        group->end_reducer_index <= group->start_reducer_index ||
                        uint32_t(group->end_reducer_index) > buckets) return std::vector<uint32_t>{};
                boundaries.push_back(uint32_t(group->end_reducer_index));
            }
            if (boundaries.size() < 2 || boundaries.back() != buckets) return std::vector<uint32_t>{};
            return boundaries;
        };
        auto join_computation = intermediate ? provisional->children().front() : provisional;
        if (reads.size() == 2 && coalescible_source_join(access,join_computation,intermediate)) {
            std::vector<uint32_t> boundaries;
            std::vector<std::shared_ptr<const Materialization>> sources;
            for (const auto &read : reads) {
                const auto source_stage = access.cast<const a::ShuffleQueryStageExec>(read->child());
                if (!source_stage || !source_stage->is_materialized()) return reject();
                const auto binding = controller->registry()->binding_for(source_stage->shuffle());
                const auto interval = coalesced_boundaries(read->partition_specs(),binding.buckets);
                if (interval.empty() || (!boundaries.empty() && interval != boundaries)) return reject();
                boundaries = interval;
                const auto source = sources_.find(binding.producer_stage);
                const auto lineage = access.cast<const NativeShuffledPlanningRDD>(source_stage->read_source());
                require(source != sources_.end() && lineage && lineage->hash_binding(),
                    "source Join coalescing requires both selected Hash materializations");
                validate_native_aqe_shuffle_reader(binding.exchange,lineage,binding.shuffle_id,
                    int32_t(lineage->parent()->get_num_partitions()),int32_t(binding.buckets));
                const auto planned = access.cast<const NativeAQEShuffleReadPlanningRDD>(read->execute());
                require(planned && planned->read_core()->original() == lineage->typed_core() &&
                    planned->read_core()->matches_source(source->second),"source Join read changed selected materialization");
                planned->read_core()->assert_current();
                sources.push_back(source->second);
            }
            auto decision = coalesce_shuffle_reads_to_boundaries(base,stage,*sources[0],boundaries,initial_,sources[1].get());
            if (!decision) return reject();
            if (sources[0] == sources[1]) sources.pop_back();
            pending_ = decision->snapshot;
            candidate_ = access.export_root(provisional);
            return std::make_unique<SourceAdaptiveRevision>(SourceAdaptiveRevision{base,std::move(*decision),{},std::move(sources)});
        }
        if (reads.size() != 1) return reject();
        const auto read = reads.front();
        auto source_stage = access.cast<const a::ShuffleQueryStageExec>(read->child());
        if (!source_stage || !source_stage->is_materialized()) return reject();
        // A reused Stage presents occurrence attributes through a leaf
        // wrapper. The runtime binding belongs to its actual Shuffle.
        const auto binding = controller->registry()->binding_for(source_stage->shuffle());
        auto source = sources_.find(binding.producer_stage);
        require(source != sources_.end(),"source coalescing lacks its actual completed materialization");
        const auto &specs = read->partition_specs();
        if (read->is_local_read() || read->has_skewed_partition()) {
            if (intermediate) return reject();
            const auto node=terminal_row_local_input(access,provisional);
            const bool broadcast_probe=node!=read;
            if (broadcast_probe) {
                const auto join=access.cast<const e::joins::BroadcastHashJoinExec>(node);
                if (!read->is_local_read() || !join || join->is_null_aware_anti_join()) return reject();
                const bool build_left = join->build_side() == catalyst::BuildLeft;
                const auto type = join->join_type();
                // Each probe row has its own complete build. Preserved outer
                // rows and semi/anti matches are therefore local decisions.
                if (!access.cast<const catalyst::InnerLike>(type) &&
                    !(build_left ? bool(access.cast<const catalyst::RightOuter>(type))
                                 : bool(access.cast<const catalyst::LeftOuter>(type)) ||
                                   bool(catalyst::LeftSemiOrAnti::unapply(type)))) return reject();
                const auto probe = build_left ? join->right() : join->left();
                const auto build = build_left ? join->left() : join->right();
                if (a::OptimizeShuffleWithLocalRead::probe_shuffle_input(probe) != read ||
                        !access.cast<const a::BroadcastQueryStageExec>(build)) return reject();
            } else if (!read->output_ordering().empty()) return reject();
            const auto lineage = access.cast<const NativeShuffledPlanningRDD>(source_stage->read_source());
            require(bool(lineage),"rectangular read lacks its actual original reader");
            validate_native_aqe_shuffle_reader(binding.exchange,lineage,binding.shuffle_id,
                int32_t(lineage->parent()->get_num_partitions()),int32_t(binding.buckets));
            const auto planned = access.cast<const NativeAQEShuffleReadPlanningRDD>(read->execute());
            require(planned && planned->read_core()->original() == lineage->typed_core() &&
                planned->read_core()->matches_source(source->second),"rectangular read changed selected materialization");
            auto decision = terminal_rectangular_read(base,*source->second,binding.exchange_id,
                uint32_t(source_stage->runtime()->num_mappers(source_stage->shuffle())),binding.buckets,specs,broadcast_probe);
            if (!decision) return reject();
            planned->read_core()->assert_current();
            pending_ = decision->snapshot;
            candidate_ = access.export_root(provisional);
            terminal_local_read_ = true;
            return std::make_unique<SourceAdaptiveRevision>(SourceAdaptiveRevision{base,std::move(*decision),{},{source->second}});
        }
        const auto boundaries = coalesced_boundaries(specs,binding.buckets);
        if (boundaries.empty()) return reject();
        auto lineage = access.cast<const NativeShuffledPlanningRDD>(source_stage->read_source());
        require(bool(lineage),"source coalescing lacks its actual original reader");
        validate_native_aqe_shuffle_reader(binding.exchange,lineage,binding.shuffle_id,
            int32_t(lineage->parent()->get_num_partitions()),int32_t(binding.buckets));
        auto planned_read = access.cast<const NativeAQEShuffleReadPlanningRDD>(read->execute());
        require(planned_read && planned_read->read_core()->original() == lineage->typed_core() &&
            planned_read->read_core()->matches_source(source->second),"source read does not describe the current selected generation");
        const auto &groups = base->plan().stages;
        auto consumer = std::find_if(groups.begin(),groups.end(),[&](const auto &s) { return s.id == stage; });
        require(consumer != groups.end(),"source Result consumer is absent");
        if (consumer->shuffle_reads.size() != 1 || consumer->shuffle_reads[0].inputs.size() != 1 ||
                consumer->shuffle_reads[0].inputs[0].exchange != binding.exchange_id) return reject();
        const auto region=base->task_base(stage,0)->region();
        const bool aggregate_region=region && coalescible_aggregate_region(*region);
        if (intermediate && !aggregate_region && consumer->native_fragment && consumer->native_fragment->partitioning.scope==NativePartitionScope::RowLocal) {
            auto exchange=access.cast<const e::exchange::ShuffleExchangeLike>(before);
            auto node=exchange->child();
            while (access.cast<const e::ProjectExec>(node) || access.cast<const e::FilterExec>(node)) {
                for (const auto &expression:node->expressions()) if (!expression || !expression->deterministic()) return reject();
                if (node->children().size()!=1) return reject();
                node=node->children()[0];
            }
            if (!access.cast<const a::ShuffleQueryStageExec>(node)) return reject();
        }
        const bool sort_region=region && coalescible_sort_final_region(*region);
        if (intermediate && consumer->native_fragment) {
            const auto scope=consumer->native_fragment->partitioning.scope;
            auto output=access.cast<const e::exchange::ShuffleExchangeLike>(before);
            auto node=output->child();
            bool deterministic_prefix=true;
            while (access.cast<const e::ProjectExec>(node) || access.cast<const e::FilterExec>(node)) {
                for (const auto &expression:node->expressions())
                    deterministic_prefix &= expression && expression->deterministic();
                if (node->children().size()!=1) return reject();
                node=node->children()[0];
            }
            const auto hash=access.cast<const e::aggregate::HashAggregateExec>(node);
            const auto sorted=access.cast<const e::aggregate::SortAggregateExec>(node);
            // Format 3 can encode Final as a state combine under a scalar
            // projection. Take the phase from the actual physical aggregate.
            const bool legacy_final=scope==NativePartitionScope::PartialAggregate && hash && [&] {
                const auto calls=hash->aggregate_expressions();
                return std::any_of(calls.begin(),calls.end(),[](const auto &call) {
                    return call && call->mode()==catalyst::AggregateMode::Final;
                });
            }();
            const auto final_supported = [&](const auto &final, bool ordered) {
                if (!deterministic_prefix || !final || final->is_streaming() ||
                        final->grouping_expressions().empty()) return false;
                const auto calls=final->aggregate_expressions();
                if (calls.empty()) return false;
                if (ordered) {
                    const auto sort=access.cast<const e::SortExec>(final->child());
                    if (!sort || sort->global() || sort->child()!=source_stage ||
                            !catalyst::SortOrder::ordering_satisfies(sort->output_ordering(),
                                final->required_child_ordering().at(0))) return false;
                    for (const auto &expression:sort->expressions())
                        if (!expression || !expression->deterministic()) return false;
                } else if (final->child()!=source_stage) return false;
                for (const auto &expression:final->expressions()) if (!expression || !expression->deterministic()) return false;
                for (const auto &call:calls) {
                    const auto function=call ? access.cast<const catalyst::NativeAggregateFunction>(call->aggregate_function()) :
                        e::PlanningBorrow<const catalyst::NativeAggregateFunction>{};
                    if (!call || call->mode()!=catalyst::AggregateMode::Final || call->is_distinct() ||
                            !call->deterministic() || !function || function->order_dependent()) return false;
                }
                return true;
            };
            if (aggregate_region) {
                size_t finals=0,partials=0;
                for (auto current=output->child(); current!=source_stage;) {
                    if (current->children().size()!=1) return reject();
                    for (const auto &expression:current->expressions())
                        if (!expression || !expression->deterministic()) return reject();
                    if (auto aggregate=access.cast<const e::aggregate::HashAggregateExec>(current)) {
                        const auto calls=aggregate->aggregate_expressions();
                        if (aggregate->is_streaming() || aggregate->grouping_expressions().empty() || calls.empty()) return reject();
                        for (const auto &call:calls) {
                            const auto function=call ? access.cast<const catalyst::NativeAggregateFunction>(call->aggregate_function()) :
                                e::PlanningBorrow<const catalyst::NativeAggregateFunction>{};
                            if (!call || call->is_distinct() || !function || function->order_dependent() ||
                                    (call->mode()!=catalyst::AggregateMode::Final && call->mode()!=catalyst::AggregateMode::Partial)) return reject();
                        }
                        const bool final=calls.front()->mode()==catalyst::AggregateMode::Final;
                        if (!std::all_of(calls.begin(),calls.end(),
                                [&](const auto &call) { return call->mode()==(final?catalyst::AggregateMode::Final:catalyst::AggregateMode::Partial); })) return reject();
                        if (final) { if (!final_supported(aggregate,false)) return reject(); ++finals; }
                        else ++partials;
                    } else if (!access.cast<const e::ProjectExec>(current) && !access.cast<const e::FilterExec>(current)) return reject();
                    current=current->children()[0];
                }
                if (finals!=1 || !partials) return reject();
            }
            if (!aggregate_region && (sort_region ? !final_supported(sorted,true) :
                    (scope==NativePartitionScope::HashAggregate || legacy_final) && !final_supported(hash,false))) return reject();
        }
        auto decision = coalesce_shuffle_reads_to_boundaries(base,stage,*source->second,boundaries,initial_);
        if (!decision) return reject();
        planned_read->read_core()->assert_current();
        pending_ = decision->snapshot;
        candidate_ = access.export_root(provisional);
        return std::make_unique<SourceAdaptiveRevision>(SourceAdaptiveRevision{base,std::move(*decision),{},{source->second}});
    }
    bool validate_prepared(e::PlanningOwnerAccess &access, NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base,std::shared_ptr<const ExecutionPlanSnapshot> proposed) override {
        require(!closed_ && !result_submitted_ && pending_ && base==admitted_ && proposed==pending_ && !receipt_,
            "source validation does not identify its exact pending candidate");
        if (!replan_) return true;
        require(controller->provisional_replan_plan()==access.borrow(replan_->physical) &&
            replan_->prefix->base()==base && replan_->prefix->definition()==proposed,
            "source validation lost its actual source-selected PP or compiled prefix");
        try {
            controller->validate_stage_reuse_selection();
            replan_->compilation->validate_prefix(access,*replan_->prefix);
        }
        catch (const e::UnsupportedQueryExecutionPath &) { return false; }
        return true;
    }
    void finish(e::PlanningOwnerAccess &access, NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base, std::shared_ptr<const ExecutionPlanSnapshot> proposed, bool installed) override {
        require(!closed_ && !result_submitted_ && pending_ && base == admitted_ && proposed == pending_ && !receipt_,
            "source admission receipt does not identify its exact pending candidate");
        if (replan_) {
            if (installed) {
                // No new native Task can pass this prepare callback before
                // source adoption. A changed input after commit is an install
                // failure, never permission to execute a mismatched old PP.
                require(validate_prepared(access,controller,base,proposed),"source inputs changed after native commit");
                controller->registry()->install_revision(base,access.borrow(replan_->registry));
                controller->install_broadcast_bindings(*replan_->prefix,*initial_);
                controller->bind_replan_candidate(access.borrow(replan_->physical));
                // Keep issued Exchange aliases for conservative reconstruction.
                // Normalization is only a computation comparison, not identity.
                original_=access.export_root(access.borrow(replan_->physical));
                job_=replan_->revision.native_job;admitted_=proposed;
            }
            receipt_=installed;pending_.reset();replan_.reset();return;
        }
        if (installed && pending_shuffle_) {
            controller->registry()->install_shuffle_revision(base,proposed,access.borrow(candidate_));
        }
        if (installed) admitted_ = proposed;
        if (!pending_shuffle_) installed_ = installed;
        receipt_ = installed; pending_.reset();
    }
    std::optional<bool> take_result_admission() override {
        auto result = receipt_; receipt_.reset(); return result;
    }
    e::SparkPlan::Ptr result_fallback(e::PlanningOwnerAccess &access) const override {
        return fallback_ ? access.borrow(fallback_) : e::SparkPlan::Ptr{};
    }
    void validate_result_plan(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr plan) override {
        require(!closed_ && !pending_ && !receipt_,"source Result precedes its native admission receipt");
        const auto &terminal=stage_at(admitted_->plan(),admitted_->plan().result_stage);
        if (!installed_ && installed_terminal_rectangles(access,plan,terminal)) {
            require(fallback_ && plan==access.borrow(fallback_),"source Result changed its installed read layout");
            return;
        }
        if (installed_) require(candidate_ && plan == access.borrow(candidate_),"source Result differs from its installed coalesced PP");
        else {
            if (!allow_coalescing_) require(fallback_ && plan == access.borrow(fallback_),
                "conservative source Result differs from its authenticated fallback");
            bool has_read = false;
            plan->foreach([&](const auto &node) { has_read |= bool(access.cast<const a::AQEShuffleReadExec>(node)); });
            require(!has_read && native_adaptive_task_plan(access,plan)->fast_equals(*native_adaptive_task_plan(access,access.borrow(original_))),
                "rejected source candidate did not preserve the original native computation");
        }
    }
    bool result_submitted(e::PlanningOwnerAccess &access, NativeAdaptiveSparkPlanExec::NativePtr controller,
            a::StageMaterializationSubmission::Ptr record) override {
        require(!result_submitted_ && record && record->stage() == controller->executed_plan(),
            "source read recovery requires the actual unique Result record");
        validate_result_plan(access,record->stage()->plan());
        if (installed_) controller->registry()->confirm_terminal_coalescing(record,terminal_local_read_);
        result_submitted_ = true;
        sources_.clear(); // Native OutputTracker owns replacement materializations.
        // The registry authenticates either the single ordinary read domain
        // or the authenticated Hash DAG with independently admitted reads.
        return true;
    }
    void close(std::exception_ptr) override {
        closed_ = true; pending_.reset(); sources_.clear(); candidate_ = {}; fallback_ = {}; original_ = {}; replan_.reset(); job_.reset();
    }
private:
    e::PlanningRoot<const e::SparkPlan> original_, candidate_, fallback_;
    const std::shared_ptr<const ExecutionPlanSnapshot> initial_;
    std::shared_ptr<const ExecutionPlanSnapshot> admitted_, pending_;
    std::map<uint32_t,std::shared_ptr<const Materialization>> sources_;
    std::optional<bool> receipt_;
    const bool allow_coalescing_;
    bool enabled_ = true, installed_ = false, closed_ = false, result_submitted_ = false;
    bool pending_shuffle_ = false, terminal_local_read_ = false;
    std::shared_ptr<const NativeJobCompilation> job_;
    std::optional<LoweredReplan> replan_;
    // One budget outlives every provisional compilation and rejection. The
    // prefix compiler consumes this same type when lowering paths are joined.
    std::unique_ptr<NativeSourceReplanIds> identities_;
};
}
NativeAdaptiveRevisionDriverFactory make_native_coalesced_revision_driver_factory() {
    return [](auto &access, auto controller, auto base) -> std::unique_ptr<NativeAdaptiveRevisionDriver> {
        return std::make_unique<CoalescedRevisionDriver>(access,controller,std::move(base));
    };
}
NativeAdaptiveRevisionDriverFactory make_native_conservative_revision_driver_factory() {
    return [](auto &access, auto controller, auto base) -> std::unique_ptr<NativeAdaptiveRevisionDriver> {
        return std::make_unique<CoalescedRevisionDriver>(access,controller,std::move(base),false);
    };
}
NativeAdaptiveRevisionDriverFactory make_native_replanning_revision_driver_factory(std::shared_ptr<const NativeJobCompilation> job) {
    require(bool(job),"source replan factory requires its initial native compilation");
    return [job=std::move(job)](auto &access,auto controller,auto base)->std::unique_ptr<NativeAdaptiveRevisionDriver> {
        return std::make_unique<CoalescedRevisionDriver>(access,controller,std::move(base),true,job);
    };
}
} // namespace lemo
