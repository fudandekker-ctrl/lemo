#include "lemo/cli/native_adaptive_result_action.hpp"
#include "lemo/cli/native_aqe_shuffle_read.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include "lemo/plan/comparison.hpp"
#include "lemo/master/native_job.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/native_planning/compilation_identity.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include <algorithm>
#include <limits>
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
struct LoweredReplan {
    SourceAdaptiveRevision revision;
    e::PlanningRoot<const NativeSourceShuffleStageRegistry> registry;
    e::PlanningRoot<const e::SparkPlan> physical;
};
// Compiler adaptation only. Source already chose this PP by its real cost;
// the existing Coordinator remains the sole execution-version installer.
LoweredReplan lower_source_replan(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr controller,
        std::shared_ptr<const ExecutionPlanSnapshot> initial,std::shared_ptr<const ExecutionPlanSnapshot> base,
        const std::shared_ptr<const NativeJobCompilation> &job,
        const std::map<uint32_t,std::shared_ptr<const Materialization>> &sources,uint32_t consumer,
        uint32_t &next_stage,uint32_t &next_exchange,int32_t &next_source) {
    auto candidate=controller->provisional_replan_plan();
    require(candidate && job,"source graph replan requires a real provisional PP and compilation");
    const auto expected=controller->input_plan()->output(), actual=candidate->output();
    require(expected.size()==actual.size(),"source graph changed public output arity");
    for(size_t i=0;i<expected.size();++i)
        require(expected[i]->expr_id()==actual[i]->expr_id() && expected[i]->data_type()==actual[i]->data_type(),
            "source graph changed public ExprId or type");
    const auto session=controller->context()->session();
    auto backend=session->native_rdd_backend();require(bool(backend),"source replan has no native RDD backend");
    candidate->bind_rdd_backend(backend);
    auto rdd=candidate->execute();
    auto wrapped=catalyst::NodeFactory<e::SQLPlanningRDD>::make(access,rdd,*session->sql_conf());
    auto lowered=lower_native_rdd_execution(wrapped,
        {physical::PlanId(native_physical::compilation_identity()),0},
        physical::SessionId(native_physical::compilation_identity()),
        stage_output_schema(stage_at(base->plan(),base->plan().result_stage),base->plan().result_port),access.dispatcher());
    using Comparison=plan_comparison_detail::Comparison;
    for(const auto &snapshot:lowered.query.snapshots)
        require(std::any_of(base->plan().snapshots.begin(),base->plan().snapshots.end(),
            [&](const auto &old) { return Comparison::same(snapshot,old); }),
            "source graph replan introduced another fixed input snapshot");
    std::map<std::string,std::vector<const PlanInput *>> fixed_inputs;
    for(const auto &stage:base->plan().stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
        if(!input.producer && !input.uri.empty())fixed_inputs[input.uri].push_back(&input);
    for(const auto &stage:lowered.query.stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
        if(!input.producer && !input.uri.empty()) {
            const auto found=fixed_inputs.find(input.uri);
            require(found!=fixed_inputs.end() && std::any_of(found->second.begin(),found->second.end(),
                [&](const auto *old) { return Comparison::same(input,*old); }),
                "source graph replan changed a fixed external input contract");
        }
    const auto old_bindings=controller->registry()->bindings();
    std::vector<NativeShuffleQueryStageBinding> bindings;
    std::set<const e::PlanningRDD *> visited;
    const std::function<void(e::PlanningRDD::Ptr)> collect=[&](auto node) {
        if(!visited.insert(&*node).second)return;
        if(auto reader=access.cast<const NativeShuffledPlanningRDD>(node))
            bindings.push_back(lowered.result_plan.source_shuffle(access,reader,lowered.query));
        for(auto input:node->inputs())collect(input);
    };
    collect(rdd);
    std::map<int32_t,const NativeCompiledStage *> old_jobs;
    for (const auto &stage : job->stages)
        require(old_jobs.emplace(stage.id,&stage).second,"source replan has duplicate original Job Stage identities");
    std::map<uint32_t,std::set<uint32_t>> source_parents;
    for (const auto &stage : job->stages) for (auto parent : stage.parents) {
        const auto found = old_jobs.find(parent);
        require(found != old_jobs.end(),"source replan original Job has an absent parent");
        source_parents[stage.execution_stage].insert(found->second->execution_stage);
    }
    std::set<uint32_t> retained;
    const auto retain = [&](uint32_t first) {
        std::vector<uint32_t> pending{first};
        while (!pending.empty()) {
            const auto id = pending.back(); pending.pop_back();
            if (!retained.insert(id).second) continue;
            require(id != base->plan().result_stage,"source replan cannot retain a submitted Result");
            for (auto parent : source_parents[id]) pending.push_back(parent);
            for (const auto &task : stage_at(base->plan(),id).tasks) for (const auto &input : task.inputs)
                if (input.producer) pending.push_back(input.producer->stage_id);
        }
    };
    for(const auto &b:old_bindings)if(controller->registry()->has_admitted_shuffle(b.exchange))retain(b.producer_stage);
    for(const auto &entry:sources)retain(entry.first);
    std::map<uint32_t,uint32_t> stages{{lowered.query.result_stage,base->plan().result_stage}},exchanges;
    for(const auto &b:bindings) {
        const auto found=std::find_if(old_bindings.begin(),old_bindings.end(),[&](const auto &old) {
            return old.shuffle_id==b.shuffle_id && old.reader==b.reader;
        });
        if(found!=old_bindings.end() && retained.count(found->producer_stage)) {
            require(found->buckets==b.buckets && found->output_port==b.output_port,
                "source graph changed a retained actual Shuffle layout");
            require(stages.emplace(b.producer_stage,found->producer_stage).second,
                "source graph aliases retained producer identities");
            exchanges.emplace(b.exchange_id,found->exchange_id);
        }
    }
    const auto allocate=[](auto &next) {
        require(next<std::numeric_limits<std::decay_t<decltype(next)>>::max(),"source graph identity capacity exhausted");
        return next++;
    };
    for(const auto &stage:lowered.query.stages) {
        if(!stages.count(stage.id))stages.emplace(stage.id,allocate(next_stage));
        for(const auto &edge:stage.exchanges) {
            require(edge.kind==ExchangeKind::Hash,"source replan requires ordinary Hash Exchanges");
            if(!exchanges.count(edge.id))exchanges.emplace(edge.id,allocate(next_exchange));
        }
    }
    auto plan=copy_plan_header(base->plan());
    for(const auto &stage:base->plan().stages)if(retained.count(stage.id))plan.stages.push_back(stage);
    SourceAdaptiveRevision revision;revision.base=base;
    for(auto stage:lowered.query.stages) {
        stage.id=stages.at(stage.id);
        if(retained.count(stage.id))continue;
        for(auto &edge:stage.exchanges)edge.id=exchanges.at(edge.id);
        for(auto &task:stage.tasks) {
            for(auto &input:task.inputs)if(input.producer) {
                const auto old_producer=input.producer->stage_id;
                const auto old_count=stage_at(lowered.query,old_producer).tasks.size();
                input.producer->stage_id=stages.at(old_producer);
                if(retained.count(input.producer->stage_id)) {
                    const auto &domain=stage_at(base->plan(),input.producer->stage_id).tasks;
                    require(input.shuffle && input.shuffle->map_begin==0 && input.shuffle->map_end==old_count,
                        "source graph retained cut requires a full ordinary map read");
                    input.shuffle->map_end=uint32_t(domain.size());
                    input.producer->task_id=domain.empty()?0:std::min_element(domain.begin(),domain.end(),
                        [](const auto &a,const auto &b) { return a.id<b.id; })->id;
                }
            }
            for(auto &port:task.input_ports)if(port.exchange)port.exchange=exchanges.at(port.exchange);
        }
        for(auto &group:stage.shuffle_reads)for(auto &input:group.inputs)input.exchange=exchanges.at(input.exchange);
        revision.decision.revised_stages.push_back(stage.id);revision.changed_computations.push_back(stage.id);
        plan.stages.push_back(std::move(stage));
    }
    for(const auto &old:base->plan().stages)if(!retained.count(old.id) && old.id!=base->plan().result_stage)
        revision.retired_stages.push_back(old.id);
    // Bind every new cut to its actual lowerer-issued reader; old issued cuts
    // retain their exact Exchange and runtime/outcome, even if no longer read.
    std::vector<NativeShuffleQueryStageBinding> merged;
    for(const auto &b:old_bindings)if(retained.count(b.producer_stage))merged.push_back(b);
    for(auto b:bindings) {
        b.producer_stage=stages.at(b.producer_stage);b.exchange_id=exchanges.at(b.exchange_id);
        if(!retained.count(b.producer_stage))merged.push_back(b);
    }
    auto compiled=std::make_shared<NativeJobCompilation>(*lowered.query.native_job);
    std::map<int32_t,int32_t> ids{{compiled->result_stage,job->result_stage}};
    for(const auto &stage:compiled->stages)if(stage.shuffle_id) {
        const auto old=std::find_if(job->stages.begin(),job->stages.end(),[&](const auto &s) {
            return s.shuffle_id==stage.shuffle_id && retained.count(s.execution_stage);
        });
        ids.emplace(stage.id,old==job->stages.end()?allocate(next_source):old->id);
    }
    std::vector<NativeCompiledStage> definitions;
    for(const auto &stage:job->stages)if(retained.count(stage.execution_stage))definitions.push_back(stage);
    for(auto stage:compiled->stages) {
        stage.execution_stage=stages.at(stage.execution_stage);
        if(retained.count(stage.execution_stage))continue;
        stage.id=ids.at(stage.id);
        if(stage.exchange)stage.exchange=exchanges.at(*stage.exchange);
        for(auto &parent:stage.parents)parent=ids.at(parent);
        definitions.push_back(std::move(stage));
    }
    compiled->stages=std::move(definitions);compiled->result_stage=job->result_stage;
    // Execution reachability remains the EP contract. Source Job dependency
    // reachability is separately certified by the registry below; a retained
    // zero-Task source ancestor need not be an EP Result input.
    std::set<uint32_t> execution_required;
    std::vector<uint32_t> pending{plan.result_stage};
    while (!pending.empty()) {
        const auto id = pending.back(); pending.pop_back();
        if (!execution_required.insert(id).second) continue;
        for (const auto &task : stage_at(plan,id).tasks) for (const auto &input : task.inputs)
            if (input.producer) pending.push_back(input.producer->stage_id);
    }
    plan.historical_stages.clear();
    for (auto id : retained) if (!execution_required.count(id)) plan.historical_stages.push_back(id);
    std::shared_ptr<const ExecutionPlanValidation> validation;PlanValidationReuse reuse;
    validate_plan_reusing(plan,job->definition,validation,reuse);
    auto snapshot=make_plan_snapshot_from_validation(std::move(plan),base->query(),validation);
    compiled->definition=validation;
    revision.native_job=std::move(compiled);
    auto registry=controller->registry()->prepare_revision(base,snapshot,std::move(merged),*revision.native_job);
    // Reconnect source children by their actual RDD position. Compiler clones
    // cannot become registry identities merely by structural equality.
    const std::function<e::SparkPlan::Ptr(e::SparkPlan::Ptr,e::PlanningRDD::Ptr)> link=
        [&](auto node,auto native)->e::SparkPlan::Ptr {
        if(auto stage=access.cast<const a::ShuffleQueryStageExec>(node)) {
            require(stage->read_source()==native,"source graph lost its exact retained reader");return node;
        }
        auto inputs=native->inputs();auto children=node->children();
        require(inputs.size()==children.size(),"source graph has no exact RDD child mapping");
        e::SparkPlan::Children replacements;
        for(size_t i=0;i<children.size();++i)replacements.push_back(link(children[i],inputs[i]));
        if(access.cast<const e::exchange::ShuffleExchangeLike>(node)) {
            auto reader=access.cast<const NativeShuffledPlanningRDD>(native);
            require(reader && replacements.size()==1,"source graph Exchange lacks its actual lowered reader");
            return registry->with_source_child(access.cast<const e::exchange::ShuffleExchangeLike>(reader->region()),replacements[0]);
        }
        return node->make_copy(std::move(replacements));
    };
    auto physical=link(candidate,rdd);
    revision.decision.snapshot=snapshot;revision.decision.rule=AdaptiveRule::SourceReplan;
    revision.decision.consumer_stage=consumer;revision.decision.query_id=base->query();
    revision.decision.original_plan_sha256=initial->sha256();
    for(const auto &entry:sources)revision.sources.push_back(entry.second);
    require(!revision.sources.empty(),"source graph replan has no actual materialization fence");
    const auto &primary=revision.sources.front();
    revision.decision.producer_stage=primary->statistics.stage_id;
    revision.decision.producer_generation=primary->generation;revision.decision.selected=primary->statistics.selected;
    return {std::move(revision),access.export_root(registry),access.export_root(physical)};
}
class CoalescedRevisionDriver final : public NativeAdaptiveRevisionDriver {
public:
    CoalescedRevisionDriver(e::PlanningOwnerAccess &access, NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base,bool allow_coalescing=true,
            std::shared_ptr<const NativeJobCompilation> job = {})
        : original_(access.export_root(controller->input_plan())), initial_(base), admitted_(std::move(base)), allow_coalescing_(allow_coalescing), job_(std::move(job)) {
        if (allow_coalescing_ && initial_->plan().stages.size() >= 3) controller->enable_shuffle_admission();
        if (job_) {
            controller->enable_replan_admission();
            for(const auto &stage:initial_->plan().stages) {
                next_stage_=std::max(next_stage_,stage.id+1);
                for(const auto &edge:stage.exchanges)next_exchange_=std::max(next_exchange_,edge.id+1);
            }
            for(const auto &stage:job_->stages)next_source_=std::max(next_source_,stage.id+1);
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
            require(job_ && !pending_ && !receipt_ && !replan_,"source graph replan lacks its native installation owner");
            if (!enabled_) { receipt_=false;return {}; }
            replan_.emplace(lower_source_replan(access,controller,initial_,base,job_,sources_,stage,
                next_stage_,next_exchange_,next_source_));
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
        auto original = intermediate ? native_adaptive_task_plan(access,before) : access.borrow(original_);
        if (!intermediate) {
            // Rebuild the original lowered computation using only exact source
            // Stage identities already materialized by this action. A rejected
            // computation rewrite must not accidentally execute on the old EP.
            std::vector<e::PlanningBorrow<const a::ShuffleQueryStageExec>> stages;
            before->foreach([&](const auto &node) {
                if (auto s = access.cast<const a::ShuffleQueryStageExec>(node)) stages.push_back(s);
            });
            auto fallback = original->transform_down([&](const e::SparkPlan::Ptr &node) -> e::SparkPlan::Ptr {
                auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(node);
                if (!exchange) return node;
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
            });
            fallback_ = access.export_root(fallback);
        }
        auto reject = [&]() -> std::unique_ptr<SourceAdaptiveRevision> { installed_ = false; receipt_ = false; return {}; };
        const auto original_computation=native_adaptive_task_plan(access,original);
        if (!allow_coalescing_ || !enabled_ || !native_adaptive_task_plan(access,before)->fast_equals(*original_computation) ||
                !native_adaptive_task_plan(access,provisional)->fast_equals(*original_computation)) return reject();
        std::vector<e::PlanningBorrow<const a::AQEShuffleReadExec>> reads;
        provisional->foreach([&](const auto &node) {
            if (auto read = access.cast<const a::AQEShuffleReadExec>(node)) reads.push_back(read);
        });
        if (reads.size() != 1) return reject();
        const auto read = reads.front();
        auto source_stage = access.cast<const a::ShuffleQueryStageExec>(read->child());
        if (!source_stage || !source_stage->is_materialized()) return reject();
        auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(source_stage->plan());
        const auto binding = controller->registry()->binding_for(exchange);
        if (intermediate && controller->registry()->has_admitted_intermediate_input(binding.exchange_id)) return reject();
        auto source = sources_.find(binding.producer_stage);
        require(source != sources_.end(),"source coalescing lacks its actual completed materialization");
        const auto &specs = read->partition_specs();
        std::vector<uint32_t> boundaries{0};
        for (const auto &spec : specs) {
            const auto *coalesced = dynamic_cast<const e::CoalescedPartitionSpec *>(spec.get());
            if (!coalesced || coalesced->start_reducer_index < 0 ||
                    uint32_t(coalesced->start_reducer_index) != boundaries.back() ||
                    coalesced->end_reducer_index <= coalesced->start_reducer_index ||
                    uint32_t(coalesced->end_reducer_index) > binding.buckets) return reject();
            boundaries.push_back(uint32_t(coalesced->end_reducer_index));
        }
        // Empty/skew/local-read decisions have legal conservative execution;
        // this lowering increment accepts only complete ordinary intervals.
        if (boundaries.size() < 2 || boundaries.back() != binding.buckets) return reject();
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
        if (intermediate && consumer->native_fragment && consumer->native_fragment->partitioning.scope==NativePartitionScope::RowLocal) {
            auto exchange=access.cast<const e::exchange::ShuffleExchangeLike>(before);
            auto node=exchange->child();
            while (access.cast<const e::ProjectExec>(node) || access.cast<const e::FilterExec>(node)) {
                for (const auto &expression:node->expressions()) if (!expression || !expression->deterministic()) return reject();
                if (node->children().size()!=1) return reject();
                node=node->children()[0];
            }
            if (!access.cast<const a::ShuffleQueryStageExec>(node)) return reject();
        }
        const auto region=base->task_base(stage,0)->region();
        const bool sort_region=region && coalescible_sort_final_region(*region);
        if (intermediate && consumer->native_fragment && (consumer->native_fragment->partitioning.scope==NativePartitionScope::HashAggregate || sort_region)) {
            auto output=access.cast<const e::exchange::ShuffleExchangeLike>(before);
            auto node=output->child();
            while (access.cast<const e::ProjectExec>(node) || access.cast<const e::FilterExec>(node)) {
                for (const auto &expression:node->expressions()) if (!expression || !expression->deterministic()) return reject();
                if (node->children().size()!=1) return reject();
                node=node->children()[0];
            }
            auto final=access.cast<const e::aggregate::BaseAggregateExec<>>(node);
            const auto sorted=access.cast<const e::aggregate::SortAggregateExec>(node);
            if (!final || (!access.cast<const e::aggregate::HashAggregateExec>(node) && !(sort_region && sorted)) ||
                    final->is_streaming() || final->grouping_expressions().empty() || final->aggregate_expressions().empty()) return reject();
            if (sorted) {
                const auto sort=access.cast<const e::SortExec>(final->child());
                if (!sort || sort->global() || sort->child()!=source_stage ||
                        !catalyst::SortOrder::ordering_satisfies(sort->output_ordering(),final->required_child_ordering().at(0))) return reject();
                for (const auto &expression:sort->expressions()) if (!expression || !expression->deterministic()) return reject();
            } else if (final->child()!=source_stage) return reject();
            for (const auto &expression:final->expressions()) if (!expression || !expression->deterministic()) return reject();
            for (const auto &call:final->aggregate_expressions()) {
                const auto function=call ? access.cast<const catalyst::NativeAggregateFunction>(call->aggregate_function()) :
                    e::PlanningBorrow<const catalyst::NativeAggregateFunction>{};
                if (!call || call->mode()!=catalyst::AggregateMode::Final || call->is_distinct() ||
                        !call->deterministic() || !function || function->order_dependent()) return reject();
            }
        }
        auto decision = coalesce_shuffle_reads_to_boundaries(base,stage,*source->second,boundaries,initial_);
        if (!decision) return reject();
        planned_read->read_core()->assert_current();
        pending_ = decision->snapshot;
        candidate_ = access.export_root(provisional);
        return std::make_unique<SourceAdaptiveRevision>(SourceAdaptiveRevision{base,std::move(*decision),{},{source->second}});
    }
    void finish(e::PlanningOwnerAccess &access, NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base, std::shared_ptr<const ExecutionPlanSnapshot> proposed, bool installed) override {
        require(!closed_ && !result_submitted_ && pending_ && base == admitted_ && proposed == pending_ && !receipt_,
            "source admission receipt does not identify its exact pending candidate");
        if (replan_) {
            if (installed) {
                controller->registry()->install_revision(base,access.borrow(replan_->registry));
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
        if (installed_) controller->registry()->confirm_terminal_coalescing(record);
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
    bool pending_shuffle_ = false;
    std::shared_ptr<const NativeJobCompilation> job_;
    std::optional<LoweredReplan> replan_;
    uint32_t next_stage_=1,next_exchange_=1;
    int32_t next_source_=0;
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
