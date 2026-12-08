#include "lemo/cli/native_source_replan.hpp"
#include "lemo/plan/comparison.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include "lemo/protocol/metrics.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include <algorithm>
#include <functional>
#include <limits>
#include <set>
#include <tuple>

namespace lemo {
namespace {
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
using Stages = std::map<uint32_t,const PlanStage *>;
Stages stage_index(const ExecutionPlan &plan) {
    Stages result;
    for (const auto &stage : plan.stages) {
        require(!stage.table_output && result.emplace(stage.id,&stage).second,
            "source prefix merge requires unique, pure-read Stages");
        for (const auto &exchange : stage.exchanges)
            require(exchange.kind == ExchangeKind::Hash || exchange.kind == ExchangeKind::RoundRobin ||
                (exchange.kind == ExchangeKind::Broadcast && exchange.buckets == 1),
                "source prefix merge requires a Hash, RoundRobin or single-bucket Broadcast cut");
    }
    return result;
}
const PlanExchange &cut(const PlanStage &stage, uint32_t id, uint32_t port) {
    const auto found = std::find_if(stage.exchanges.begin(),stage.exchanges.end(),[&](const auto &value) {
        return value.id == id && value.port == port;
    });
    require(found != stage.exchanges.end(),"source prefix cut is outside its actual producing Stage/port");
    return *found;
}
using JobStages = std::map<int32_t,const NativeCompiledStage *>;
JobStages job_index(const NativeJobCompilation &job, const Stages &stages, uint32_t result, uint32_t port) {
    JobStages index;
    std::set<uint32_t> covered;
    std::set<int32_t> shuffles;
    for (const auto &source : job.stages) {
        require(source.provenance && stages.count(source.execution_stage) &&
            index.emplace(source.id,&source).second,"source prefix Job has foreign or duplicate Stage witnesses");
        covered.insert(source.execution_stage);
        if (source.id == job.result_stage) {
            require(!source.broadcast && source.execution_stage == result && source.output_port == port && !source.exchange && !source.shuffle_id,
                "source prefix Job lost its unique Result identity");
        } else {
            require(source.exchange && source.broadcast != bool(source.shuffle_id),
                "source prefix Job lost its actual Exchange identity");
            const auto &exchange = cut(*stages.at(source.execution_stage),*source.exchange,source.output_port);
            require(source.broadcast ? exchange.kind == ExchangeKind::Broadcast :
                (exchange.kind == ExchangeKind::Hash || exchange.kind == ExchangeKind::RoundRobin) && shuffles.insert(*source.shuffle_id).second,
                "source prefix Job has an inconsistent Broadcast or Shuffle witness");
        }
    }
    require(index.count(job.result_stage) && covered.size() == stages.size(),"source prefix Job has incomplete Stage coverage");
    for (const auto &entry : index) {
        std::set<int32_t> parents;
        for (auto parent : entry.second->parents)
            require(parent != entry.first && index.count(parent) && parents.insert(parent).second,
                "source prefix Job has duplicate or foreign parents");
    }
    std::set<int32_t> visited, visiting;
    const std::function<void(int32_t)> visit = [&](int32_t id) {
        if (visited.count(id)) return;
        require(visiting.insert(id).second,"source prefix Job has cyclic parents");
        for (auto parent : index.at(id)->parents) visit(parent);
        visiting.erase(id); visited.insert(id);
    };
    for (const auto &entry : index) visit(entry.first);
    return index;
}
const NativeCompiledStage &job_cut(const JobStages &index, uint32_t stage, uint32_t exchange,
        uint32_t port, int32_t shuffle) {
    const NativeCompiledStage *found = nullptr;
    for (const auto &entry : index) {
        const auto &value = *entry.second;
        if (value.execution_stage == stage && value.exchange == exchange && value.output_port == port &&
                value.shuffle_id == shuffle) {
            require(!found,"source prefix cut has ambiguous Job ownership"); found = &value;
        }
    }
    require(found,"source prefix cut has no actual native Job witness");
    return *found;
}
template<class Key,class Value> void bind(std::map<Key,Value> &map, Key from, Value to) {
    const auto inserted = map.emplace(from,to);
    require(inserted.second || inserted.first->second == to,"source prefix has conflicting identity mappings");
}
} // namespace

NativeSourceReplanIds::NativeSourceReplanIds(const ExecutionPlanSnapshot &initial, const NativeJobCompilation &job)
    : query_(initial.query()) {
    require(!query_.empty() && execution_plan_matches_validation(initial.plan(),job.definition),
        "source replan identity budget requires the original validated Job");
    observe(initial,job);
}
void NativeSourceReplanIds::observe(const ExecutionPlanSnapshot &snapshot, const NativeJobCompilation &job) {
    require(snapshot.query() == query_,"source replan identity budget belongs to another query");
    for (const auto &stage : snapshot.plan().stages) {
        next_stage_ = std::max(next_stage_,uint64_t(stage.id)+1);
        for (const auto &exchange : stage.exchanges) next_exchange_ = std::max(next_exchange_,uint64_t(exchange.id)+1);
    }
    for (const auto &stage : job.stages) {
        require(stage.id >= 0,"source replan has a negative native Job Stage identity");
        next_job_stage_ = std::max(next_job_stage_,uint64_t(stage.id)+1);
    }
}
uint32_t NativeSourceReplanIds::stage() {
    require(next_stage_ <= std::numeric_limits<uint32_t>::max(),"source replan Stage identity capacity exhausted");
    return uint32_t(next_stage_++);
}
uint32_t NativeSourceReplanIds::exchange() {
    require(next_exchange_ <= std::numeric_limits<uint32_t>::max(),"source replan Exchange identity capacity exhausted");
    return uint32_t(next_exchange_++);
}
int32_t NativeSourceReplanIds::job_stage() {
    require(next_job_stage_ <= uint64_t(std::numeric_limits<int32_t>::max()),"source replan Job Stage identity capacity exhausted");
    return int32_t(next_job_stage_++);
}

std::unique_ptr<NativeSourceReplanPrefix> NativeSourceReplanCompilation::merge_prefix(
        execution::PlanningOwnerAccess &access, const NativeJobCompilation &installed_job,
        const std::vector<uint32_t> &frozen_stages, NativeSourceReplanIds &ids) const {
    validate_current_inputs(access);
    const auto before = stage_index(base_->plan());
    const auto temporary = stage_index(definition_->plan());
    const auto old_jobs = job_index(installed_job,before,base_->plan().result_stage,base_->plan().result_port);
    const auto &fresh_job = *lowered_.query.native_job;
    const auto fresh_jobs = job_index(fresh_job,temporary,definition_->plan().result_stage,definition_->plan().result_port);
    require(definition_->plan().result_port == base_->plan().result_port &&
        temporary.at(definition_->plan().result_stage)->exchanges.empty() &&
        stage_output_schema(*temporary.at(definition_->plan().result_stage),definition_->plan().result_port) ==
            stage_output_schema(*before.at(base_->plan().result_stage),base_->plan().result_port),
        "source prefix merge changed the result contract");
    for (const auto &snapshot : definition_->plan().snapshots)
        require(std::any_of(base_->plan().snapshots.begin(),base_->plan().snapshots.end(),[&](const auto &original) {
            return plan_comparison_detail::Comparison::same(snapshot,original);
        }),"source prefix merge introduced an unpinned source snapshot");
    std::map<std::string,std::vector<const PlanInput *>> fixed_inputs;
    for (const auto &stage : base_->plan().stages) for (const auto &task : stage.tasks) for (const auto &input : task.inputs)
        if (!input.producer && !input.uri.empty()) fixed_inputs[input.uri].push_back(&input);
    for (const auto &stage : definition_->plan().stages) for (const auto &task : stage.tasks) for (const auto &input : task.inputs)
        if (!input.producer && !input.uri.empty()) {
            const auto found=fixed_inputs.find(input.uri);
            require(found!=fixed_inputs.end() && std::any_of(found->second.begin(),found->second.end(),[&](const auto *old) {
                return plan_comparison_detail::Comparison::same(input,*old);
            }),"source prefix merge changed a fixed external input contract");
        }
    ids.observe(*base_,installed_job);
    auto result = std::unique_ptr<NativeSourceReplanPrefix>(new NativeSourceReplanPrefix());
    result->owner_ = owner_;
    result->base_ = base_;
    using Output = std::pair<uint32_t,uint32_t>;
    std::map<Output,const Input *> imported;
    std::set<uint32_t> prefix;
    std::vector<uint32_t> pending = frozen_stages;
    require(std::set<uint32_t>(pending.begin(),pending.end()).size() == pending.size(),
        "source prefix merge duplicated a frozen Stage");
    for (const auto &input : inputs_) {
        const auto &old = *before.at(input.producer_stage);
        const auto &fresh = *temporary.at(input.lowered_producer_stage);
        const auto &old_cut = cut(old,input.exchange_id,input.output_port);
        const auto &fresh_cut = cut(fresh,input.lowered_exchange_id,input.lowered_output_port);
        require(fresh.id != definition_->plan().result_stage && old_cut.buckets == input.buckets &&
            fresh_cut.kind == old_cut.kind && fresh_cut.buckets == old_cut.buckets && fresh_cut.key_fields == old_cut.key_fields &&
            stage_output_schema(old,input.output_port) == stage_output_schema(fresh,input.lowered_output_port),
            "source prefix merge changed an authenticated cut's schema or Shuffle domain");
        const auto inserted = imported.emplace(Output{fresh.id,input.lowered_output_port},&input);
        if (!inserted.second) {
            const auto &previous = *inserted.first->second;
            require(std::tie(previous.producer_stage,previous.output_port,previous.exchange_id,previous.shuffle_id) ==
                std::tie(input.producer_stage,input.output_port,input.exchange_id,input.shuffle_id),
                "source prefix read occurrences disagree on their actual producer");
        }
        bind(result->stage_ids_,fresh.id,old.id);
        bind(result->exchange_ids_,fresh_cut.id,old_cut.id);
        const auto &original_source = job_cut(old_jobs,old.id,old_cut.id,old_cut.port,input.shuffle_id);
        const auto &temporary_source = job_cut(fresh_jobs,fresh.id,fresh_cut.id,fresh_cut.port,input.shuffle_id);
        bind(result->job_stage_ids_,temporary_source.id,original_source.id);
        pending.push_back(old.id);
    }
    // Retain actual recovery ancestry, including a source dependency whose EP
    // has no Task input (a zero-map domain). Neither a source Stage id nor an
    // empty selected output substitutes for the original Task dependency graph.
    while (!pending.empty()) {
        const auto id = pending.back(); pending.pop_back();
        require(before.count(id) && id != base_->plan().result_stage,
            "source prefix merge cannot retain a foreign or already frozen Result");
        if (!prefix.insert(id).second) continue;
        for (const auto &task : before.at(id)->tasks) for (const auto &input : task.inputs)
            if (input.producer) pending.push_back(input.producer->stage_id);
        for (const auto &entry : old_jobs) if (entry.second->execution_stage == id)
            for (auto parent : entry.second->parents) pending.push_back(old_jobs.at(parent)->execution_stage);
    }

    std::set<uint32_t> suffix;
    pending = {definition_->plan().result_stage};
    while (!pending.empty()) {
        const auto id = pending.back(); pending.pop_back();
        require(temporary.count(id),"source prefix merge has a foreign provisional dependency");
        if (result->stage_ids_.count(id) || !suffix.insert(id).second) continue;
        for (const auto &task : temporary.at(id)->tasks) for (const auto &input : task.inputs)
            if (input.producer) pending.push_back(input.producer->stage_id);
        for (const auto &entry : fresh_jobs) if (entry.second->execution_stage == id)
            for (auto parent : entry.second->parents) pending.push_back(fresh_jobs.at(parent)->execution_stage);
    }
    for (auto id : definition_->topological_order()) if (suffix.count(id)) {
        bind(result->stage_ids_,id,id == definition_->plan().result_stage ? base_->plan().result_stage : ids.stage());
        for (const auto &exchange : temporary.at(id)->exchanges) bind(result->exchange_ids_,exchange.id,ids.exchange());
    }
    for (const auto &entry : fresh_jobs) if (suffix.count(entry.second->execution_stage))
        bind(result->job_stage_ids_,entry.first,entry.first == fresh_job.result_stage ? installed_job.result_stage : ids.job_stage());

    const PlanShuffleDomains provisional_domains(definition_->plan()), installed_domains(base_->plan());
    ExecutionPlan merged = copy_plan_header(base_->plan());
    for (auto id : base_->topological_order()) if (prefix.count(id)) {
        merged.stages.push_back(*before.at(id)); result->retained_.push_back(id);
    }
    for (auto id : definition_->topological_order()) if (suffix.count(id)) {
        auto stage = *temporary.at(id);
        stage.id = result->stage_ids_.at(id);
        for (auto &exchange : stage.exchanges) exchange.id = result->exchange_ids_.at(exchange.id);
        for (auto &read : stage.shuffle_reads) for (auto &input : read.inputs)
            input.exchange = result->exchange_ids_.at(input.exchange);
        for (auto &task : stage.tasks) {
            for (auto &port : task.input_ports) if (port.exchange) port.exchange = result->exchange_ids_.at(port.exchange);
            for (auto &input : task.inputs) if (input.producer) {
                auto &producer = *input.producer;
                const auto replacement = imported.find({producer.stage_id,producer.port});
                if (replacement != imported.end()) {
                    const auto &binding = *replacement->second;
                    const auto &old_domain = installed_domains.domain({binding.producer_stage,0,0,binding.output_port});
                    if (input.shuffle) {
                        const auto &fresh_domain = provisional_domains.check(input);
                        if (input.shuffle->map_begin != 0 || input.shuffle->map_end != fresh_domain.maps->size())
                            throw execution::UnsupportedQueryExecutionPath(
                                "source prefix merge needs partial provisional mapper-domain lowering");
                        require(old_domain.maps->size() <= std::numeric_limits<uint32_t>::max(),
                            "source prefix merge mapper domain exceeds native capacity");
                        input.shuffle->map_end = uint32_t(old_domain.maps->size());
                        producer.task_id = old_domain.maps->empty() ? 0 : old_domain.maps->front();
                    } else {
                        const auto &fresh_domain = provisional_domains.domain(producer);
                        if (*fresh_domain.maps != *old_domain.maps)
                            throw execution::UnsupportedQueryExecutionPath(
                                "source prefix explicit mapper input needs complete-domain lowering");
                    }
                    producer.stage_id = binding.producer_stage; producer.port = binding.output_port;
                } else {
                    require(suffix.count(producer.stage_id),"source prefix merge has an unsigned imported output port");
                    producer.stage_id = result->stage_ids_.at(producer.stage_id);
                }
            }
        }
        result->revised_.push_back(stage.id); merged.stages.push_back(std::move(stage));
    }
    for (const auto &entry : before) if (!prefix.count(entry.first) && entry.first != base_->plan().result_stage)
        result->retired_.push_back(entry.first);
    // Source recovery ancestry can remain owned without being a Task input of
    // the new Result. Encode that distinction before certifying this version.
    const auto merged_stages=stage_index(merged);
    std::set<uint32_t> required;
    std::vector<uint32_t> pending_result{merged.result_stage};
    while (!pending_result.empty()) {
        const auto id=pending_result.back();pending_result.pop_back();
        if (!required.insert(id).second) continue;
        for (const auto &task : merged_stages.at(id)->tasks) for (const auto &input : task.inputs)
            if (input.producer) pending_result.push_back(input.producer->stage_id);
    }
    merged.historical_stages.clear();
    for (auto id : prefix) if (!required.count(id)) merged.historical_stages.push_back(id);
    std::shared_ptr<const ExecutionPlanValidation> validation;
    PlanValidationReuse reuse;
    validate_plan_reusing(merged,lowered_.query.validation,validation,reuse);
    result->definition_ = make_plan_snapshot_from_validation(std::move(merged),base_->query(),validation);

    auto job = std::make_shared<NativeJobCompilation>(installed_job);
    bool has_metrics=false;
    for (const auto &stage : result->definition_->plan().stages) {
        has_metrics|=stage.native_fragment && !task_metrics_bindings(*stage.native_fragment).empty();
        for (const auto &fragment : stage.native_variants) has_metrics|=!task_metrics_bindings(fragment).empty();
    }
    require(!has_metrics || (job->make_metrics_completion && lowered_.query.native_job->make_metrics_completion),
        "source metric suffix requires the original completion adapter and compiled target ownership");
    if (has_metrics && job->make_metrics_completion && lowered_.query.native_job->make_metrics_completion) {
        // Retain newly compiled graph-free targets even if this compilation's
        // PP roots are released. Do not instantiate a second completion ledger.
        using MetricsFactory=std::function<NativeJobCompilation::MetricsPreparation()>;
        const auto original=std::make_shared<const MetricsFactory>(job->make_metrics_completion);
        const auto additional=std::make_shared<const MetricsFactory>(lowered_.query.native_job->make_metrics_completion);
        job->make_metrics_completion=[original,additional] {
            auto prepare=(*original)();
            if (!prepare) return NativeJobCompilation::MetricsPreparation{};
            return NativeJobCompilation::MetricsPreparation{
                [prepare=std::move(prepare),additional](const TaskSpec &task,const ResultManifest &result,bool result_task) {
                    (void)additional; // Own the new targets; the original ledger merges their receipts.
                    return prepare(task,result,result_task);
                }};
        };
    }
    job->definition = std::move(validation); job->stages.clear();
    for (const auto &entry : old_jobs) if (prefix.count(entry.second->execution_stage)) job->stages.push_back(*entry.second);
    for (const auto &entry : fresh_jobs) if (suffix.count(entry.second->execution_stage)) {
        auto stage = *entry.second;
        stage.id = result->job_stage_ids_.at(stage.id);
        stage.execution_stage = result->stage_ids_.at(stage.execution_stage);
        if (stage.exchange) stage.exchange = result->exchange_ids_.at(*stage.exchange);
        for (auto &parent : stage.parents) parent = result->job_stage_ids_.at(parent);
        job->stages.push_back(std::move(stage));
    }
    (void)job_index(*job,stage_index(result->definition_->plan()),result->definition_->plan().result_stage,
        result->definition_->plan().result_port);
    result->native_job_ = std::move(job);
    replay_reads(access,*result);
    // Broadcast cuts have no Shuffle reader binding. Check their lowered
    // producer/port after ID remapping before deciding runtime eligibility.
    const auto final_stages=stage_index(result->definition_->plan());
    std::set<uint32_t> broadcasts;
    for (const auto &exchange : exchanges_) if (exchange.broadcast) {
        const auto &binding=exchange.broadcast->cut;
        const auto producer=result->stage_ids_.at(binding.producer);
        const auto id=result->exchange_ids_.at(binding.exchange);
        const auto value=exchange.broadcast->payload.value();
        const auto build=std::any_cast<NativeBroadcastBuild>(&value);
        require(cut(*final_stages.at(producer),id,binding.port).kind==ExchangeKind::Broadcast &&
            broadcasts.insert(id).second && build &&
            build->schema()==stage_output_schema(*final_stages.at(producer),binding.port),
            "source prefix lost its actual Broadcast cut or build schema");
        result->broadcasts_.push_back({access.export_root(access.borrow(exchange.source)),{id,producer,binding.port},
            exchange.broadcast->payload});
    }
    for (const auto &entry : final_stages) for (const auto &exchange : entry.second->exchanges)
        if (exchange.kind==ExchangeKind::Broadcast && !broadcasts.count(exchange.id)) {
            const auto prior=before.find(entry.first);
            require(prefix.count(entry.first) && prior!=before.end() &&
                plan_comparison_detail::Comparison::same(*entry.second,*prior->second),
                "source prefix has an unsigned or changed retained Broadcast cut");
        }
    bind_registry(access,*result);
    validate_current_inputs(access);
    return result;
}
void NativeSourceReplanCompilation::bind_registry(execution::PlanningOwnerAccess &access,
        NativeSourceReplanPrefix &prefix) const {
    validate_current_inputs(access);
    require(prefix.base_==base_ && prefix.read_specs_replayed_ && prefix.bindings_.empty() && prefix.native_job_ &&
        execution_plan_matches_validation(prefix.definition_->plan(),prefix.native_job_->definition),
        "source registry binding requires its actual fully compiled suffix");
    std::map<int32_t,const NativeCompiledStage *> jobs;
    for (const auto &stage : prefix.native_job_->stages) jobs.emplace(stage.id,&stage);
    std::set<int32_t> visited;
    std::set<uint32_t> required;
    std::vector<int32_t> pending{prefix.native_job_->result_stage};
    while (!pending.empty()) {
        const auto id = pending.back(); pending.pop_back();
        if (!visited.insert(id).second) continue;
        const auto &stage = *jobs.at(id);
        if (stage.exchange) required.insert(*stage.exchange);
        pending.insert(pending.end(),stage.parents.begin(),stage.parents.end());
    }
    const auto stages = stage_index(prefix.definition_->plan());
    const std::set<uint32_t> retained(prefix.retained_.begin(),prefix.retained_.end());
    std::map<uint32_t,size_t> bound;
    std::map<const execution::exchange::ShuffleExchangeLike *,uint32_t> aliases;
    const auto add = [&](NativeShuffleQueryStageBinding b) -> size_t {
        require(b.exchange && b.reader && stages.count(b.producer_stage),"source version has a foreign native reader");
        const auto &stage = *stages.at(b.producer_stage);
        const auto &exchange = cut(stage,b.exchange_id,b.output_port);
        require(exchange.buckets==b.buckets && stage_output_schema(stage,b.output_port)==b.reader->input_schema(),
            "source version reader differs from the final cut schema/domain");
        (void)job_cut(jobs,b.producer_stage,b.exchange_id,b.output_port,b.shuffle_id);
        const auto inserted = bound.emplace(b.exchange_id,prefix.bindings_.size());
        if (inserted.second) {
            const auto owner = aliases.emplace(&*b.exchange,b.exchange_id);
            require(owner.second || owner.first->second==b.exchange_id,"source version assigns an Exchange to different cuts");
            prefix.bindings_.push_back({access.export_root(b.exchange),access.export_root(execution::PlanningRDD::Ptr(b.reader)),
                b.shuffle_id,b.exchange_id,b.producer_stage,b.output_port,b.buckets,bool(required.count(b.exchange_id)),{}});
        } else {
            const auto &old = prefix.bindings_.at(inserted.first->second);
            require(access.borrow(old.exchange)==b.exchange && access.borrow(old.reader)==execution::PlanningRDD::Ptr(b.reader) &&
                old.shuffle==b.shuffle_id && old.producer==b.producer_stage && old.port==b.output_port && old.buckets==b.buckets,
                "source version has conflicting native cut witnesses");
        }
        return inserted.first->second;
    };
    const auto alias = [&](size_t index,execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike> node) {
        auto &binding = prefix.bindings_.at(index);
        require(bool(node),"source version has a foreign Exchange alias");
        if (node==access.borrow(binding.exchange)) return;
        const auto inserted = aliases.emplace(&*node,binding.id);
        require(inserted.second || inserted.first->second==binding.id,"source Exchange alias belongs to different cuts");
        if (inserted.second) binding.aliases.push_back(access.export_root(node));
    };
    for (auto &old : access.borrow(registry_)->replan_bindings(base_)) if (retained.count(old.binding.producer_stage)) {
        const auto index = add(old.binding);
        for (auto node : old.aliases) alias(index,node);
    }
    for (const auto &source : exchanges_) {
        if (source.broadcast) continue;
        const auto reader = access.cast<const NativeShuffledPlanningRDD>(access.borrow(source.reader));
        auto b = lowered_.result_plan.source_shuffle(access,reader,lowered_.query);
        const auto mapped = prefix.stage_ids_.find(b.producer_stage);
        if (mapped==prefix.stage_ids_.end()) continue; // A clipped provisional ancestor has no installed identity.
        b.producer_stage = mapped->second; b.exchange_id = prefix.exchange_ids_.at(b.exchange_id);
        if (retained.count(b.producer_stage)) {
            const auto old = bound.find(b.exchange_id);
            require(old!=bound.end(),"source alias has no authenticated retained cut");
            const auto &binding = prefix.bindings_.at(old->second);
            require(access.borrow(binding.exchange)==b.exchange &&
                access.borrow(binding.reader)==execution::PlanningRDD::Ptr(b.reader) && binding.shuffle==b.shuffle_id,
                "source alias changed the actual retained reader");
            b.output_port = binding.port;
        }
        const auto index = add(b);
        const auto node = access.cast<const execution::exchange::ShuffleExchangeLike>(access.borrow(source.source));
        require(bool(node),"source version lost its original source Exchange");
        const auto output = node->output(), normalized = b.exchange->output();
        require(output.size()==normalized.size(),"source Exchange normalization changed output width");
        for (size_t i=0;i<output.size();++i)
            require(output[i]->fast_equals(*normalized[i]),"source Exchange normalization changed output identity");
        alias(index,node);
    }
    size_t cuts = 0;
    for (const auto &stage : prefix.definition_->plan().stages) for (const auto &exchange : stage.exchanges)
        if (exchange.kind==ExchangeKind::Hash || exchange.kind==ExchangeKind::RoundRobin) {
            require(bound.count(exchange.id),"compiled source version omitted an actual final Shuffle cut");
            ++cuts;
        }
    require(cuts==prefix.bindings_.size(),"compiled source version has extra native cut witnesses");
    validate_current_inputs(access);
}
NativeSourceShuffleStageRegistry::Ptr NativeSourceShuffleStageRegistry::prepare_revision(
        const NativeSourceReplanPrefix &prefix) const {
    auto access = execution::CurrentAccess::get();
    const auto witnesses = prefix.registry_bindings(access);
    std::vector<NativeShuffleQueryStageBinding> bindings;
    for (const auto &value : witnesses) bindings.push_back(value.binding);
    auto prepared = prepare_version(prefix.base(), prefix.definition(), std::move(bindings), *prefix.native_job());
    prepared->bind_compiled_aliases(prefix.base(), prefix.definition(), witnesses);
    return prepared;
}

void NativeSourceShuffleStageRegistry::install_source_revision(const NativeSourceReplanPrefix &prefix,
        std::shared_ptr<const ExecutionPlanSnapshot> installed) const {
    install_source_bindings(prefix.base(), prefix.definition(), prefix.native_job(), prefix.read_specs_replayed(),
        prefix.retained_stages(), [&](execution::PlanningOwnerAccess &access) {
            return prefix.registry_bindings(access);
        }, installed);
}

std::vector<NativeSourceShuffleStageRegistry::ReplanBinding> NativeSourceReplanPrefix::registry_bindings(
        execution::PlanningOwnerAccess &access) const {
    owner_.assert_owner_thread();
    require(read_specs_replayed_ && definition_ && native_job_ && execution_plan_matches_validation(definition_->plan(),native_job_->definition),
        "source version bindings require the exact validated compiled graph");
    std::vector<NativeSourceShuffleStageRegistry::ReplanBinding> result;
    for (const auto &value : bindings_) {
        NativeSourceShuffleStageRegistry::ReplanBinding binding{{access.borrow(value.exchange),value.shuffle,value.id,
            value.producer,value.port,value.buckets,access.cast<const NativeShuffledPlanningRDD>(access.borrow(value.reader))},{},value.required};
        for (const auto &node : value.aliases) binding.aliases.push_back(access.borrow(node));
        result.push_back(std::move(binding));
    }
    return result;
}
} // namespace lemo
