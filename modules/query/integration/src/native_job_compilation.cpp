// Native adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// DAGScheduler.scala:516-542,646-735; Stage.scala:100-107; StageInfo.fromStage.
#include "lemo/cli/native_job_compilation.hpp"
#include "lemo/rdd/shuffle_services.hpp"
#include "native_result_recipe.hpp"
#include "native_result_budget.hpp"
#include "lemo/cli/metrics_completion.hpp"
#include "lemo/query/compiled_query.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/plan/physical_nodes.hpp"
#include "lemo/plan/comparison.hpp"
#include "lemo/scheduler/native_stage_input.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/resource_profile_manager.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/shuffle_dependency.hpp"
#include <algorithm>
#include <limits>
#include <map>
#include <set>
#include <stdexcept>
#include <unordered_set>
namespace lemo {
void NativeJobStageIds::bind_context(std::shared_ptr<SparkContext> context) {
    if(!context)throw std::invalid_argument("SQL Stage namespace has no Context");
    if(context_ && (context_.get()!=context.get() || context_.owner_before(context) || context.owner_before(context_)))
        throw std::invalid_argument("SQL Stage namespace cannot bridge Contexts");
    context_=std::move(context);
}
uint32_t NativeJobStageIds::fresh_stage() {
    if (next_stage_ == UINT32_MAX) throw std::overflow_error("SQL Stage namespace exhausted");
    return next_stage_++;
}
uint32_t NativeJobStageIds::fresh_exchange() {
    if (next_exchange_ == UINT32_MAX) throw std::overflow_error("SQL Exchange namespace exhausted");
    return next_exchange_++;
}
uint32_t NativeJobStageIds::exchange(int32_t shuffle) {
    const auto found=exchanges_.find(shuffle);
    if(found!=exchanges_.end())return found->second;
    const auto id=fresh_exchange();exchanges_.emplace(shuffle,id);return id;
}
uint32_t NativeJobStageIds::broadcast_exchange(int32_t build_rdd) {
    const auto found = broadcasts_.find(build_rdd);
    if (found != broadcasts_.end()) return found->second;
    const auto id = fresh_exchange(); broadcasts_.emplace(build_rdd, id); return id;
}
uint32_t NativeJobStageIds::producer(const std::vector<int32_t> &sources,const PlanStage &stage,
        const std::vector<int32_t> &broadcasts) {
    if(sources.empty() && broadcasts.empty())return fresh_stage();
    auto &versions=producers_[{sources,broadcasts}];
    for(const auto &previous:versions) {
        if(plan_comparison_detail::Comparison::same_stage_definition(previous,stage))return previous.id;
    }
    auto candidate=stage;
    candidate.id=fresh_stage();versions.push_back(std::move(candidate));return versions.back().id;
}
namespace {
void require(bool value,const char *message) {
    if(!value)throw physical::InvalidPhysicalPlan(message);
}
resource::ResourceProfile::Ptr actual_default_profile(const std::shared_ptr<SparkContext> &context) {
    if(const auto native=std::dynamic_pointer_cast<NativeSparkContext>(context))return native->default_resource_profile();
    const auto manager=context->resource_profile_manager();
    require(bool(manager),"native Job capture requires the actual Context default resource profile");
    return manager->default_resource_profile();
}
void qualify_metadata(const rdd::RDDNode &rdd,const std::shared_ptr<SparkContext> &context,
        const resource::ResourceProfile::Ptr &profile) {
    require(rdd.context()==context,"native Job Stage provenance mixes SparkContexts");
    require(!rdd.is_barrier(),"native Job capture does not support Barrier RDDs");
    require(rdd.get_storage_level()->equals(*storage::StorageLevel::none()) && !rdd.is_checkpointed_and_materialized(),
        "native Job capture does not support cached/checkpointed RDDs");
    const auto actual=rdd.get_resource_profile();
    require(!actual || actual==profile,"native Job capture does not support custom ResourceProfiles");
}
auto metric_registration(const std::shared_ptr<SparkContext> &context) {
    return [context] {
        auto metrics = std::make_shared<executor::TaskMetrics>();
        metrics->register_with_context(*context);
        return metrics;
    };
}
std::shared_ptr<const scheduler::NativeStageProvenance> provenance(const std::shared_ptr<rdd::RDDNode> &rdd,
        const std::shared_ptr<SparkContext> &context,const resource::ResourceProfile::Ptr &profile) {
    require(bool(rdd),"native Job Stage has no actual RDD provenance");
    qualify_metadata(*rdd,context,profile);
    auto value=std::make_shared<scheduler::NativeStageProvenance>(scheduler::NativeStageProvenance{
        scheduler::RddOrigin{rdd->id(), {}},rdd->creation_site(),profile->id(),rdd->output_deterministic_level(),{}});
    std::get<scheduler::RddOrigin>(value->origin).rdd_infos.push_back(storage::RDDInfo::from_rdd(*rdd));
    for(const auto &ancestor:rdd->get_narrow_ancestors()) {
        qualify_metadata(*ancestor,context,profile);
        std::get<scheduler::RddOrigin>(value->origin).rdd_infos.push_back(storage::RDDInfo::from_rdd(*ancestor));
    }
    // Register fresh accumulators with the original real host. A Context owns
    // neither the RDD planning services nor its DuckDB compilation database.
    value->make_registered_metrics = metric_registration(context);
    return value;
}
}
static void capture_metrics(NativeJobCompilation &compiled, const CompiledQuery &query) {
    std::map<int64_t, execution::AggregatingAccumulator::NativePtr> original_metrics;
    std::map<int64_t, execution::metric::SQLMetric::Ptr> original_row_counts;
    const auto retain_metrics = [&](const std::vector<TaskMetricsBinding> &bindings) {
        for (const auto &binding : bindings) {
            auto original = std::dynamic_pointer_cast<execution::AggregatingAccumulator>(util::AccumulatorContext::get(binding.accumulator));
            if (!original) {
                auto counter = std::dynamic_pointer_cast<execution::metric::SQLMetric>(util::AccumulatorContext::get(binding.accumulator));
                require(counter && counter->native_row_count_identity() == binding.definition.identity,
                    "native Job has no authentic original SQL row-count metric");
                original_row_counts.emplace(binding.accumulator, counter->sealed_handle());
                continue;
            }
            require(original && original->definition_identity() == binding.definition.identity, "native Job has no authentic original metric accumulator");
            original_metrics.emplace(binding.accumulator, original->sealed_handle());
        }
    };
    for (const auto &stage : query.stages) {
        if (stage.native_fragment) retain_metrics(checked_stage_computation(stage,0)->metrics());
        for (uint32_t variant = 1; variant <= stage.native_variants.size(); ++variant)
            retain_metrics(checked_stage_computation(stage,variant)->metrics());
    }
    std::vector<execution::AggregatingAccumulator::NativePtr> metrics_originals;
    for (auto &entry : original_metrics) metrics_originals.push_back(std::move(entry.second));
    std::vector<execution::metric::SQLMetric::Ptr> row_count_originals;
    for (auto &entry : original_row_counts) row_count_originals.push_back(std::move(entry.second));
    compiled.make_metrics_completion = [metrics_originals, row_count_originals] {
        auto metrics = std::make_shared<execution::MetricsCompletion>(metrics_originals, row_count_originals);
        return [metrics](const TaskSpec &spec, const ResultManifest &result, bool result_task) {
            return metrics->prepare(spec, result, result_task);
        };
    };
}

std::shared_ptr<NativeJobCompilation> capture_fragment_job_metadata(
        const CompiledQuery &query, const std::shared_ptr<NativeSparkContext> &context,
        const std::vector<const PlanStage *> &writers) {
    require(context && query.validation && execution_plan_matches_validation(query, query.validation),
        "fragment Job requires the original validated plan");
    const auto profile = context->default_resource_profile();
    const auto properties = context->get_local_properties();
    require(profile && properties, "fragment Job requires the current application context");
    auto job = std::make_shared<NativeJobCompilation>();
    job->definition = query.validation;
    job->properties = properties->clone();
    const auto site = context->get_call_site();
    // The reader proof covers all tasks. Resolve only its direct producer
    // coordinates, after those writers have received their Job-local IDs.
    const auto append = [&](const PlanStage &reader) {
        NativeCompiledStage stage;
        stage.execution_stage = reader.id;
        stage.id = static_cast<int32_t>(job->stages.size());
        if (reader.id == query.result_stage) {
            stage.output_port = query.result_port;
        } else {
            const auto &edge = reader.exchanges.at(0);
            stage.output_port = edge.port;
            stage.exchange = edge.id;
            stage.broadcast = edge.kind == ExchangeKind::Broadcast;
            if (!stage.broadcast) {
                require(edge.kind == ExchangeKind::Hash, "fragment Job requires a Hash or Broadcast writer");
                stage.shuffle_id = context->new_shuffle_id();
                require(*stage.shuffle_id >= 0, "fragment Shuffle identity exhausted");
            }
        }
        const auto add_parent = [&](const PlanTask &task, const auto &port) {
            const auto &producer = task.inputs.at(port.inputs.at(0)).producer;
            const auto parent = std::find_if(job->stages.begin(), job->stages.end(), [&](const auto &source) {
                return producer && source.execution_stage == producer->stage_id &&
                    source.output_port == producer->port && source.exchange == port.exchange;
            });
            require(parent != job->stages.end(), "fragment Job lost a direct Exchange parent");
            if (std::find(stage.parents.begin(), stage.parents.end(), parent->id) == stage.parents.end())
                stage.parents.push_back(parent->id);
        };
        if (reader.tasks.empty()) {
            require(reader.id == query.result_stage && writers.empty(), "empty fragment must be an independent Result");
        } else {
            const auto &task = reader.tasks.at(0);
            for (const auto &port : task.input_ports) {
                if (port.kind == PartitionReadKind::Source) continue;
                if (port.kind != PartitionReadKind::Narrow) {
                    add_parent(task, port);
                    continue;
                }
                // A validated grouped UNION branch has exactly one Shuffle input.
                const auto &producer = task.inputs.at(port.inputs.at(0)).producer;
                const auto branch = std::find_if(query.stages.begin(), query.stages.end(), [&](const auto &candidate) {
                    return producer && candidate.id == producer->stage_id;
                });
                require(branch != query.stages.end(), "fragment Job lost a narrow parent");
                const auto &group = branch->tasks.at(0);
                add_parent(group, group.input_ports.at(0));
            }
        }
        stage.provenance = std::make_shared<const scheduler::NativeStageProvenance>(scheduler::NativeStageProvenance{
            scheduler::FragmentOrigin{stage.execution_stage, stage.output_port, stage.shuffle_id, stage.broadcast}, site,
            profile->id(), rdd::DeterministicLevel::DETERMINATE, metric_registration(context)});
        job->stages.push_back(std::move(stage));
        return job->stages.back().id;
    };
    for (const auto *writer : writers) append(*writer);
    const auto result = std::find_if(query.stages.begin(), query.stages.end(),
        [&](const auto &stage) { return stage.id == query.result_stage; });
    require(result != query.stages.end(), "fragment Job lost the Result");
    job->result_stage = append(*result);
    capture_metrics(*job, query);
    return job;
}

CompiledQuery compile_exchange_graph(std::vector<CompiledQuery> branches) {
    require(!branches.empty(), "missing native Exchange graph");
    for (const auto &branch : branches)
        require(branch.native_job && !branch.native_job->fragment, "Exchange graph requires an RDD Job compilation");
    if (branches.size() == 1) return std::move(branches.front());

    using plan_comparison_detail::Comparison;
    CompiledQuery graph(copy_plan_header(branches.front()));
    graph.snapshots.clear();
    auto job = std::make_shared<NativeJobCompilation>();
    job->action = NativeJobCompilation::Action::ExchangePreparation;
    job->properties = branches.front().native_job->properties;
    std::map<uint32_t, size_t> stage_positions;
    std::map<uint32_t, int32_t> sources;
    for (auto &branch : branches) {
        const auto &part = *branch.native_job;
        require(part.action == job->action && part.definition == branch.validation &&
            part.preparation_stages.size() == 1 && !part.make_result_observer &&
            !part.make_listener && !part.registered && !part.action_failed &&
            !branch.lifecycle && !branch.adaptive && !branch.preparation &&
            branch.historical_stages.empty() && execution_plan_matches_validation(branch, branch.validation),
            "invalid Exchange graph branch");
        require(bool(job->properties) == bool(part.properties) &&
            (!job->properties || job->properties->snapshot() == part.properties->snapshot()),
            "Exchange branches have different execution properties");
        job->preparation_stages.push_back(part.preparation_stages.front());
        for (const auto &snapshot : branch.snapshots)
            if (std::none_of(graph.snapshots.begin(), graph.snapshots.end(),
                    [&](const auto &prior) { return Comparison::same(prior, snapshot); }))
                graph.snapshots.push_back(snapshot);
        for (const auto &generation : branch.cache_generations)
            if (std::find(graph.cache_generations.begin(), graph.cache_generations.end(), generation) ==
                    graph.cache_generations.end()) graph.cache_generations.push_back(generation);

        // Keep a single Result description for the plan header. Other unused
        // Shuffle reader projections are not execution dependencies. A build
        // Result, in contrast, is the actual Broadcast writer and must survive.
        const bool first = &branch == &branches.front();
        for (auto &stage : branch.stages) {
            if (!first && stage.id == branch.result_stage && stage.exchanges.empty()) continue;
            auto [pos, inserted] = stage_positions.emplace(stage.id, graph.stages.size());
            if (inserted) graph.stages.push_back(std::move(stage));
            else require(Comparison::same(graph.stages.at(pos->second), stage),
                "shared Exchange producer changed its execution definition");
        }

        // All source indices are local to the branch. Build the entire mapping
        // before translating any parent, even when a parent follows its child.
        std::map<int32_t, int32_t> remap;
        const auto start = job->stages.size();
        for (const auto &stage : part.stages) {
            if (!first && stage.id == part.result_stage && !stage.exchange) continue;
            require(stage.provenance && std::holds_alternative<scheduler::RddOrigin>(stage.provenance->origin) &&
                job->stages.size() < size_t(INT32_MAX),
                "native Exchange graph requires source Stage provenance and bounded identities");
            auto id = int32_t(job->stages.size());
            if (stage.exchange) id = sources.emplace(*stage.exchange, id).first->second;
            require(remap.emplace(stage.id, id).second, "repeated source Stage");
            if (size_t(id) == job->stages.size()) job->stages.push_back(stage);
        }
        if (first) job->result_stage = remap.at(part.result_stage);
        for (const auto &stage : part.stages) {
            if (!remap.count(stage.id)) continue;
            const auto id = remap.at(stage.id);
            auto &merged = job->stages.at(id);
            auto parents = stage.parents;
            for (auto &parent : parents) parent = remap.at(parent);
            std::sort(parents.begin(), parents.end());
            if (size_t(id) >= start) {
                merged.id = id;
                merged.parents = std::move(parents);
            } else {
                require(merged.execution_stage == stage.execution_stage && merged.output_port == stage.output_port &&
                    merged.broadcast == stage.broadcast && merged.shuffle_id == stage.shuffle_id &&
                    merged.parents == parents && std::get<scheduler::RddOrigin>(merged.provenance->origin).rdd_id ==
                        std::get<scheduler::RddOrigin>(stage.provenance->origin).rdd_id,
                    "shared Exchange producer changed its source lineage");
            }
        }
    }
    graph.validation = validate_exchange_preparation_graph(graph, job->preparation_stages);
    job->definition = graph.validation;
    capture_metrics(*job, graph);
    graph.native_job = std::move(job);
    return graph;
}

std::shared_ptr<const NativeJobCompilation> capture_native_job_compilation(
        const std::shared_ptr<execution::SQLExecutionRDD> &result,const CompiledQuery &query,
        const std::vector<NativeJobShuffleCapture> &captures, const std::vector<NativeJobBroadcastCapture> &broadcasts) {
    require(result && query.validation,"native Job capture requires actual result RDD and validated definition");
    require(captures.size()+broadcasts.size()<size_t(std::numeric_limits<int32_t>::max()),"native Job source Stage capacity exceeded");
    const auto context=result->context();const auto profile=actual_default_profile(context);
    require(bool(profile),"native Job Context has no real default ResourceProfile");
    auto compiled=std::make_shared<NativeJobCompilation>();compiled->definition=query.validation;
    capture_metrics(*compiled,query);
    const auto properties=result->captured_local_properties();
    compiled->properties=properties?properties->clone():nullptr;
    // IDs belong to this compilation's source Stage domain, never EP stage IDs
    // or process-wide application IDs. Actual Shuffle identity remains separate.
    std::map<int32_t,int32_t> source_ids;
    std::map<int32_t,const rdd::ShuffleDependencyNode *> dependencies;
    for(size_t i=0;i<captures.size();++i) {
        const auto &capture=captures[i];
        require(bool(capture.shuffle)!=bool(capture.cartesian_map),"native Job requires one actual Shuffle declaration");
        const auto dependency=capture.shuffle?capture.shuffle->dependency():capture.cartesian_map->dependency();
        const auto parent=capture.shuffle?capture.shuffle->parent():capture.cartesian_map->parent();
        require(dependency && dependency->shuffle_rdd()==parent && parent->context()==context,"native Job Shuffle declaration has another actual parent/Context");
        require(source_ids.emplace(dependency->shuffle_id(),int32_t(i)).second,
            "native Job has duplicate actual source Shuffle identity");
        dependencies.emplace(dependency->shuffle_id(),dependency.get());
    }
    std::map<const NativeBatchRDD *,int32_t> broadcast_ids;
    for(size_t i=0;i<broadcasts.size();++i) {
        const auto &capture=broadcasts[i];
        require(capture.build && capture.build->context()==context &&
            broadcast_ids.emplace(capture.build.get(),int32_t(captures.size()+i)).second,
            "native Job broadcast has foreign or ambiguous build provenance");
    }
    const auto parents=[&](const std::shared_ptr<rdd::RDDNode> &start) {
        std::set<int32_t> ids;std::unordered_set<const rdd::RDDNode *> visited;
        std::vector<std::shared_ptr<rdd::RDDNode>> pending{start};
        while(!pending.empty()) {
            auto current=std::move(pending.back());pending.pop_back();
            require(bool(current),"native Job dependency has no actual RDD");
            if(!visited.insert(current.get()).second)continue;
            qualify_metadata(*current,context,profile);
            if(const auto join=std::dynamic_pointer_cast<NativeBroadcastJoinRDD>(current)) {
                const auto build=broadcast_ids.find(join->build().parent().get());
                require(build!=broadcast_ids.end(),"native Job broadcast declaration has no actual build ResultStage");
                ids.insert(build->second);
            }
            const auto snapshot=current->dependencies();
            for(const auto &dependency:*snapshot) {
                require(bool(dependency),"native Job has null actual dependency");
                if(const auto shuffle=dynamic_cast<const rdd::ShuffleDependencyNode *>(dependency.get())) {
                    const auto found=source_ids.find(shuffle->shuffle_id());
                    require(found!=source_ids.end() && dependencies.at(shuffle->shuffle_id())==shuffle,
                        "native Job actual Shuffle dependency has no matching compiled Exchange");
                    ids.insert(found->second);
                } else {
                    require(dynamic_cast<const rdd::NarrowDependencyNode *>(dependency.get()),
                        "native Job dependency is outside its actual narrow/Shuffle profile");
                    pending.push_back(dependency->rdd_node());
                }
            }
        }
        return std::vector<int32_t>(ids.begin(),ids.end());
    };
    for(size_t i=0;i<captures.size();++i) {
        const auto &capture=captures[i];NativeCompiledStage stage;stage.id=int32_t(i);
        const auto dependency=capture.shuffle?capture.shuffle->dependency():capture.cartesian_map->dependency();
        const auto parent=capture.shuffle?capture.shuffle->parent():capture.cartesian_map->parent();
        stage.shuffle_id=dependency->shuffle_id();stage.exchange=capture.exchange;
        stage.provenance=provenance(parent,context,profile);
        stage.parents=parents(parent);size_t owners=0;
        for(const auto &execution:query.stages)for(const auto &exchange:execution.exchanges)
            if(exchange.id==capture.exchange) {
                require(!(capture.hash_partitioned && capture.range_partitioned) &&
                    exchange.kind==(capture.range_partitioned?ExchangeKind::Range:
                        capture.hash_partitioned?ExchangeKind::Hash:
                        capture.round_robin?ExchangeKind::RoundRobin:ExchangeKind::Gather) &&
                    exchange.buckets==(capture.cartesian_map?1U:uint32_t(capture.shuffle->handle()->num_partitions())) &&
                    (!capture.cartesian_map || (!capture.hash_partitioned && !capture.range_partitioned)),
                    "native Job actual Shuffle differs from final EP Exchange");
                stage.execution_stage=execution.id;stage.output_port=exchange.port;++owners;
            }
        require(owners==1,"native Job source Shuffle has ambiguous final EP producer ownership");
        require(std::find(stage.parents.begin(),stage.parents.end(),stage.id)==stage.parents.end(),
            "native Job source Shuffle depends on itself");
        compiled->stages.push_back(std::move(stage));
    }
    for(size_t i=0;i<broadcasts.size();++i) {
        const auto &capture=broadcasts[i];NativeCompiledStage stage;
        stage.id=int32_t(captures.size()+i);stage.broadcast=true;stage.exchange=capture.exchange;
        stage.provenance=provenance(capture.build,context,profile);stage.parents=parents(capture.build);
        size_t owners=0;
        for(const auto &execution:query.stages)for(const auto &exchange:execution.exchanges)
            if(exchange.id==capture.exchange) {
                require(exchange.kind==ExchangeKind::Broadcast && exchange.buckets==1 &&
                    execution.tasks.size()==size_t(capture.build->get_num_partitions()),
                    "native Job build ResultStage differs from complete Broadcast producer domain");
                stage.execution_stage=execution.id;stage.output_port=exchange.port;++owners;
            }
        require(owners==1 && std::find(stage.parents.begin(),stage.parents.end(),stage.id)==stage.parents.end(),
            "native Job broadcast source has ambiguous ownership or a self dependency");
        compiled->stages.push_back(std::move(stage));
    }
    NativeCompiledStage final;final.id=int32_t(captures.size()+broadcasts.size());compiled->result_stage=final.id;
    final.execution_stage=query.result_stage;final.output_port=query.result_port;
    final.provenance=provenance(result,context,profile);final.parents=parents(result);
    compiled->stages.push_back(std::move(final));
    // Parent membership is actual source dependency provenance, not an EP-ID
    // join. Check that every declared source Stage is reachable from the result.
    std::set<int32_t> reachable;std::vector<int32_t> pending{compiled->result_stage};
    while(!pending.empty()) {
        const auto id=pending.back();pending.pop_back();
        if(!reachable.insert(id).second)continue;
        for(auto parent:compiled->stages.at(size_t(id)).parents)pending.push_back(parent);
    }
    require(reachable.size()==compiled->stages.size(),"native Job retained a Shuffle outside actual result lineage");
    return compiled;
}
// Immutable lineage from the actual one-stage lowering. RDD ids, operation
// scopes, call sites and registration closures belong to the current request.
class NativeJobShape final {
public:
    struct Node {
        std::string name;
        int32_t partitions;
        std::vector<size_t> parents;
        rdd::DeterministicLevel level;
    };
    std::vector<Node> nodes;
    int32_t profile;
};
namespace {
bool only_call_site(const LocalProperties &properties) {
    auto values = properties.snapshot();
    values.erase(util::CallSite::SHORT_FORM);
    values.erase(util::CallSite::LONG_FORM);
    return values.empty();
}
} // namespace
std::shared_ptr<const NativeJobShape> capture_result_shape(const NativeJobCompilation &job) {
    if (job.fragment || !job.properties || job.stages.size() != 1 || job.result_stage != 0) return {};
    const auto &stage = job.stages.front();
    if (stage.id || !stage.parents.empty() || stage.broadcast || stage.exchange || stage.shuffle_id ||
            !stage.provenance) return {};
    const auto &p = *stage.provenance;
    const auto *source = std::get_if<scheduler::RddOrigin>(&p.origin);
    if (!source || source->rdd_infos.empty() || source->rdd_infos.size() > 128 || !source->rdd_infos.front() ||
            source->rdd_infos.front()->id != source->rdd_id) return {};
    auto shape = std::make_shared<NativeJobShape>();
    shape->profile = p.profile_id;
    if (!only_call_site(*job.properties)) return {};
    native_result_stage_detail::Budget budget(32 * 1024);
    std::map<int32_t, size_t> ids;
    for (const auto &info : source->rdd_infos) {
        if (!info || info->scope || info->is_barrier || info->is_cached() ||
                !budget.charge(info->name.size()) || !budget.charge(info->parent_ids.size(), sizeof(size_t)) ||
                !ids.emplace(info->id, ids.size()).second) return {};
    }
    for (const auto &info : source->rdd_infos) {
        NativeJobShape::Node node{info->name, info->num_partitions, {}, info->output_deterministic_level};
        for (auto parent : info->parent_ids) {
            if (!ids.count(parent)) return {};
            node.parents.push_back(ids.at(parent));
        }
        shape->nodes.push_back(std::move(node));
    }
    return shape;
}
std::shared_ptr<const NativeJobCompilation> bind_result_shape(const NativeJobShape &shape,
        const std::shared_ptr<NativeSparkContext> &context, const CompiledQuery &query) {
    auto profile = actual_default_profile(context);
    auto props = context->get_local_properties();
    if (!profile || profile->id() != shape.profile || !props) return {};
    if (!only_call_site(*props)) return {};
    std::vector<int32_t> ids;
    for (size_t i = 0; i < shape.nodes.size(); ++i) ids.push_back(context->new_rdd_id());
    const auto site = context->get_call_site();
    const auto env = SparkEnv::get();
    const auto &label = env && env->event_log_callsite_long_form() ? site.long_form : site.short_form;
    auto provenance = std::make_shared<scheduler::NativeStageProvenance>(scheduler::NativeStageProvenance{
        scheduler::RddOrigin{ids.front(), {}}, site, profile->id(), shape.nodes.front().level, {}});
    for (size_t i = 0; i < ids.size(); ++i) {
        const auto &node = shape.nodes[i];
        std::vector<int32_t> parents;
        for (auto index : node.parents) parents.push_back(ids.at(index));
        std::get<scheduler::RddOrigin>(provenance->origin).rdd_infos.push_back(std::make_shared<const storage::RDDInfo>(ids[i],
            node.name, node.partitions, storage::StorageLevel::none(), false, std::move(parents),
            label, std::nullopt, node.level));
    }
    provenance->make_registered_metrics = metric_registration(context);
    auto job = std::make_shared<NativeJobCompilation>();
    job->definition = query.validation;
    job->properties = props->clone();
    NativeCompiledStage result;
    result.execution_stage = query.result_stage;
    result.output_port = query.result_port;
    result.provenance = std::move(provenance);
    job->stages.push_back(std::move(result));
    job->make_metrics_completion = [] {
        auto completion = std::make_shared<execution::MetricsCompletion>(
            std::vector<execution::AggregatingAccumulator::NativePtr>{},
            std::vector<execution::metric::SQLMetric::Ptr>{});
        return [completion](const TaskSpec &spec, const ResultManifest &manifest, bool final) {
            return completion->prepare(spec, manifest, final);
        };
    };
    return job;
}
} // namespace lemo
