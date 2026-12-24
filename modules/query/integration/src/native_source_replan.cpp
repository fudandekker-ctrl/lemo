#include "lemo/common/startup_trace.hpp"
#include "lemo/cli/native_aqe_task_plan.hpp"
#include "lemo/cli/native_source_replan.hpp"
#include "lemo/cli/native_adaptive_spark_plan.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/plans/physical/partitioning.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include <algorithm>
#include <functional>
#include <map>
#include <set>
#include <tuple>

namespace lemo {
namespace e = execution;
namespace a = execution::adaptive;
namespace c = catalyst;
namespace {
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
e::SparkPlan::Ptr project_source_output(e::PlanningOwnerAccess &access,e::SparkPlan::Ptr original,
        const e::SparkPlan::Attributes &output) {
    const auto actual = original->output();
    require(actual.size() == output.size(),"source replan input changed its native output width");
    if (std::equal(actual.begin(),actual.end(),output.begin(),[](const auto &left,const auto &right) {
            return left->fast_equals(*right);
        })) return original;
    e::ProjectExec::NamedList values;
    for (size_t i=0;i<actual.size();++i) {
        if (actual[i]->fast_equals(*output[i])) { values.push_back(actual[i]); continue; }
        require(actual[i]->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
            (!actual[i]->nullable() || output[i]->nullable()),"source replan input changed its type/nullability proof");
        // ReusedExchange outputs are positional views of one actual producer.
        // Retain the original input ExprId in the child reference and issue the
        // source occurrence's ExprId only on its Alias. No name lookup occurs.
        auto reference = actual[i]->with_nullability(output[i]->nullable());
        const auto mapped = reference->with_name(output[i]->name())->with_expr_id(output[i]->expr_id())
            ->with_qualifier(output[i]->qualifier())->with_metadata(output[i]->metadata());
        require(mapped->fast_equals(*output[i]),"source replan input changed its type annotations");
        values.push_back(c::NodeFactory<c::Alias>::make(access,reference,output[i]->name(),output[i]->expr_id(),
            output[i]->qualifier(),std::optional<c::Metadata>(output[i]->metadata())));
    }
    // Only an actual output-identity change needs a Project. Structural paths
    // distinguish reads; an artificial identity Project would change the native
    // SHJ/Final direct-input contract without changing any source computation.
    const auto project = c::NodeFactory<e::ProjectExec>::make(access,std::move(values),original);
    const auto projected = project->output();
    for (size_t i=0;i<output.size();++i)
        require(projected[i]->fast_equals(*output[i]),"source replan occurrence adapter lost output identity");
    return project;
}
} // namespace
NativeSourceReplanCompilation::NativeSourceReplanCompilation(e::PlanningOwnerAccess &access,
        e::QueryExecutionSession::Ptr session, NativeSourceShuffleStageRegistry::Ptr registry,
        std::shared_ptr<const ExecutionPlanSnapshot> base,e::SparkPlan::Ptr candidate,e::SparkPlan::Ptr task_plan,
        e::PlanningRDD::Ptr rdd,NativeRDDExecution lowered,std::vector<Input> inputs,std::vector<Boundary> boundaries,
        std::vector<Exchange> exchanges,a::AdaptiveExecutionContext::Ptr source_context,bool reuse_enabled,std::vector<CacheProbe> probes,
        std::vector<MetricObservation> metrics)
    : owner_(access.dispatcher()),session_(access.export_root(session)),registry_(access.export_root(registry)),
      base_(std::move(base)),definition_(make_plan_snapshot_from_validation(
          static_cast<const ExecutionPlan &>(lowered.query),base_->query(),lowered.query.validation)),
      candidate_(access.export_root(candidate)),task_plan_(access.export_root(task_plan)),rdd_(access.export_root(rdd)),
      lowered_(std::move(lowered)),inputs_(std::move(inputs)),boundaries_(std::move(boundaries)),exchanges_(std::move(exchanges)),
      source_context_(source_context?access.export_root(source_context):e::PlanningRoot<const a::AdaptiveExecutionContext>{}),
      reuse_enabled_(reuse_enabled),cache_probes_(std::move(probes)),metrics_(std::move(metrics)) {}

std::unique_ptr<NativeSourceReplanCompilation> NativeSourceReplanCompilation::compile(e::PlanningOwnerAccess &access,
        e::QueryExecutionSession::Ptr session,NativeSourceShuffleStageRegistry::Ptr registry,
        std::shared_ptr<const ExecutionPlanSnapshot> base,e::SparkPlan::Ptr candidate,
        physical::PlanIdentity identity,physical::SessionId session_id,const std::optional<StorageSchema> &storage_schema,
        a::AdaptiveExecutionContext::Ptr source_context, native_rdd_execution_detail::RangeCompilationReuse *reuse) {
    require(session && registry && base && candidate,"source replan compilation requires actual query owners");
    auto active = session->activate_query();
    require(bool(active),"source replan Session activation unavailable");
    registry->validate_replan_base(base);
    const auto backend = access.cast<const NativeSparkPlanRDDBackend>(session->native_rdd_backend());
    const auto options = session->native_batch_preparation_options();
    const auto conf = session->sql_conf();
    require(backend && options && conf,"source replan requires the actual native backend/profile/SQLConf");
    require(!source_context || source_context->session()==session,"source replan cache belongs to another actual Session");
    const bool reuse_enabled=conf->exchange_reuse_enabled();
    require(e::exchange::ValidateRequirements::validate(*candidate),"source replan candidate violates physical requirements");
    std::vector<Input> inputs;
    std::vector<Boundary> boundaries;
    std::vector<CacheProbe> probes;
    std::vector<MetricObservation> metrics;
    std::map<const e::SparkPlan *,e::SparkPlan::Ptr> memo;
    std::map<const e::SparkPlan *,size_t> input_nodes;
    std::set<const e::SparkPlan *> visiting;
    const auto boundary = [&](e::SparkPlan::Ptr node,e::PlanningBorrow<const a::ShuffleQueryStageExec> stage,
            const e::PartitionSpecs &specs,bool cache_hit) -> e::SparkPlan::Ptr {
        const auto binding = registry->replan_input(stage,cache_hit ? source_context : a::AdaptiveExecutionContext::Ptr{});
        require(binding.reader->context() == backend->spark_context(),"source replan input belongs to another Context");
        const auto actual = binding.exchange->output(), visible = stage->output();
        e::SparkPlan::Ptr retained = stage;
        if (actual.size() != visible.size() || !std::equal(actual.begin(), actual.end(), visible.begin(),
                [](const auto &left, const auto &right) { return left->fast_equals(*right); }))
            retained = stage->new_reuse_instance(stage->id(), actual);
        // The Exchange in the lowering witness is a physical description.
        // Executing it would allocate a second dependency and reader. A Stage
        // carries the exact issued read source even in an occurrence view.
        const auto normalized=project_source_output(access,retained,node->output());
        inputs.push_back({access.identity_key(node),access.identity_key(normalized),access.identity_key(stage),access.identity_key(binding.reader),{},
            stage->id(),binding.shuffle_id,binding.producer_stage,binding.exchange_id,binding.output_port,binding.buckets,
            0,0,0,e::NativePartitionSpecs::create(specs).get(),{},{},cache_hit});
        auto &input=inputs.back();
        const auto maps=stage->runtime()->num_mappers(stage->shuffle());
        require(maps>=0,"source replan input has a negative mapper domain");
        input.mappers=uint32_t(maps);
        for (const auto &spec:input.partition_specs) {
            const auto range=e::shuffle_partition_range(*spec,maps,int32_t(input.buckets));
            input.read_ranges.push_back({uint32_t(range.first_map),uint32_t(range.end_map),
                uint32_t(range.first_reducer),uint32_t(range.end_reducer)});
        }
        input_nodes.emplace(&*node,inputs.size()-1);
        boundaries.push_back({access.export_root(e::SparkPlan::Ptr(stage)),access.export_root(e::PlanningRDD::Ptr(binding.reader)),
            access.export_root(normalized),{}});
        return normalized;
    };
    const std::function<e::SparkPlan::Ptr(e::SparkPlan::Ptr)> normalize = [&](e::SparkPlan::Ptr node) -> e::SparkPlan::Ptr {
        if (auto found=memo.find(&*node);found!=memo.end()) return found->second;
        require(visiting.insert(&*node).second,"source replan candidate contains a cycle");
        e::SparkPlan::Ptr result;
        if (auto read=access.cast<const a::AQEShuffleReadExec>(node)) {
            const auto stage=access.cast<const a::ShuffleQueryStageExec>(read->child());
            require(bool(stage),"source replan read has no actual Shuffle Stage");
            result=boundary(node,stage,read->partition_specs(),false);
        } else if (auto stage=access.cast<const a::ShuffleQueryStageExec>(node)) {
            const auto binding=registry->replan_input(stage);
            result=boundary(node,stage,binding.reader->partition_specs(),false);
        } else {
            if (access.cast<const a::QueryStageExec>(node))
                throw e::UnsupportedQueryExecutionPath("source native replan currently lowers ordinary Hash Stage inputs");
            if (auto exchange=access.cast<const e::exchange::Exchange>(node)) {
                const auto broadcast=access.cast<const e::exchange::BroadcastExchangeExec>(exchange);
                auto hash=access.cast<const e::exchange::ShuffleExchangeExec>(exchange);
                if (!broadcast && !is_source_round_robin_rebalance(access,hash) &&
                    (!hash || !access.cast<const c::HashPartitioning>(hash->output_partitioning()) || hash->advisory_partition_size()))
                    throw e::UnsupportedQueryExecutionPath("source native replan requires qualified Shuffle cuts");
                if (reuse_enabled && hash) {
                    if (!source_context)
                        throw e::UnsupportedQueryExecutionPath("source replan Exchange reuse requires its actual AdaptiveExecutionContext");
                    // Match the source quick check BEFORE child traversal. The
                    // source cache alone selects reuse; registry authenticates
                    // its actual Stage/runtime/reader in this native execution.
                    const auto key=exchange->canonicalized();
                    const auto cached=source_context->find_stage(key);
                    probes.push_back({access.export_root(key),cached?access.export_root(e::SparkPlan::Ptr(cached)):
                        e::PlanningRoot<const e::SparkPlan>{}});
                    if (cached) {
                        const auto stage=access.cast<const a::ShuffleQueryStageExec>(cached);
                        if (!stage) throw e::UnsupportedQueryExecutionPath("source replan cache hit has no native Shuffle Stage");
                        const auto binding=registry->replan_input(stage,source_context);
                        result=boundary(node,stage,binding.reader->partition_specs(),true);
                    }
                }
            }
            if (!result) {
                e::SparkPlan::Children children;
                bool changed=false;
                for (auto child:node->children()) {
                    auto next=normalize(child);changed|=next!=child;children.push_back(next);
                }
                if (auto collector=access.cast<const e::CollectMetricsExec>(node)) {
                    // Source and Task views share the real registered target.
                    // Binding the original backend does not execute its child
                    // or force its lazy accumulator before actual lowering.
                    collector->bind_rdd_backend(backend);
                    require(children.size()==1,"source metrics normalization lost its unary input");
                    result=collector->with_native_input(children[0]);
                    metrics.push_back({access.export_root(node),access.export_root(result)});
                } else if (const auto join=access.cast<const e::joins::ShuffledJoin>(node);
                        join && join->is_skew_join()) {
                    const auto merge=access.cast<const e::joins::SortMergeJoinExec>(join);
                    const auto hash=access.cast<const e::joins::ShuffledHashJoinExec>(join);
                    const auto left=access.cast<const a::AQEShuffleReadExec>(terminal_skew_join_read(access,join,join->left()));
                    const auto right=access.cast<const a::AQEShuffleReadExec>(terminal_skew_join_read(access,join,join->right()));
                    const auto supported_read=[&](e::PlanningBorrow<const a::AQEShuffleReadExec> read) {
                        if (!read || read->partition_specs().size()>4096) return false;
                        const auto stage=access.cast<const a::ShuffleQueryStageExec>(read->child());
                        return stage && stage->is_materialized() && std::all_of(read->partition_specs().begin(),
                            read->partition_specs().end(),[](const auto &spec) {
                                return dynamic_cast<const e::PartialReducerPartitionSpec *>(spec.get()) ||
                                    dynamic_cast<const e::CoalescedPartitionSpec *>(spec.get());
                            });
                    };
                    const auto type=join->join_type();
                    const bool supported_type=merge ? bool(access.cast<const c::Inner>(type)) :
                        hash && (access.cast<const c::InnerLike>(type) || access.cast<const c::LeftOuter>(type) ||
                            access.cast<const c::RightOuter>(type));
                    if (join!=terminal_source_skew_join(access,candidate) || !supported_read(left) || !supported_read(right) ||
                            !supported_type ||
                            join->left_keys().size()!=1 || join->right_keys().size()!=1 ||
                            (!left->has_skewed_partition() && !right->has_skewed_partition()))
                        throw e::UnsupportedQueryExecutionPath("native source skew replay requires an eligible terminal single-key shuffled Join");
                    // Compile the same local Join against the ordinary cut.
                    // Prefix replay must certify and install the selected pair layout.
                    if (merge) result=merge->with_skew_join_children(children.at(0),children.at(1),false);
                    else result=hash->with_skew_join_children(children.at(0),children.at(1),false);
                } else result=changed?node->make_copy(std::move(children)):node;
            }
        }
        visiting.erase(&*node);memo.emplace(&*node,result);return result;
    };
    const auto execution_plan=normalize(candidate);
    auto task_plan=native_adaptive_task_plan(access,execution_plan);
    std::vector<NativeRDDPath> read_paths;
    NativeRDDPath path;
    const std::function<void(e::SparkPlan::Ptr)> collect_paths = [&](e::SparkPlan::Ptr node) {
        if (const auto found=input_nodes.find(&*node);found!=input_nodes.end()) {
            require(read_paths.size()<10000,"source replan read occurrence capacity");
            inputs.at(found->second).paths.push_back(path);read_paths.push_back(path);return;
        }
        if (const auto broadcast=access.cast<const e::exchange::BroadcastExchangeExec>(node)) {
            // The Join's logical build input is the actual RDD under this
            // Exchange. The Exchange declares the cut, not a narrow RDD step.
            collect_paths(broadcast->child());
            return;
        }
        const auto children=node->children();
        for (size_t i=0;i<children.size();++i) {
            path.push_back(uint32_t(i));collect_paths(children[i]);path.pop_back();
        }
    };
    collect_paths(candidate);
    // This compiler does not perform global planning or choose new read specs.
    // Recheck normalized native capability; the source PP and exact specs stay
    // rooted separately for subsequent graph assembly and source receipts.
    // Native output validation already checks the entire Task tree. Only a
    // distinct execution tree can have additional physical requirements here.
    e::validate_native_batch_preparation_output(task_plan,*options);
    if (execution_plan != task_plan && !e::exchange::ValidateRequirements::validate(*execution_plan))
        throw e::UnsupportedQueryExecutionPath("selected source read layout needs native input-domain lowering");
    const auto normalized_output=task_plan->output();
    const auto expected_output=candidate->output();
    require(normalized_output.size()==expected_output.size(),"source Task normalization changed output width");
    for (size_t i=0;i<expected_output.size();++i)
        require(normalized_output[i]->fast_equals(*expected_output[i]),"source Task normalization changed output identity");
    task_plan->bind_rdd_backend(backend);
    execution_plan->bind_rdd_backend(backend);
    auto rdd=c::NodeFactory<e::SQLPlanningRDD>::make(access,execution_plan->execute(),*conf);
    auto lowered = [&] {
        StartupTrace timing("master", "spark_read.lower_source_replan");
        return lower_native_rdd_execution(rdd,identity,session_id,storage_schema,access.dispatcher(),nullptr,read_paths,nullptr,reuse);
    }();
    require(bool(lowered.query.native_job),"source candidate lost its actual Job compilation");
    const auto output=candidate->output();
    require(output.size()==lowered.output_expr_ids.size(),"source candidate output width differs after lowering");
    for (size_t i=0;i<output.size();++i)
        require(output[i]->expr_id()==lowered.output_expr_ids[i],"source candidate output occurrence differs after lowering");
    for (size_t i=0;i<inputs.size();++i) {
        auto occurrence=access.borrow(boundaries[i].normalized)->execute();
        require(bool(access.cast<const NativeBatchPlanningRDD>(occurrence)),"source candidate lost its actual native read occurrence");
        inputs[i].normalized_rdd=access.identity_key(occurrence);
        boundaries[i].normalized_reader=access.export_root(occurrence);
        const auto reader=access.cast<const NativeShuffledPlanningRDD>(access.borrow(boundaries[i].reader));
        const auto fresh=lowered.result_plan.source_shuffle(access,reader,lowered.query);
        require(fresh.buckets==inputs[i].buckets,"source candidate changed a reused cut's reducer domain");
        inputs[i].lowered_producer_stage=fresh.producer_stage;
        inputs[i].lowered_exchange_id=fresh.exchange_id;
        inputs[i].lowered_output_port=fresh.output_port;
        std::set<std::tuple<uint32_t,uint32_t,uint32_t>> consumed;
        for (const auto &read_path:inputs[i].paths) {
            for (const auto &read:lowered.result_plan.source_read(access,read_path,occurrence,lowered.query)) {
                require(read.exchange==fresh.exchange_id,"source candidate occurrence changed its actual Shuffle cut");
                if (consumed.emplace(read.stage,read.task,read.port).second) inputs[i].native_reads.push_back(read);
            }
        }
    }
    std::vector<Exchange> exchanges;
    std::set<const e::SparkPlan *> witnessed;
    const std::function<void(e::SparkPlan::Ptr)> collect_exchanges = [&](e::SparkPlan::Ptr node) {
        if (const auto found=input_nodes.find(&*node);found!=input_nodes.end()) {
            // The source creation path still visits this actual occurrence
            // after adoption. Authenticate its alias even though compilation
            // imported the existing cut without traversing its producer.
            if (access.cast<const e::exchange::ShuffleExchangeLike>(node) && witnessed.insert(&*node).second) {
                const auto index=found->second;
                const auto reader=access.cast<const NativeShuffledPlanningRDD>(access.borrow(boundaries[index].reader));
                const auto binding=lowered.result_plan.source_shuffle(access,reader,lowered.query);
                const auto original=node->output(), actual=binding.exchange->output();
                if (original.size()!=actual.size() || !std::equal(original.begin(),original.end(),actual.begin(),
                        [](const auto &left,const auto &right) { return left->fast_equals(*right); }))
                    throw e::UnsupportedQueryExecutionPath("cached source occurrence requires a positional Project outside its Exchange");
                exchanges.push_back({access.export_root(node),access.export_root(e::PlanningRDD::Ptr(reader)),{}});
            }
            return; // The cached producer subtree remains clipped.
        }
        // Qualified native reuse shares the actual Exchange below occurrence
        // Projects. Cut witnesses belong to producer identities, so traverse
        // each node once. collect_paths above must still visit every consumer
        // path: distinct read positions may carry distinct source read specs.
        if (!witnessed.insert(&*node).second) return;
        if (access.cast<const e::exchange::BroadcastExchangeExec>(node)) {
            const auto normalized=access.cast<const e::exchange::BroadcastExchangeExec>(memo.at(&*node));
            require(bool(normalized),"source candidate lost its normalized Broadcast Exchange");
            auto payload=normalized->execute_broadcast_payload();
            const auto value=payload.value();
            const auto build=std::any_cast<NativeBroadcastBuild>(&value);
            require(build,"source candidate Broadcast does not carry its native build");
            const auto cut=lowered.result_plan.source_broadcast(build->parent(),lowered.query);
            exchanges.push_back({access.export_root(node),{},Exchange::Broadcast{cut,std::move(payload)}});
        } else if (access.cast<const e::exchange::Exchange>(node)) {
            const auto normalized=memo.at(&*node);
            const auto reader=access.cast<const NativeShuffledPlanningRDD>(normalized->execute());
            require(bool(reader),"source candidate Exchange has no actual normalized native reader");
            (void)lowered.result_plan.source_shuffle(access,reader,lowered.query);
            exchanges.push_back({access.export_root(node),access.export_root(e::PlanningRDD::Ptr(reader)),{}});
        }
        for (auto child:node->children()) collect_exchanges(child);
    };
    collect_exchanges(candidate);
    auto result=std::unique_ptr<NativeSourceReplanCompilation>(new NativeSourceReplanCompilation(access,session,registry,
        std::move(base),candidate,task_plan,rdd,std::move(lowered),std::move(inputs),std::move(boundaries),std::move(exchanges),
        source_context,reuse_enabled,std::move(probes),std::move(metrics)));
    result->validate_current_inputs(access);
    return result;
}
std::vector<NativeResultPlanBinding::ReadOccurrence> NativeSourceReplanCompilation::read_occurrences(
        const NativeSourceReplanPrefix &prefix) const {
    require(prefix.base()==base_,"source read occurrence remap uses another prefix");
    auto occurrences = lowered_.result_plan.read_occurrences();
    for (auto &occurrence : occurrences) {
        auto inputs = std::make_shared<std::vector<NativeResultPlanBinding::ReadInput>>();
        for (auto input : *occurrence.inputs) {
            const auto stage = prefix.stage_ids().find(input.stage);
            const auto exchange = prefix.exchange_ids().find(input.exchange);
            if (stage==prefix.stage_ids().end() || exchange==prefix.exchange_ids().end()) continue;
            input.stage=stage->second;input.exchange=exchange->second;inputs->push_back(input);
        }
        occurrence.inputs=std::move(inputs);
    }
    return occurrences;
}
const std::vector<NativeCompiledStage> &NativeSourceReplanCompilation::compiled_stages() const {
    return lowered_.query.native_job->stages;
}
e::SparkPlan::Ptr NativeSourceReplanCompilation::candidate(e::PlanningOwnerAccess &access) const {
    owner_.assert_owner_thread();return access.borrow(candidate_);
}
e::SparkPlan::Ptr NativeSourceReplanCompilation::task_plan(e::PlanningOwnerAccess &access) const {
    owner_.assert_owner_thread();return access.borrow(task_plan_);
}
e::PlanningRDD::Ptr NativeSourceReplanCompilation::rdd(e::PlanningOwnerAccess &access) const {
    owner_.assert_owner_thread();return access.borrow(rdd_);
}
e::PlanningRDD::Ptr NativeSourceReplanCompilation::input_rdd(e::PlanningOwnerAccess &access,size_t input) const {
    owner_.assert_owner_thread();
    auto reader=access.borrow(boundaries_.at(input).normalized_reader);
    require(access.matches_identity(inputs_.at(input).normalized_rdd,reader),"source replan read occurrence lost its identity");
    return reader;
}
void NativeSourceReplanCompilation::validate_current_inputs(e::PlanningOwnerAccess &access) const {
    owner_.assert_owner_thread();
    const auto session=access.borrow(session_);
    auto active=session->activate_query();
    require(active && access.borrow(task_plan_)->rdd_backend()==session->native_rdd_backend(),
        "source replan compilation lost its actual Session/backend");
    require(bool(session->sql_conf()),"source replan lost its captured SQLConf");
    if (session->sql_conf()->exchange_reuse_enabled()!=reuse_enabled_)
        throw e::UnsupportedQueryExecutionPath("source replan Exchange reuse policy changed during compilation/admission");
    if (source_context_) {
        const auto context=access.borrow(source_context_);
        require(context->session()==session,"source replan cache lost its actual Session");
        for (const auto &probe:cache_probes_) {
            const auto current=context->find_stage(access.borrow(probe.key));
            const auto expected=probe.stage?access.borrow(probe.stage):e::SparkPlan::Ptr{};
            if (e::SparkPlan::Ptr(current)!=expected)
                throw e::UnsupportedQueryExecutionPath("source Stage cache changed during compilation/admission");
        }
    }
    const auto registry=access.borrow(registry_);
    registry->validate_replan_base(base_);
    for (const auto &metric : metrics_) {
        const auto source=access.cast<const e::CollectMetricsExec>(access.borrow(metric.source));
        const auto normalized=access.cast<const e::CollectMetricsExec>(access.borrow(metric.normalized));
        require(source && normalized && source->rdd_backend()==session->native_rdd_backend() &&
            normalized->rdd_backend()==session->native_rdd_backend() && source->accumulator()==normalized->accumulator(),
            "source metric recipe lost its actual observation/backend");
    }
    for (size_t i=0;i<inputs_.size();++i) {
        const auto stage=access.cast<const a::ShuffleQueryStageExec>(access.borrow(boundaries_[i].stage));
        const auto &input=inputs_[i];
        const auto binding=registry->replan_input(stage,input.cache_hit && source_context_ ?
            access.borrow(source_context_) : a::AdaptiveExecutionContext::Ptr{});
        require(access.matches_identity(input.stage,stage) && access.matches_identity(input.reader,binding.reader) &&
            access.matches_identity(input.normalized_node,access.borrow(boundaries_[i].normalized)) &&
            access.matches_identity(input.normalized_rdd,access.borrow(boundaries_[i].normalized_reader)) &&
            e::PlanningRDD::Ptr(binding.reader)==access.borrow(boundaries_[i].reader) && binding.shuffle_id==input.shuffle_id &&
            binding.producer_stage==input.producer_stage && binding.exchange_id==input.exchange_id &&
            binding.output_port==input.output_port && binding.buckets==input.buckets &&
            stage->runtime()->num_mappers(stage->shuffle())==int32_t(input.mappers),
            "source replan input changed during compilation");
    }
}
std::vector<NativeShuffleQueryStageBinding> NativeSourceReplanCompilation::lowered_bindings(e::PlanningOwnerAccess &access) const {
    owner_.assert_owner_thread();
    std::vector<NativeShuffleQueryStageBinding> result;
    std::set<const NativeBatchPlanningRDD *> visited;
    std::vector<e::PlanningRDD::Ptr> pending{access.borrow(rdd_)};
    while (!pending.empty()) {
        auto node=pending.back();pending.pop_back();
        if (auto sql=access.cast<const e::SQLPlanningRDD>(node)) {pending.push_back(sql->sql_rdd());continue;}
        const auto native=access.cast<const NativeBatchPlanningRDD>(node);
        require(bool(native),"source candidate has foreign native RDD lineage");
        if (!visited.insert(&*native).second) continue;
        if (auto reader=access.cast<const NativeShuffledPlanningRDD>(native))
            result.push_back(lowered_.result_plan.source_shuffle(access,reader,lowered_.query));
        for (auto child:native->inputs()) pending.push_back(child);
    }
    return result;
}
} // namespace lemo
