#include "../../../../tests/experimental_methods_access.hpp"
#include "../../../../tests/support/semantic_call_site.hpp"
#include "file_backed_aqe_fixture.hpp"
#include "../../../../tests/support/shared_worker_fixture.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "aqe_replan_fixture.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "native_job_running_cancel_fault.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/common/rpc_trace.hpp"
#include "lemo/common/async_log.hpp"
#include <duckdb/main/query_profiler.hpp>
#include <duckdb/main/profiler/profiling_node.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <fcntl.h>
#include <fstream>
#include <cstdlib>
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../execution/tests/native_query_services_fixture.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/cli/native_source_replan.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/native_result_action.hpp"
#include "lemo/cli/native_result_stage.hpp"
#include "lemo/cli/native_adaptive_result_action.hpp"
#include "lemo/cli/native_aqe_shuffle_read.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/adaptive/logical_query_stage.hpp"
#include "lemo/execution/adaptive/dynamic_join_selection.hpp"
#include "lemo/execution/adaptive/adaptive_rules_holder.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/adaptive/optimize_skew_in_rebalance_partitions.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/compilation/table_output.hpp"
#include "lemo/adaptive/materialization.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/plan/comparison.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/scheduler/active_job.hpp"
#include "lemo/scheduler/result_stage.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include <algorithm>
#include <atomic>
#include <iostream>
#include <future>
#include <thread>
#include <condition_variable>
#include <mutex>
#include "lemo/common/cancelled.hpp"
#include <map>
#include <numeric>
#include <optional>
#include <set>
#include <sstream>
#include <memory>
#include <string>
#include <vector>
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace p = physical;
namespace d = duckdb;
namespace fs = std::filesystem;
using test::native_query::make;
using test::native_query::cast;
using test::native_query::SplitCounter;
template<class T> using Borrow = e::PlanningBorrow<const T>;
using Services = test::native_query::PlanningServices;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
struct PublishedShuffleSnapshot {
    e::adaptive::MaterializationOutcome::Ptr outcome;
    e::adaptive::ShuffleQueryStageExec::MapStatsPtr stats;
    bool operator==(const PublishedShuffleSnapshot &other) const {
        return outcome == other.outcome && stats == other.stats;
    }
};
PublishedShuffleSnapshot published_shuffle(Borrow<e::adaptive::ShuffleQueryStageExec> stage) {
    check(stage && stage->is_materialized() && !stage->has_failed(),
        "historical Shuffle stage must retain its successful publication");
    // Observe the published typed payload and fixed outcome through public
    // contracts, without exposing the stage's private publication authority.
    return {stage->outcome(), stage->map_stats()};
}

template<class F> void rejects(F action, int line = __builtin_LINE()) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected invalid native AQE boundary to reject at line " + std::to_string(line));
}
struct Directory {
    fs::path path; bool success=false; bool owned=true; bool prepared_sources=false;
    explicit Directory(fs::path borrowed) : path(std::move(borrowed)), owned(false) {}
    Directory() {
        auto text=(fs::temp_directory_path()/"lemo-native-aqe-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("AQE fixture directory");path=text;
    }
    ~Directory() {
        if(!owned)return;
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"AQE fixture retained: "<<path<<'\n';
    }
};
// Real query runtime, each helper owns a distinct binding connection. No Task
// executor/lease provider is installed on this Master compilation path.
class Hints final : public c::HintErrorHandler {
    friend struct c::NodeFactory<Hints>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Hints(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) const override { fail(); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) const override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { fail(); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) const override { fail(); }
    void hint_overridden(const c::HintInfo &) const override { fail(); }
private:
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("AQE fixture has no hints"); }
};
void configure(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string excluded;
    for(const auto *name:{"OptimizeRand","ReorderAssociativeOperator","EliminateSerialization",
        "UnwrapCastInBinaryComparison","OptimizeCsvJsonExprs","NullPropagation","PushFoldableIntoBranches"}) {
        if(!excluded.empty())excluded+=',';
        excluded+=std::string("org.apache.spark.sql.catalyst.optimizer.")+name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
}
struct Case {
    bool sql_enabled=true, sql_coalesce=true, network_enabled=true, network_coalesce=true;
    bool explicit_number=false, parallelism_first=false, final_stage=true;
};
struct Observation {
    size_t created=0, closed=0, views=0;
    std::vector<std::weak_ptr<const AdaptiveControllerContext>> controllers;
    std::exception_ptr close_error;
    // External test roots retain source objects; listeners only weakly observe
    // this state, so no Job/listener/state ownership cycle is introduced.
    std::vector<std::shared_ptr<const scheduler::ActiveJob>> jobs;
    std::vector<std::vector<NativeResultPartitionReceipt>> job_receipts;
    std::vector<uint64_t> registered_rounds;
    std::vector<std::shared_ptr<const ExecutionPlanSnapshot>> definitions;
    std::vector<AdaptiveShuffleStatistics> consumed;
    // Enabled only for the separate real selected-block-loss execution.
    std::optional<std::pair<uint32_t,uint32_t>> generation_probe;
    std::vector<AdaptiveShuffleStatistics> completed_generations;
    std::vector<TaskIdentity> invalidated_producers;
};
class SourceJobListener final : public scheduler::JobListener {
public:
    SourceJobListener(std::weak_ptr<Observation> observed, size_t execution)
        : observed_(std::move(observed)), execution_(execution) {}
    void task_succeeded(int32_t output, const std::any &value) override {
        const auto observed=observed_.lock();check(bool(observed),"source Jobspy lost external test root");
        const auto &job=observed->jobs.at(execution_);
        const auto &receipt=std::any_cast<const NativeResultPartitionReceipt &>(value);
        check(output>=0 && receipt.output_id==uint32_t(output) && job->finished.at(output),
            "native publication callback lost dense finished outputId");
        if(job->num_finished==job->num_partitions) {
            const auto result=std::dynamic_pointer_cast<scheduler::ResultStage>(job->final_stage);
            check(result && !result->active_job() && result->job_ids.empty(),"native final callback preceded source cleanup");
            for(const auto &parent:result->parents)check(parent->job_ids.empty(),"native final callback retained parent membership");
        }
        observed->job_receipts.at(execution_).push_back(receipt);
    }
    void job_failed(std::exception_ptr error) override {
        if(error)std::rethrow_exception(error);
        throw std::runtime_error("source Jobspy received empty failure");
    }
private:
    const std::weak_ptr<Observation> observed_;
    const size_t execution_;
};
template<class Attempts>
void source_job_completed(const Observation &observed, const Attempts &attempts, size_t expected) {
    check(!observed.jobs.empty(),"native execution never registered its source Job");
    const auto &job=observed.jobs.back();
    const auto result=std::dynamic_pointer_cast<scheduler::ResultStage>(job->final_stage);
    check(result && job->num_partitions==int32_t(expected) && result->num_partitions==int32_t(expected) &&
        job->num_finished==int32_t(expected) && job->finished==std::vector<bool>(expected,true) && !result->active_job(),
        "actual native source Job differs from final current task domain or retained its backlink");
    const auto &receipts=observed.job_receipts.back();
    check(receipts.size()==expected,"native source Job listener omitted published partitions");
    for(size_t i=0;i<receipts.size();++i) {
        const auto &receipt=receipts[i];
        check(receipt.output_id==i && receipt.definition && receipt.selected && result->native_round() &&
            receipt.stage_round==*result->native_round(),"native receipt lost actual current snapshot or round");
        const auto &identity=receipt.selected->identity;
        check(receipt.definition->query()==identity.query_id &&
            receipt.definition->find_task(identity.stage_id,identity.task_id) &&
            result->native_input()->domain()->partitions().at(i).task_id==identity.task_id,
            "native dense outputId did not map to actual current TaskId");
        check(std::any_of(attempts.begin(),attempts.end(),[&](const auto &attempt) {
            return attempt.state=="selected" && attempt.identity==identity;
        }),"native listener receipt did not retain actual selected Attempt");
        const auto &stages=receipt.definition->plan().stages;
        const auto current=std::find_if(stages.begin(),stages.end(),[&](const auto &stage){return stage.id==identity.stage_id;});
        check(current!=stages.end() && current->tasks.size()==expected,"native receipt retained original pre-AQE task domain");
    }
}
class RecordingObserver final : public AdaptiveMaterializationObserver {
public:
    RecordingObserver(std::unique_ptr<AdaptiveMaterializationObserver> next,std::shared_ptr<Observation> observed,
        std::shared_ptr<const ExecutionPlanSnapshot> definition)
        : next_(std::move(next)),observed_(std::move(observed)) {
        ++observed_->created;observed_->definitions.push_back(std::move(definition));
    }
    void completed(uint32_t stage,std::shared_ptr<const Materialization> source) override {
        next_->completed(stage,source);
        if(observed_->generation_probe && stage==observed_->generation_probe->first) {
            // Metadata only: the production host has just consumed the real
            // OutputTracker completion. No IO, scheduler call or new job here.
            auto current=next_->shuffle_statistics(source,observed_->generation_probe->second);
            check(current && current->source==source && current->bucket_bytes && current->bucket_bytes->size()==4,
                "completed generation lost its concrete-stage statistics");
            for(size_t bucket=0;bucket<current->bucket_bytes->size();++bucket)
                check(current->bucket_bytes->at(bucket)==source->statistics.port_partitions.at({current->port,uint32_t(bucket)}).stored_bytes,
                    "completed generation MapStats differ from its actual selected bucket bytes");
            if(!observed_->completed_generations.empty()) {
                const auto &previous=observed_->completed_generations.back();
                check(source->generation>previous.source->generation && current->bucket_bytes!=previous.bucket_bytes,
                    "recovered generation reused old Shuffle completion cells");
                rejects([&]{next_->shuffle_statistics(previous.source,previous.port);});
                // Refusing the stale view cannot invalidate the new one.
                check(next_->shuffle_statistics(source,current->port).has_value(),
                    "stale-view refusal corrupted the current generation");
            }
            observed_->completed_generations.push_back(*current);
        }
    }
    void invalidated(const TaskIdentity &id,const std::string &detail) override {
        next_->invalidated(id,detail);
        if(observed_->generation_probe)observed_->invalidated_producers.push_back(id);
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(std::shared_ptr<const Materialization> current,uint32_t port) override {
        auto result=next_->shuffle_statistics(current,port);
        if(result) {
            check(result->source==current && result->port==port && result->bucket_bytes && result->bucket_bytes->size()==4,
                "native consumer lost actual current selected snapshot/port/buckets");
            for(size_t bucket=0;bucket<result->bucket_bytes->size();++bucket)
                check(result->bucket_bytes->at(bucket)==current->statistics.port_partitions.at({port,uint32_t(bucket)}).stored_bytes,
                    "native consumer used unrelated MapStats bytes");
            ++observed_->views;observed_->consumed.push_back(*result);
        }
        return result;
    }
    void close(std::exception_ptr error) override { observed_->close_error=error;next_->close(error);++observed_->closed; }
private:
    std::unique_ptr<AdaptiveMaterializationObserver> next_;
    std::shared_ptr<Observation> observed_;
};
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<NativePlanningRuntime> runtime;
    Case scenario;
    std::shared_ptr<Observation> observed;
};
Built compile(const TableDefinition &fixed,Case scenario,
        e::PlanningDispatcher planning_owner = {}, bool owner_call = false,
        NativeResultStageExecution *result_stage = nullptr,
        std::shared_ptr<const ResultActionFactory> *result_factory = nullptr) {
    if (!owner_call) {
        std::unique_ptr<e::PlanningHeapHost> local_host;
        if (!planning_owner) { local_host=std::make_unique<e::PlanningHeapHost>();planning_owner=local_host->dispatcher(); }
        std::optional<Built> result;
        planning_owner.invoke([&](e::PlanningOwnerAccess &) {
            auto context=util::ThreadContext::bind_root();result.emplace(compile(fixed,scenario,planning_owner,true,result_stage,result_factory));
        });
        if (local_host) {
            local_host->collect();planning_owner={};
            if (result->execution.query.adaptive->materialization_observer) rejects([&]{local_host->close();});
            else local_host->close();
            // A real factory Root/native lease retains Control after this facade.
        }
        return std::move(*result);
    }
    auto access=e::CurrentAccess::get();
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    conf->set_conf_string("spark.sql.adaptive.enabled",scenario.sql_enabled?"true":"false");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled",scenario.sql_coalesce?"true":"false");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst",scenario.parallelism_first?"true":"false");
    conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations",scenario.final_stage?"true":"false");
    NativeReadSessionOptions options;
    options.planner.join_selection.join_selection.num_shuffle_partitions=4;
    options.preparations.requirements.num_shuffle_partitions=4;
    options.preparations.requirements.default_num_shuffle_partitions=4;
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("orders",fixed);
    test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
    auto splits=make<SplitCounter>();
    const auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
        auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    auto logical=build_catalyst_query(*connection,query,provider);
    const auto attributes=logical->output();
    if(scenario.explicit_number)
        logical=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{attributes[0]},logical,4);
    else {
        const auto count=bind_native_count(*connection,attributes[1])->to_aggregate_expression();
        const auto star=bind_native_count_star(*connection)->to_aggregate_expression();
        logical=make<c::Aggregate>(c::LogicalPlan::Expressions{attributes[0]},c::Aggregate::AggregateList{
            attributes[0],make<c::Alias>(count,"nonnull_count"),make<c::Alias>(star,"row_count")},logical);
    }
    const auto qe=session->execute_plan(logical);
    const auto view=qe->to_rdd();
    const auto wrapper=e::export_execution_rdd(view);
    const auto native=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    check(bool(wrapper),"native AQE omitted actual QueryExecution/SQLExecutionRDD");
    const auto root=native;
    check(root && root->get_num_partitions()==4 && splits->value==1,"native AQE changed the original static RDD domain");
    auto execution=lower_native_rdd_execution(view,{p::PlanId(150),0},p::SessionId(151),{},planning_owner);
    check(execution.query.adaptive && execution.query.adaptive->shuffle_read_policy && execution.query.validation &&
        execution.query.stages.size()==2,"native AQE lacks immutable policy or real two-stage graph");
    const auto &policy=*execution.query.adaptive->shuffle_read_policy;
    const bool eligible=scenario.sql_enabled && scenario.sql_coalesce && scenario.final_stage && !scenario.explicit_number;
    check(policy.enabled==scenario.sql_enabled && policy.coalesce==scenario.sql_coalesce &&
        policy.parallelism_first==scenario.parallelism_first && policy.advisory_bytes==64ULL*1024*1024 &&
        policy.minimum_bytes==1024*1024,"native AQE did not freeze actual query SQLConf");
    size_t groups=0;
    for(const auto &stage:execution.query.stages) {
        if(stage.id==execution.query.result_stage)check(stage.tasks.size()==4,"AQE mutated compiled static reducer domain");
        else check(stage.tasks.size()==3,"AQE omitted actual original maps");
        groups+=stage.shuffle_reads.size();
    }
    check(groups==size_t(eligible) && policy.groups.size()==size_t(eligible),"AQE registered an unqualified or missing read domain");
    validate_adaptive_shuffle_read_policy(execution.query,policy);
    if(eligible) {
        const auto &group=policy.groups.begin()->second.front();
        check(policy.groups.begin()->first==execution.query.result_stage && group.inputs.size()==1 &&
            group.buckets==4 && group.tasks.size()==4,"native AQE policy lost its exact whole Hash read domain");
        auto foreign=policy;foreign.groups.emplace(UINT32_MAX,policy.groups.begin()->second);
        rejects([&]{validate_adaptive_shuffle_read_policy(execution.query,foreign);});
        auto missing=policy;missing.groups.clear();
        rejects([&]{validate_adaptive_shuffle_read_policy(execution.query,missing);});
    }
    // The attachment owns only values, not a live SQLConf or a planning callback.
    conf->set_conf_string("spark.sql.adaptive.enabled",scenario.sql_enabled?"false":"true");
    check(execution.query.adaptive->shuffle_read_policy->enabled==scenario.sql_enabled,"AQE policy retained mutable SQLConf");
    auto source_owner=root;
    for(;;) {
        if(const auto narrow=cast<NativeNarrowPlanningRDD>(source_owner))source_owner=narrow->parent();
        else if(const auto aggregate=cast<NativeAggregatePlanningRDD>(source_owner))source_owner=aggregate->parent();
        else if(const auto shuffle=cast<NativeShuffledPlanningRDD>(source_owner))source_owner=shuffle->parent();
        else break;
    }
    const auto source_rdd=cast<NativeDataSourcePlanningRDD>(source_owner);
    check(source_rdd && source_rdd->get_num_partitions()==3,"native AQE lost its actual fixed source owner");
    auto observed=std::make_shared<Observation>();
    check(bool(execution.query.native_job),"native AQE artifact omitted source Job compilation");
    auto native_job=std::make_shared<NativeJobCompilation>(*execution.query.native_job);
    native_job->registered=[observed](const std::shared_ptr<const scheduler::ActiveJob> &job) {
        check(job && job->num_finished==0 && job->finished==std::vector<bool>(job->num_partitions,false) &&
            job->final_stage->native_round(),"native source Job was registered after result publication");
        observed->jobs.push_back(job);observed->job_receipts.emplace_back();
        observed->registered_rounds.push_back(*job->final_stage->native_round());
    };
    native_job->make_listener=[observed] {
        return std::make_shared<SourceJobListener>(observed,observed->jobs.size());
    };
    execution.query.native_job=std::move(native_job);
    if(execution.query.adaptive->materialization_observer) {
        auto adaptive=std::make_shared<AdaptivePhysicalPlan>(*execution.query.adaptive);
        const auto factory=adaptive->materialization_observer;
        adaptive->materialization_observer=[factory,observed](std::shared_ptr<const ExecutionPlanSnapshot> definition,
                std::shared_ptr<const AdaptiveControllerContext> controller) {
            if (controller) observed->controllers.emplace_back(controller);
            auto next=factory(definition, std::move(controller));
            return std::make_unique<RecordingObserver>(std::move(next),observed,std::move(definition));
        };
        execution.query.adaptive=std::move(adaptive);
    }
    if (result_factory) {
        auto preparation = std::move(execution.query.preparation);
        auto unrelated = std::make_shared<int>(1);
        std::weak_ptr<int> preparation_lifetime = unrelated;
        execution.query.preparation = [unrelated]() -> std::unique_ptr<ExecutionPreparation> {
            throw std::logic_error("Result factory must not invoke unrelated execution preparation");
        };
        auto validation = execution.query.validation;
        auto alias_owner = std::make_shared<int>(2);
        std::weak_ptr<int> validation_alias_lifetime = alias_owner;
        execution.query.validation = std::shared_ptr<const ExecutionPlanValidation>(alias_owner, validation.get());
        *result_factory = make_native_result_action_factory(access, execution, view, session,
            PlanningRequestContext::capture(context, conf));
        execution.query.preparation = std::move(preparation);
        execution.query.validation = std::move(validation);
        unrelated.reset();
        alias_owner.reset();
        check(preparation_lifetime.expired(), "Result factory retained an unrelated compilation attachment");
        check(validation_alias_lifetime.expired(), "Result factory retained the caller alias instead of the lowering proof owner");
        auto foreign = execution; foreign.result_plan = {};
        rejects([&] { (void)make_native_result_action_factory(access, foreign, view, session,
            PlanningRequestContext::capture(context, conf)); });
        auto foreign_job = execution;
        auto job = std::make_shared<NativeJobCompilation>(*execution.query.native_job);
        job->definition.reset(); foreign_job.query.native_job = std::move(job);
        rejects([&] { (void)make_native_result_action_factory(access, foreign_job, view, session,
            PlanningRequestContext::capture(context, conf)); });
    }
    if (result_stage) {
        *result_stage = NativeResultStageExecution::create(access, 0, execution, view, session,
            PlanningRequestContext::capture(context, conf));
        auto foreign_artifact = execution;
        foreign_artifact.result_plan = {};
        rejects([&] { (void)NativeResultStageExecution::create(access, 0, foreign_artifact, view, session,
            PlanningRequestContext::capture(context, conf)); });
        auto foreign_job = execution;
        auto job = std::make_shared<NativeJobCompilation>(*execution.query.native_job);
        job->definition.reset(); foreign_job.query.native_job = std::move(job);
        rejects([&] { (void)NativeResultStageExecution::create(access, 0, foreign_job, view, session,
            PlanningRequestContext::capture(context, conf)); });
    }
    return {std::move(execution),runtime,scenario,std::move(observed)};
}
using test::FileBackedShuffleFixture;
void generation_recovery(const Directory &directory) {
    // The original matrix's two Workers have already been destroyed. Reuse
    // its immutable fixture files without increasing concurrent Worker count.
    DuckDBExecutor oracle((directory.path/"generation-oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    auto built=compile(fixed,{});
    const auto observed=built.observed;
    const auto &groups=built.execution.query.adaptive->shuffle_read_policy->groups;
    check(groups.size()==1 && groups.begin()->second.size()==1,"generation fixture lacks eligible read domain");
    const auto exchange_id=groups.begin()->second.front().inputs.front().exchange;
    std::optional<std::pair<uint32_t,uint32_t>> producer;
    for(const auto &stage:built.execution.query.stages)for(const auto &exchange:stage.exchanges)
        if(exchange.id==exchange_id) {
            check(!producer,"generation fixture has ambiguous producer");producer=std::make_pair(stage.id,exchange.port);
        }
    check(producer.has_value(),"generation fixture lost actual lowered Exchange owner");
    observed->generation_probe=producer;
    const auto first_root=directory.path/"generation-worker-a",second_root=directory.path/"generation-worker-b";
    FileBackedShuffleFixture file_outputs;
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",first_root);
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",second_root);
    file_outputs.restore();first.start();second.start();
    const std::vector<std::pair<fs::path,std::string>> workers{{first_root,first.incarnation()},
        {second_root,second.incarnation()}};
    std::optional<TaskIdentity> removed_producer;
    size_t views_before_loss=0;
    SchedulingHooks hooks;
    hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &consumer) {
        if(consumer.stage_id==built.execution.query.result_stage && consumer.attempt_id==0 && !removed_producer) {
            check(observed->completed_generations.size()==1 && observed->views>0,
                "loss preceded real completion or first coalesce numeric consumption");
            const auto &selected=observed->completed_generations.front().source;
            check(selected->statistics.query_id==consumer.query_id,"loss selected another query's output");
            for(const auto &manifest:selected->blocks.producers) {
                for(const auto &file:manifest->outputs) {
                    if(file.port!=producer->second || !file.rows || !file.bytes)continue;
                    const auto &id=manifest->identity;
                    check(id.stage_id==producer->first && id.attempt_id==0,"loss selected an unexpected map Attempt");
                    const auto key=remote_task_key(id);
                    for(const auto &worker:workers) {
                        const auto path=worker.first/ "tmp" / ("session-" +worker.second)/"tasks"/key/"output"/
                            output_file_name(file.port,file.partition);
                        if(fs::is_regular_file(path)) {
                            check(fs::remove(path),"cannot remove exact selected native AQE Shuffle block");
                            removed_producer=id;break;
                        }
                    }
                    if(removed_producer)break;
                }
                if(removed_producer)break;
            }
            check(removed_producer.has_value(),"loss did not remove exactly one nonempty selected block");
            views_before_loss=observed->views;
        }
        return true;
    };
    {
    test::RegisteredCoordinator coordinator(directory.path/"generation-recovery",
        {first.endpoint(),second.endpoint()},{},hooks);
    const auto result=coordinator.execute(built.execution.query);
    source_job_completed(*observed,coordinator.attempts(),1);
    check(observed->jobs.size()==1 && observed->registered_rounds.size()==1 &&
        observed->jobs.front()->final_stage->native_round() &&
        *observed->jobs.front()->final_stage->native_round()>observed->registered_rounds.front(),
        "FetchFailed recovery replaced source Job or failed to observe the new master round");
    const auto expected="SELECT key,count(value),count(*) FROM "+source+" GROUP BY key";
    const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
    check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
        "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows==0,
        "native AQE recovered generation changed complete NULL/duplicate result bag");
    bool fetched=false,repaired=false,reduced=false;
    for(const auto &attempt:coordinator.attempts()) {
        fetched|=attempt.identity.stage_id==built.execution.query.result_stage && attempt.identity.attempt_id==0 &&
            attempt.state=="fetch_failed" && attempt.failure && attempt.failure->category==TaskFailureCategory::Fetch;
        repaired|=removed_producer && attempt.identity.query_id==removed_producer->query_id &&
            attempt.identity.stage_id==removed_producer->stage_id && attempt.identity.task_id==removed_producer->task_id &&
            attempt.identity.attempt_id==1 && attempt.state=="selected";
        reduced|=attempt.identity.stage_id==built.execution.query.result_stage && attempt.identity.attempt_id==1 && attempt.state=="selected";
    }
    check(removed_producer && fetched && repaired && reduced,"native AQE loss did not cross real FetchFailed/map/reducer recovery");
    check(std::find(observed->invalidated_producers.begin(),observed->invalidated_producers.end(),*removed_producer)!=
        observed->invalidated_producers.end(),"real DAG did not notify the selected map invalidation");
    check(observed->completed_generations.size()==2 && observed->views==views_before_loss &&
        observed->created==1 && observed->closed==1,
        "generation recovery added a second coalesce turn or failed to close its execution observer");
    const auto &before=observed->completed_generations.front(),&after=observed->completed_generations.back();
    const auto replacement=std::find_if(after.source->statistics.selected.begin(),after.source->statistics.selected.end(),
        [&](const auto &id){return id.stage_id==removed_producer->stage_id && id.task_id==removed_producer->task_id;});
    check(after.source->generation>before.source->generation && after.bucket_bytes!=before.bucket_bytes &&
        replacement!=after.source->statistics.selected.end() && replacement->attempt_id==1,
        "fresh MapStats did not describe the actual repaired selected generation");
    const auto original=std::find_if(built.execution.query.stages.begin(),built.execution.query.stages.end(),
        [&](const auto &stage){return stage.id==built.execution.query.result_stage;});
    check(original!=built.execution.query.stages.end() && original->tasks.size()==4,
        "recovery mutated original replayable reducer definition");
    std::cout<<"NATIVE_AQE_GENERATION_RECOVERY fetch_failed=1 map_attempt=1 reducer_attempt=1 generations="
        <<before.source->generation<<"->"<<after.source->generation<<" numeric_turns="<<observed->views<<'\n';
    }
    std::weak_ptr<const scheduler::ActiveJob> released_job=observed->jobs.front();
    observed->jobs.clear();
    check(released_job.expired(),"recovery source Job remained in an ownership cycle after test root release");

}
#include "native_job_final_recovery.hpp"

// This fixture admits only the exact already-lowered no-Shuffle PP. It does
// not supply fake candidate lowering or qualify production preprocessing.
class ResultDriverServices final : public NativeAdaptivePlanServices {
    using GCArgs=cppgc::Member<const e::SparkPlan>; friend struct c::NodeFactory<ResultDriverServices>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::SparkPlan::Ptr plan) { return access.member(plan); }
public:
    ResultDriverServices(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : NativeAdaptivePlanServices(access),plan_(args) {}
    Rules preprocessing_rules(e::adaptive::AdaptiveExecutionContext::Ptr) const override { throw std::logic_error("fixture has no replanning preprocessing"); }
    e::SparkPlan::Ptr post_stage_creation(e::SparkPlan::Ptr plan,bool columnar) const override {
        check(!columnar && plan==e::CurrentAccess::get().local(plan_),"driver fixture accepts only its exact prepared native source plan"); return plan;
    }
    BroadcastRuntime broadcast_runtime(Borrow<e::exchange::BroadcastExchangeLike>) const override { throw std::logic_error("fixture has no broadcast"); }
    void register_non_shuffle_submission(e::adaptive::StageMaterializationSubmission::Ptr) const override { throw std::logic_error("Result must be registered by its actual driver"); }
    void Trace(cppgc::Visitor *v) const override { NativeAdaptivePlanServices::Trace(v);v->Trace(plan_); }
private:
    cppgc::Member<const e::SparkPlan> plan_;
};
struct ResultDriverFacts {
    size_t adapters=0, validated=0, closed=0, jobs=0;
    std::string expected_parent;
    bool trace_matches = true;
    void observe_trace() {
        trace_matches &= current_rpc_trace_parent() == expected_parent &&
            bool(lemo_query_trace_enabled()) == !expected_parent.empty();
    }
    bool reject_result=false, source_final=false, fail_close=false;
    std::exception_ptr error;
    e::PlanningObjectIdentity previous_context;
};
class ResultDriverRevision final : public NativeAdaptiveRevisionDriver {
public:
    ResultDriverRevision(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr plan,
            NativeRDDExecution execution,std::shared_ptr<ResultDriverFacts> facts)
        : plan_(access.export_root(plan)),execution_(std::move(execution)),facts_(std::move(facts)) {
        check(!access.matches_identity(facts_->previous_context,plan->context()),"factory replay must have a fresh query context");
        facts_->observe_trace();
        facts_->previous_context=access.identity_key(plan->context());++facts_->adapters;
    }
    std::unique_ptr<SourceAdaptiveRevision> prepare(e::PlanningOwnerAccess &,NativeAdaptiveSparkPlanExec::NativePtr,
            std::shared_ptr<const ExecutionPlanSnapshot>,uint32_t,uint32_t) override { throw std::logic_error("fixture has no source candidate lowering"); }
    void finish(e::PlanningOwnerAccess &,NativeAdaptiveSparkPlanExec::NativePtr,std::shared_ptr<const ExecutionPlanSnapshot>,
            std::shared_ptr<const ExecutionPlanSnapshot>,bool) override { throw std::logic_error("fixture has no source candidate outcome"); }
    void validate_result_plan(e::PlanningOwnerAccess &access,e::SparkPlan::Ptr plan) override {
        ++facts_->validated;
        facts_->observe_trace();
        if(facts_->reject_result)throw std::runtime_error("actual Result plan admission rejected");
        check(execution_.result_plan.matches(access,plan,execution_.query),"source Result must retain its real lowering identity");
    }
    void close(std::exception_ptr error) override {
        auto access=e::CurrentAccess::get();auto plan=access.borrow(plan_);
        check(NativeReadSession::active_session()==access.cast<const NativeReadSession>(plan->context()->session()) &&
            util::ThreadContext::is_bound(),"terminal cleanup must retain the actual Session and captured request on success and failure");
        ++facts_->closed;facts_->error=error;facts_->source_final=plan->is_final_plan();
        facts_->observe_trace();
        if(facts_->fail_close)throw std::runtime_error("fixture terminal cleanup failed");
    }
private:
    e::PlanningRoot<const NativeAdaptiveSparkPlanExec> plan_;
    const NativeRDDExecution execution_;
    const std::shared_ptr<ResultDriverFacts> facts_;
};
// Metadata-only lifecycle fixture. Uses actual source controller, native reader,
// authentication and admission; it does not claim Worker payload execution.
class RecoveryMetadataOwner final : public AdaptiveMaterializationObserver {
public:
    explicit RecoveryMetadataOwner(std::shared_ptr<std::vector<TaskIdentity>> invalidations = {})
        : invalidations_(std::move(invalidations)) {}
    bool source_controls_replanning() const noexcept override { return true; }
    void completed(uint32_t,std::shared_ptr<const Materialization>) override {}
    void invalidated(const TaskIdentity &identity,const std::string &) override {
        if(invalidations_)invalidations_->push_back(identity);
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(std::shared_ptr<const Materialization>,uint32_t) override {
        throw std::logic_error("metadata fixture must not issue an alternative statistics view");
    }
    void close(std::exception_ptr) override {}
private:
    std::shared_ptr<std::vector<TaskIdentity>> invalidations_;
};
// A real Session extension injects a fresh Exchange or a genuine rule failure
// after source Stages exist. Initial preparation remains untouched.
// Adapter contract fixture: provide two legal complete reducer layouts via
// the existing stage optimizer extension, independent of size-policy choice.
class DistinctSharedReadRule final : public c::Rule<e::SparkPlan> {
    struct GCArgs {};
    friend struct c::NodeFactory<DistinctSharedReadRule>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DistinctSharedReadRule(e::PlanningOwnerAccess &access,GCArgs &&) noexcept
        : Rule(access,std::string("native.fixture.distinctSharedRead"),true) {}
    Ptr apply(const Ptr &plan) const override {
        auto access=e::CurrentAccess::get();
        if (!plan->exists([&](const Ptr &node) { return bool(access.cast<const e::FilterExec>(node)); })) return plan;
        size_t reads=0;
        plan->foreach([&](const Ptr &node) { reads+=bool(access.cast<const e::adaptive::AQEShuffleReadExec>(node)); });
        if (reads!=1) return plan;
        return plan->transform_down([&](const Ptr &node)->std::optional<Ptr> {
            auto read=access.cast<const e::adaptive::AQEShuffleReadExec>(node);
            auto stage=read?access.cast<const e::adaptive::ShuffleQueryStageExec>(read->child()):e::PlanningBorrow<const e::adaptive::ShuffleQueryStageExec>{};
            if (!stage || stage->shuffle()->output_partitioning()->num_partitions()!=4) return {};
            const auto stats=stage->map_stats();
            check(stats && stats->bytes_by_partition_id().size()==4,"distinct layout needs actual four-bucket statistics");
            const auto &bytes=stats->bytes_by_partition_id();
            e::PartitionSpecs specs{std::make_shared<const e::CoalescedPartitionSpec>(0,2,bytes[0]+bytes[1]),
                std::make_shared<const e::CoalescedPartitionSpec>(2,4,bytes[2]+bytes[3])};
            return make<e::adaptive::AQEShuffleReadExec>(stage,std::move(specs));
        });
    }
};
class ReplanBoundaryRule final : public c::Rule<e::SparkPlan> {
    struct GCArgs {};
    friend struct c::NodeFactory<ReplanBoundaryRule>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    ReplanBoundaryRule(e::PlanningOwnerAccess &access,GCArgs &&) noexcept
        : Rule(access,std::string("native.fixture.replanBoundary"),true) {}
    void mode(int value) const { mode_=value; rewrites_=0; }
    size_t rewrites() const { return rewrites_; }
    Ptr apply(const Ptr &plan) const override {
        auto access=e::CurrentAccess::get();
        if(mode_==4 && !rewrites_)return lemo::test::rewrite_aqe_hash_cuts(plan,rewrites_);
        if(mode_==1 && plan->exists([&](const Ptr &node) { return bool(access.cast<const e::EmptyRelationExec>(node)); }))
            ++rewrites_;
        if(mode_<2) return plan;
        return plan->transform_down([&](const Ptr &node)->std::optional<Ptr> {
            auto stage=access.cast<const e::adaptive::ShuffleQueryStageExec>(node);
            if(!stage) return {};
            ++rewrites_;
            if(mode_==3) throw std::runtime_error("fixture replan rule failure");
            auto fresh=stage->plan()->make_copy(stage->plan()->children().to_vector());
            check(fresh!=stage->plan() && fresh->fast_equals(*stage->plan()),
                "replan fixture must create a structurally equal Exchange with a new identity");
            return fresh;
        });
    }
private:
    mutable int mode_=0;
    mutable size_t rewrites_=0;
};
// Metadata-only source queue with a fixture-owned Result handler.
// No Worker payload execution is claimed by this service.
class ChainMetadataServices final : public NativeAdaptivePlanServices {
    using GCArgs=std::tuple<cppgc::Member<const NativeAdaptivePlanServices>>;
    friend struct c::NodeFactory<ChainMetadataServices>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,NativeAdaptivePlanServices::Ptr actual) { return {access.member(actual)}; }
public:
    ChainMetadataServices(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : NativeAdaptivePlanServices(access),fields_(std::move(args)) {}
    Rules preprocessing_rules(e::adaptive::AdaptiveExecutionContext::Ptr context) const override { return actual()->preprocessing_rules(context); }
    e::SparkPlan::Ptr post_stage_creation(e::SparkPlan::Ptr plan,bool columnar) const override { return actual()->post_stage_creation(plan,columnar); }
    BroadcastRuntime broadcast_runtime(Borrow<e::exchange::BroadcastExchangeLike> exchange) const override { return actual()->broadcast_runtime(exchange); }
    void register_non_shuffle_submission(e::adaptive::StageMaterializationSubmission::Ptr record) const override {
        // This fixture's supplied handler owns the actual Result signal.
        check(bool(e::CurrentAccess::get().cast<const e::adaptive::ResultQueryStageExec>(record->stage())),
            "chain metadata service may only accept its supplied Result handler");
    }
    void Trace(cppgc::Visitor *visitor) const override { NativeAdaptivePlanServices::Trace(visitor);fields_.Trace(visitor); }
private:
    NativeAdaptivePlanServices::Ptr actual() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    c::PlanningFields<cppgc::Member<const NativeAdaptivePlanServices>> fields_;
};
void source_recovery_boundaries(e::PlanningOwnerAccess &access,const NativeRDDExecution &lowered,
        e::QueryExecution::Ptr qe,bool cancel,Borrow<ReplanBoundaryRule> probe={},int rewrite=0) {
    namespace aq=e::adaptive;
    const auto session_scope = qe->session()->activate_query();
    check(bool(session_scope), "source recovery fixture requires its actual metrics session");
    auto definition=CompiledQuery(lowered.query).bind_execution(cancel?"source-meta-cancel":"source-meta-repair").plan;
    auto services=make<ChainMetadataServices>(make_native_row_adaptive_plan_services(access,qe));
    auto context=make<aq::AdaptiveExecutionContext>(qe->session(),qe);
    auto ids=NativeAQEControllerContext::create(access,lowered.query.validation);
    auto controller=make_native_adaptive_spark_plan(access,lowered,qe->to_rdd()->region(),context,definition,*ids,{},services,qe->to_rdd());
    if(probe) probe->mode(rewrite);
    auto driver=make_native_coalesced_revision_driver_factory()(access,controller,definition);
    controller->enable_result_admission();
    c::PlanningFailure::Ptr closed;
    try { throw std::runtime_error("metadata Result fixture closed"); } catch(...) { closed=c::PlanningFailure::capture_current(access); }
    auto signal=aq::NativeMaterializationSignal::create();
    auto outcome=aq::MaterializationOutcome::from_signal(access,signal,closed);
    auto producer=aq::MaterializationProducerGuard::create(access,outcome);
    using Capture=std::tuple<aq::MaterializationOutcome::Ptr>;
    auto handler=aq::ResultQueryStageExec::Handler::make(access,Capture{outcome},
        +[](e::PlanningOwnerAccess &,const Capture &capture,e::SparkPlan::Ptr) { return aq::MaterializationFuture(std::get<0>(capture)); });
    auto begun=controller->begin_final_plan_update(handler);
    check(begun.submissions.size()==1,"recovery fixture must begin with one actual source Shuffle submission");
    auto original_stage=access.cast<const aq::ShuffleQueryStageExec>(begun.submissions[0]->stage());
    auto binding=controller->registry()->binding_for(original_stage->shuffle());
    const auto selected=[&](uint64_t generation,uint32_t attempt) {
        auto value=std::make_shared<Materialization>();value->generation=generation;
        std::vector<ResultManifest> manifests;
        for(const auto &stage:definition->plan().stages)if(stage.id==binding.producer_stage)for(const auto &task:stage.tasks) {
            ResultManifest manifest{{definition->query(),stage.id,task.id,task.id==stage.tasks.front().id?attempt:0},{}};
            for(uint32_t bucket=0;bucket<binding.buckets;++bucket)
                manifest.outputs.push_back({bucket,"/tmp/source-recovery-metadata-"+std::to_string(task.id)+"-"+std::to_string(bucket),rewrite==1?0U:1U,rewrite==1?0U:10U,binding.output_port});
            value->blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));manifests.push_back(std::move(manifest));
        }
        value->statistics=summarize_stage(definition->plan(),definition->query(),definition->sha256(),binding.producer_stage,manifests);
        return std::shared_ptr<const Materialization>(std::move(value));
    };
    auto invalidations=std::make_shared<std::vector<TaskIdentity>>();
    auto factory=make_native_source_shuffle_query_stage_observer(access,controller->registry(),
        [invalidations](auto,auto) { return std::make_unique<RecoveryMetadataOwner>(invalidations); });
    auto observer=factory(definition,{});
    auto first=selected(1,0);observer->completed(binding.producer_stage,first);driver->completed(binding.producer_stage,first);
    if (!cancel && !rewrite) {
        auto observed=make<e::CollectMetricsExec>("replan-observation",e::CollectMetricsExec::Metrics{
            make<c::Alias>(make<c::Literal>(duckdb::Value::BIGINT(1)),"constant")},original_stage);
        bool rejected = false;
        try {
            (void)NativeSourceReplanCompilation::compile(access, qe->session(), controller->registry(), definition,
                observed, physical::PlanIdentity{physical::PlanId(991), 0}, physical::SessionId(992));
        } catch (const std::invalid_argument &error) {
            rejected = std::string(error.what()).find("native aggregate public result needs an unimplemented Result owner native-value decode")
                != std::string::npos;
        }
        check(rejected && observed->accumulator()->is_zero(),
            "provisional metrics over private aggregate states must fail without publishing observations");
    }
    if(rewrite) {
        const auto count=ids->ids(access,*definition)->current_id();
        if(rewrite==3) {
            bool failed=false;
            try { (void)controller->advance_final_plan_update(); }
            catch(const std::runtime_error &error) { failed=std::string(error.what())=="fixture replan rule failure"; }
            check(failed && ids->ids(access,*definition)->current_id()==count,
                "real replan failures must propagate before new Stage allocation");
            auto failure=std::make_exception_ptr(std::runtime_error("fixture replan rule failure"));
            observer->close(failure);driver->close(failure);probe->mode(0);return;
        }
        check(controller->advance_final_plan_update().submissions.empty() && controller->provisional_result_plan() &&
            ids->ids(access,*definition)->current_id()==count,
            "unsupported replan must keep its source Stage without allocating or submitting another Stage");
        check(probe && probe->rewrites()>0,
            "replan fixture must observe the actual empty physical candidate or inject a fresh Exchange");
        check(controller->conservative_result_plan()->exists([&](const auto &node) { return node==original_stage; }),
            "empty computation and fresh Exchange rewrites must preserve the exact original source Stage");
        driver->set_replanning_enabled(false);
        check(!driver->prepare(access,controller,definition,definition->plan().result_stage,1),
            "disabled optional revision must use conservative Result admission");
        auto receipt=driver->take_result_admission();check(receipt && !*receipt,"conservative admission needs its rejected receipt");
        auto submitted=controller->resolve_result_admission(false,driver->result_fallback(access));
        check(submitted.submissions.size()==1,"rejected replan must submit exactly one conservative Result");
        driver->validate_result_plan(access,submitted.submissions[0]->stage()->plan());
        auto value=aq::NativeMaterializationResult::from(c::qualify_native(aq::NativeMaterializationMapStats::create(binding.shuffle_id,{0})));
        producer.success(value);submitted.submissions[0]->deliver_ready();
        check(controller->advance_final_plan_update().result && controller->is_final_plan(),
            "conservative Result must finish through the original source action queue");
        observer->close({});driver->close({});if(probe)probe->mode(0);return;
    }
    check(controller->advance_final_plan_update().submissions.empty() && controller->provisional_result_plan(),
        "provisional source PP must not submit its Result handler");
    auto proposal=driver->prepare(access,controller,definition,definition->plan().result_stage,1);
    check(bool(proposal),"metadata fixture must have an actual source coalesced candidate");
    Borrow<aq::AQEShuffleReadExec> read;
    controller->provisional_result_plan()->foreach([&](const auto &node) {
        if(auto actual=access.cast<const aq::AQEShuffleReadExec>(node))read=actual;
    });
    auto old_core=access.cast<const NativeAQEShuffleReadPlanningRDD>(read->execute())->read_core();
    {
        const auto stage = access.cast<const aq::ShuffleQueryStageExec>(read->child());
        const auto original = access.cast<const NativeShuffledPlanningRDD>(stage->read_source());
        const auto view = make<NativeShuffledPlanningRDD>(read, original);
        check(view->dependency() == original->dependency() && view->parent() == original->parent() &&
            view->handle() == original->handle() && view->actual_exchange() == original->actual_exchange() &&
            view->get_num_partitions() == int32_t(read->partition_specs().size()),
            "lowerable AQE read must retain the actual writer/dependency and source-selected partition domain");
        const auto &revised = proposal->decision.snapshot->plan();
        const auto consumer = std::find_if(revised.stages.begin(), revised.stages.end(), [&](const auto &value) {
            return value.id == revised.result_stage;
        });
        check(consumer != revised.stages.end() && consumer->tasks.size() == read->partition_specs().size(),
            "AQE reducer intervals must lower without expanding back to the original bucket count");
    }
    observer->invalidated(first->statistics.selected.front(),"fixture pre-Result generation loss");
    driver->invalidated(first->statistics.selected.front());
    observer->invalidated(first->statistics.selected.front(),"duplicate current loss");
    check(invalidations->size()==1,"duplicate invalidation must not notify source recovery twice");
    auto renewed=controller->recover_invalidated_shuffles();
    check(renewed.submissions.size()==1 && !controller->provisional_result_plan() && !driver->take_result_admission(),
        "pre-Result loss must withdraw the pending candidate and rebuild only its Shuffle Stage");
    rejects([&] { old_core->assert_current(); });
    rejects([&] { driver->finish(access,controller,definition,proposal->decision.snapshot,true); });
    AdaptivePlanState admission(definition);
    std::shared_ptr<const Materialization> current;
    const AdaptivePlanState::CurrentMaterialization lookup=[&](uint32_t stage) {
        return stage==binding.producer_stage?current:std::shared_ptr<const Materialization>{};
    };
    rejects([&] { (void)admission.prepare_source_revision(*proposal,lookup,[](const auto &) { return true; }); });
    observer->completed(binding.producer_stage,first); // Late old generation cannot settle the new Future.
    auto fresh=selected(2,1);observer->completed(binding.producer_stage,fresh);driver->completed(binding.producer_stage,fresh);
    check(controller->advance_final_plan_update().submissions.empty(),"renewed source plan must still await admission");
    auto next=driver->prepare(access,controller,definition,definition->plan().result_stage,1);
    check(next && next->sources[0]==fresh,"renewed candidate must use the replacement selected snapshot");
    auto unrelated=fresh->statistics.selected.front();unrelated.attempt_id+=10;
    observer->invalidated(first->statistics.selected.front(),"late old generation before admission");
    observer->invalidated(unrelated,"unselected attempt before admission");
    driver->invalidated(first->statistics.selected.front());driver->invalidated(unrelated);
    check(invalidations->size()==1 && !driver->take_result_admission(),
        "old or unselected attempts must preserve the pending candidate without manufacturing a receipt");
    auto current_statistics=observer->shuffle_statistics(fresh,binding.output_port);
    check(current_statistics && current_statistics->source==fresh,
        "late invalidations must retain the current selected statistics witness");
    auto foreign=unrelated;foreign.query_id="foreign-recovery-query";
    rejects([&] { observer->invalidated(foreign,"foreign query invalidation"); });
    rejects([&] { driver->invalidated(foreign); });
    current=fresh;
    auto prepared=admission.prepare_source_revision(*next,lookup,[](const auto &) { return true; });
    check(bool(prepared),"fresh metadata candidate must pass the existing admission owner");
    admission.commit_revision(std::move(*prepared),[](const auto &) {},lookup);
    check(admission.validated_plan().snapshot()==next->decision.snapshot,"fresh candidate must be installed before its source receipt");
    driver->finish(access,controller,definition,next->decision.snapshot,true);
    observer->invalidated(first->statistics.selected.front(),"late old generation after installation");
    driver->invalidated(first->statistics.selected.front());
    check(invalidations->size()==1,"late old invalidation must not escape the registry after installation");
    auto receipt=driver->take_result_admission();check(receipt && *receipt,"renewed candidate lost its installed receipt");
    auto submitted=controller->resolve_result_admission(*receipt,driver->result_fallback(access));
    check(submitted.submissions.size()==1,"admitted source Result must have exactly one submission");
    auto result=submitted.submissions[0];driver->validate_result_plan(access,result->stage()->plan());
    check(driver->result_submitted(access,controller,result),"ordinary source read domain must opt into native recovery");
    controller->handoff_result_read_recovery(result);
    const auto count=ids->ids(access,*definition)->current_id();
    observer->invalidated(fresh->statistics.selected.front(),"fixture in-flight Result generation loss");
    observer->invalidated(fresh->statistics.selected.front(),"duplicate in-flight loss");
    check(invalidations->size()==2,"current Result read loss must notify once while duplicate loss stays inert");
    driver->invalidated(fresh->statistics.selected.front());controller->invalidate_result_reads();
    auto replacement=selected(3,2);observer->completed(binding.producer_stage,replacement);driver->completed(binding.producer_stage,replacement);
    observer->completed(binding.producer_stage,fresh); // A late previous completion cannot republish.
    auto progress=controller->advance_final_plan_update();
    check(progress.submissions.empty() && !progress.result && controller->executed_plan()==result->stage() &&
        ids->ids(access,*definition)->current_id()==count && !result->future().ready(),
        "native replacement must not allocate a source Stage/Result or settle the running handler");
    rejects([&] { observer->completed(binding.producer_stage,std::make_shared<const Materialization>(*replacement)); });
    rejects([&] { (void)observer->shuffle_statistics(replacement,binding.output_port); });
    rejects([&] { (void)controller->registry()->runtime_for(original_stage->shuffle()); });
    if(cancel) {
        auto failure=std::make_exception_ptr(Cancelled());
        producer.failure(c::PlanningFailure::export_handle(access,capture_native_materialization_failure(access,failure)));
        result->deliver_ready();bool cancelled=false;
        try { (void)controller->advance_final_plan_update(); } catch(const Cancelled &) { cancelled=true; }
        check(cancelled && !controller->is_final_plan(),"recovery cancellation must settle the same source Result with its original Cancelled type");
        observer->close(failure);driver->close(failure);
        observer->invalidated(replacement->statistics.selected.front(),"late invalidation after cancellation close");
        check(invalidations->size()==2,"closed cancelled owner must not receive another recovery notification");
    } else {
        auto value=aq::NativeMaterializationResult::from(c::qualify_native(aq::NativeMaterializationMapStats::create(binding.shuffle_id,{1})));
        producer.success(value);result->deliver_ready();auto final=controller->advance_final_plan_update();
        check(final.result && final.result->same_instance(value) && controller->is_final_plan(),"only the existing handler payload may finish source recovery");
        observer->close({});driver->close({});
    }
}

e::PartitionSpecs full_source_shuffle_spec(Borrow<e::adaptive::ShuffleQueryStageExec> stage) {
    // A coalesced source read carries its actual published byte count, as in
    // Spark AQEShuffleReadExec.partitionDataSizes, even in metadata fixtures.
    const auto stats=stage->map_stats();
    const auto &bytes=stats->bytes_by_partition_id();
    return {std::make_shared<const e::CoalescedPartitionSpec>(0,int32_t(bytes.size()),
        std::accumulate(bytes.begin(),bytes.end(),int64_t{0}))};
}
void source_chained_hash_boundaries(e::PlanningOwnerAccess &access,const NativeRDDExecution &lowered,
        e::QueryExecution::Ptr qe,int scenario) {
    namespace aq=e::adaptive;
    auto session_scope = qe->session()->activate_query();
    check(bool(session_scope), "chained Hash fixture requires its actual metrics session");
    check(lowered.query.stages.size()==3,"chained Hash fixture needs two actual EP Shuffle cuts");
    auto definition=CompiledQuery(lowered.query).bind_execution("source-chain-"+std::to_string(scenario)).plan;
    auto ids=NativeAQEControllerContext::create(access,lowered.query.validation);
    auto controller=make_native_adaptive_spark_plan(access,lowered,qe->to_rdd()->region(),
        make<aq::AdaptiveExecutionContext>(qe->session(),qe),definition,*ids,{},
        make<ChainMetadataServices>(make_native_row_adaptive_plan_services(access,qe)),qe->to_rdd());
    auto gate=(scenario>=9?make_native_coalesced_revision_driver_factory():make_native_conservative_revision_driver_factory())(access,controller,definition);
    controller->enable_result_admission();
    c::PlanningFailure::Ptr closed;
    try { throw std::runtime_error("chain Result fixture closed"); } catch(...) { closed=c::PlanningFailure::capture_current(access); }
    auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),closed);
    auto producer=aq::MaterializationProducerGuard::create(access,outcome);
    using Capture=std::tuple<aq::MaterializationOutcome::Ptr>;
    auto handler=aq::ResultQueryStageExec::Handler::make(access,Capture{outcome},
        +[](e::PlanningOwnerAccess &,const Capture &capture,e::SparkPlan::Ptr) { return aq::MaterializationFuture(std::get<0>(capture)); });
    auto begun=controller->begin_final_plan_update(handler);
    check(begun.submissions.size()==1,"source must submit only the innermost Hash before its parent is ready");
    auto inner=access.cast<const aq::ShuffleQueryStageExec>(begun.submissions[0]->stage());
    const auto inner_binding=controller->registry()->binding_for(inner->shuffle());
    rejects([&] { (void)make_native_adaptive_spark_plan(access,lowered,qe->to_rdd()->region(),
        make<aq::AdaptiveExecutionContext>(qe->session(),qe),definition,*ids,{inner_binding},
        make_native_row_adaptive_plan_services(access,qe),qe->to_rdd()); });
    const auto selected=[&](const NativeShuffleQueryStageBinding &binding,uint64_t generation) {
        auto value=std::make_shared<Materialization>();value->generation=generation;
        std::vector<ResultManifest> manifests;
        for(const auto &stage:definition->plan().stages)if(stage.id==binding.producer_stage)for(const auto &task:stage.tasks) {
            ResultManifest manifest{{definition->query(),stage.id,task.id,task.id==stage.tasks.front().id?uint32_t(generation-1):0},{}};
            for(uint32_t bucket=0;bucket<binding.buckets;++bucket)
                manifest.outputs.push_back({bucket,"/tmp/source-chain-metadata-"+std::to_string(stage.id)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),1,10,binding.output_port});
            value->blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));manifests.push_back(std::move(manifest));
        }
        value->statistics=summarize_stage(definition->plan(),definition->query(),definition->sha256(),binding.producer_stage,manifests);
        return std::shared_ptr<const Materialization>(std::move(value));
    };
    auto factory=make_native_source_shuffle_query_stage_observer(access,controller->registry(),
        [](auto,auto) { return std::make_unique<RecoveryMetadataOwner>(); });
    auto observer=factory(definition,{});
    auto first=selected(inner_binding,1);observer->completed(inner_binding.producer_stage,first);
    check(!inner->is_materialized(),"native completion may only enqueue the inner Stage publication");
    if(scenario==0) {
        observer->invalidated(first->statistics.selected.front(),"visible inner loss");
        auto renewed=controller->recover_invalidated_shuffles();
        check(renewed.submissions.size()==1,"visible inner loss must rebuild only its source Stage");
        inner=access.cast<const aq::ShuffleQueryStageExec>(renewed.submissions[0]->stage());
        observer->completed(inner_binding.producer_stage,first);
        check(!inner->outcome()->ready(),"late inner generation must not settle the replacement Future");
        first=selected(inner_binding,2);observer->completed(inner_binding.producer_stage,first);
    }
    auto advanced=controller->advance_final_plan_update();
    check(inner->is_materialized() && advanced.submissions.size()==1,"source must publish inner before creating outer Hash");
    auto outer=access.cast<const aq::ShuffleQueryStageExec>(advanced.submissions[0]->stage());
    const auto outer_binding=controller->registry()->binding_for(outer->shuffle());
    check(outer_binding.exchange_id!=inner_binding.exchange_id && outer_binding.producer_stage!=inner_binding.producer_stage &&
        outer->shuffle()!=outer_binding.exchange && outer->plan()->exists([&](const auto &node) { return node==inner; }),
        "outer source clone must map to its exact lowered Exchange and retain the actual inner Stage");
    check(!outer->plan()->exists([&](const auto &node) { return bool(access.cast<const aq::AQEShuffleReadExec>(node)); }),
        "producer read coalescing without native admission must preserve the original Task domain");
    auto foreign=access.cast<const e::exchange::ShuffleExchangeLike>(outer->shuffle()->make_copy(outer->shuffle()->children().to_vector()));
    rejects([&] { (void)controller->registry()->runtime_for(foreign); });
    if(scenario==1 || scenario==7 || scenario==8) {
        const auto pending=outer->outcome();const auto published=published_shuffle(inner);
        const auto count=ids->ids(access,*definition)->current_id();
        observer->invalidated(first->statistics.selected.front(),"historical inner loss");
        check(controller->recover_invalidated_shuffles().submissions.empty() && outer->outcome()==pending &&
            controller->executed_plan()->exists([&](const auto &node) { return node==outer; }) &&
            ids->ids(access,*definition)->current_id()==count,"historical loss must preserve the pending outer Stage/Future");
        if(scenario==8) {
            auto failure=std::make_exception_ptr(Cancelled());observer->close(failure);bool cancelled=false;
            try { (void)controller->advance_final_plan_update(); } catch(const Cancelled &) { cancelled=true; }
            check(cancelled && !controller->is_final_plan(),"historical pending recovery must preserve actual cancellation");return;
        }
        auto replacement=selected(inner_binding,2);observer->completed(inner_binding.producer_stage,replacement);
        observer->completed(inner_binding.producer_stage,first);
        rejects([&] { (void)observer->shuffle_statistics(replacement,inner_binding.output_port); });
        check(controller->advance_final_plan_update().submissions.empty() && published_shuffle(inner)==published &&
            outer->outcome()==pending && !outer->outcome()->ready(),"native inner replacement cannot republish history or fill outer's Future");
        first=replacement;
    }
    if(scenario==2) {
        auto failure=std::make_exception_ptr(std::runtime_error("chain materialization failed"));observer->close(failure);
        bool failed=false;
        try { (void)controller->advance_final_plan_update(); }
        catch(const std::runtime_error &error) { failed=std::string(error.what())=="chain materialization failed"; }
        check(failed && !controller->is_final_plan(),"outer failure must settle the same source queue with its original error");return;
    }
    auto second=selected(outer_binding,1);observer->completed(outer_binding.producer_stage,second);
    auto fresh_outer=second;
    if(scenario==6) {
        check(controller->advance_final_plan_update().submissions.empty() && controller->provisional_result_plan(),"healthy outer needs its provisional Result");
        const auto count=ids->ids(access,*definition)->current_id();
        observer->invalidated(first->statistics.selected.front(),"historical loss after healthy outer completion");
        check(controller->recover_invalidated_shuffles().submissions.empty() && outer->is_materialized() &&
            controller->provisional_result_plan() && ids->ids(access,*definition)->current_id()==count,
            "healthy outer output must permit a new conservative gate without upstream recomputation");
    } else {
        observer->invalidated(second->statistics.selected.front(),"visible outer loss");
        auto renewed=controller->recover_invalidated_shuffles();
        check(renewed.submissions.size()==((scenario==1 || scenario==7)?2U:1U) && inner->is_materialized(),
            "outer reconstruction must reuse healthy input or drain its ready historical replay");
        if(scenario==1 || scenario==7) {
            const auto old=inner;
            inner=access.cast<const aq::ShuffleQueryStageExec>(renewed.submissions.front()->stage());
            check(inner!=old && inner->is_materialized() && inner->map_stats(),
                "selected historical replacement must publish a new source cell without another native completion");
            auto replay_read=make<aq::AQEShuffleReadExec>(inner,full_source_shuffle_spec(inner));
            check(access.cast<const NativeAQEShuffleReadPlanningRDD>(replay_read->execute())->read_core()->matches_source(first),
                "replayed source cell must reference the exact selected replacement snapshot");
            if(scenario==1) {
                observer->completed(inner_binding.producer_stage,first); // Replay is already current.
                rejects([&] { observer->completed(inner_binding.producer_stage,std::make_shared<const Materialization>(*first)); });
            }
        }
        outer=access.cast<const aq::ShuffleQueryStageExec>(renewed.submissions.back()->stage());
        if(scenario==7) {
            // No callback synchronized the newly replayed runtime yet. A
            // further loss must revoke that cell, not its historical predecessor.
            auto read=make<aq::AQEShuffleReadExec>(inner,full_source_shuffle_spec(inner));
            auto core=access.cast<const NativeAQEShuffleReadPlanningRDD>(read->execute())->read_core();
            observer->invalidated(first->statistics.selected.front(),"loss of ready replay before callback synchronization");
            rejects([&] { core->assert_current(); });
            check(controller->recover_invalidated_shuffles().submissions.empty(),"second historical loss must preserve new pending outer");
            first=selected(inner_binding,3);observer->completed(inner_binding.producer_stage,first);
        }
        observer->completed(outer_binding.producer_stage,second);
        check(!outer->outcome()->ready(),"late outer generation must not fill its replacement Future");
        fresh_outer=selected(outer_binding,2);observer->completed(outer_binding.producer_stage,fresh_outer);
    }
    check(controller->advance_final_plan_update().submissions.empty() && controller->provisional_result_plan() &&
        outer->is_materialized(),"both Hash publications must reach the unique deferred Result boundary");
    size_t reads=0;
    std::shared_ptr<NativeAQEShuffleReadRDD> outer_core;
    controller->provisional_result_plan()->foreach([&](const auto &node) {
        if(auto read=access.cast<const aq::AQEShuffleReadExec>(node)) {
            ++reads;
            auto native=access.cast<const NativeAQEShuffleReadPlanningRDD>(read->execute());
            check(bool(native),"derived outer Exchange must authenticate its original native reader");
            outer_core=native->read_core();
        }
    });
    check(reads==1,"chained fixture must exercise the actual final source read adapter");
    bool installed=false;
    if(scenario>=9) {
        gate->completed(outer_binding.producer_stage,fresh_outer);
        auto proposal=gate->prepare(access,controller,definition,definition->plan().result_stage,1);
        check(proposal && proposal->sources.size()==1 && proposal->sources[0]==fresh_outer && proposal->changed_computations.empty(),
            "terminal chain proposal must use only its exact outer generation");
        AdaptivePlanState admission(definition);
        const AdaptivePlanState::CurrentMaterialization lookup=[&](uint32_t stage) {
            return stage==outer_binding.producer_stage?fresh_outer:std::shared_ptr<const Materialization>{};
        };
        if(scenario==11) {
            auto stale=proposal->decision.snapshot;
            observer->invalidated(fresh_outer->statistics.selected.front(),"pending terminal coalescing loss");
            gate->invalidated(fresh_outer->statistics.selected.front());
            auto renewed=controller->recover_invalidated_shuffles();
            check(renewed.submissions.size()==1 && !controller->provisional_result_plan(),"pending chain candidate must withdraw on outer loss");
            rejects([&] { gate->finish(access,controller,definition,stale,true); });
            fresh_outer=selected(outer_binding,3);
            rejects([&] { (void)admission.prepare_source_revision(*proposal,lookup,[](const auto &) { return true; }); });
            outer=access.cast<const aq::ShuffleQueryStageExec>(renewed.submissions[0]->stage());
            observer->completed(outer_binding.producer_stage,fresh_outer);gate->completed(outer_binding.producer_stage,fresh_outer);
            check(controller->advance_final_plan_update().submissions.empty(),"replacement chain must wait for new admission");
            proposal=gate->prepare(access,controller,definition,definition->plan().result_stage,1);
            check(proposal && proposal->sources[0]==fresh_outer,"new chain candidate must authenticate its replacement generation");
            controller->provisional_result_plan()->foreach([&](const auto &node) {
                if(auto read=access.cast<const aq::AQEShuffleReadExec>(node))outer_core=access.cast<const NativeAQEShuffleReadPlanningRDD>(read->execute())->read_core();
            });
        }
        auto prepared=admission.prepare_source_revision(*proposal,lookup,[&](const auto &) { return scenario!=9; });
        installed=bool(prepared);
        check(installed==(scenario!=9),"terminal chain must obey the existing admission owner's rejection");
        if(prepared)admission.commit_revision(std::move(*prepared),[](const auto &) {},lookup);
        gate->finish(access,controller,definition,proposal->decision.snapshot,installed);
        auto receipt=gate->take_result_admission();
        check(receipt && *receipt==installed && !gate->take_result_admission(),"terminal chain must consume its exact receipt once");
    } else {
        check(gate->needs_result_admission() && !gate->prepare(access,controller,definition,definition->plan().result_stage,1),
            "chained conservative gate must authenticate a fallback without proposing a revision");
        rejects([&] { (void)gate->prepare(access,controller,definition,definition->plan().result_stage,1); });
        auto receipt=gate->take_result_admission();
        check(receipt && !*receipt && !gate->take_result_admission(),"conservative gate needs exactly one rejected receipt");
        auto fallback=gate->result_fallback(access);gate->validate_result_plan(access,fallback);
        rejects([&] { gate->validate_result_plan(access,controller->provisional_result_plan()); });
        rejects([&] { gate->validate_result_plan(access,fallback->make_copy(fallback->children().to_vector())); });
        rejects([&] { gate->finish(access,controller,definition,definition,true); });
    }
    auto fallback=gate->result_fallback(access);
    if(scenario==6 || scenario==7) {
        auto submitted=controller->resolve_result_admission(false,fallback);
        check(submitted.submissions.size()==1 && gate->result_submitted(access,controller,submitted.submissions[0]),
            "historical read chain must reach one actual Result handoff");
        controller->handoff_result_read_recovery(submitted.submissions[0]);
        auto value=aq::NativeMaterializationResult::from(c::qualify_native(aq::NativeMaterializationMapStats::create(outer_binding.shuffle_id,{0})));
        producer.success(value);submitted.submissions[0]->deliver_ready();
        check(controller->advance_final_plan_update().result && controller->is_final_plan(),
            "healthy downstream Result must complete with quarantined or replaced historical input");
        observer->close({});gate->close({});return;
    }
    if(scenario==5) {
        // Deliberately bypass the rejected receipt in this metadata fixture.
        // Neither the driver nor registry may freeze a two-domain coalesced
        // PP that was never installed in the original native EP.
        auto submitted=controller->resolve_result_admission(true);
        check(submitted.submissions.size()==1,"invalid handoff fixture needs its actual provisional Result record");
        rejects([&] { (void)gate->result_submitted(access,controller,submitted.submissions[0]); });
        rejects([&] { controller->registry()->handoff_result_reads(submitted.submissions[0]); });
        observer->close({});gate->close({});return;
    }
    if(scenario>=3) {
        auto inner_read=make<aq::AQEShuffleReadExec>(inner,full_source_shuffle_spec(inner));
        auto inner_core=access.cast<const NativeAQEShuffleReadPlanningRDD>(inner_read->execute())->read_core();
        const auto inner_publication=published_shuffle(inner),outer_publication=published_shuffle(outer);
        auto submitted=controller->resolve_result_admission(installed,fallback);
        check(submitted.submissions.size()==1,"chained recovery needs one actual Result submission");
        auto record=submitted.submissions[0];check(gate->result_submitted(access,controller,record),"conservative chain must request authenticated recovery handoff");
        controller->handoff_result_read_recovery(record);
        rejects([&] { (void)gate->result_submitted(access,controller,record); });
        const auto count=ids->ids(access,*definition)->current_id();
        observer->invalidated(first->statistics.selected.front(),"in-flight historical inner loss");controller->invalidate_result_reads();
        rejects([&] { inner_core->assert_current(); });outer_core->assert_current();
        auto next_inner=selected(inner_binding,2);observer->completed(inner_binding.producer_stage,next_inner);
        observer->completed(inner_binding.producer_stage,first);
        rejects([&] { observer->completed(inner_binding.producer_stage,std::make_shared<const Materialization>(*next_inner)); });
        observer->invalidated(fresh_outer->statistics.selected.front(),"in-flight outer loss");controller->invalidate_result_reads();
        rejects([&] { outer_core->assert_current(); });
        auto next_outer=selected(outer_binding,scenario==11?4:3);observer->completed(outer_binding.producer_stage,next_outer);
        observer->completed(outer_binding.producer_stage,fresh_outer);
        observer->invalidated(first->statistics.selected.front(),"late old inner notice");
        observer->invalidated(fresh_outer->statistics.selected.front(),"late old outer notice");
        rejects([&] { observer->completed(outer_binding.producer_stage,std::make_shared<const Materialization>(*next_outer)); });
        rejects([&] { (void)observer->shuffle_statistics(next_inner,inner_binding.output_port); });
        rejects([&] { (void)controller->registry()->runtime_for(outer->shuffle()); });
        auto progress=controller->advance_final_plan_update();
        check(progress.submissions.empty() && !progress.result && controller->executed_plan()==record->stage() &&
            !record->future().ready() && ids->ids(access,*definition)->current_id()==count &&
            published_shuffle(inner)==inner_publication && published_shuffle(outer)==outer_publication,
            "two replacement generations must preserve historical publications and the exact pending Result Future");
        if(scenario==4) {
            auto failure=std::make_exception_ptr(Cancelled());
            producer.failure(c::PlanningFailure::export_handle(access,capture_native_materialization_failure(access,failure)));
            record->deliver_ready();bool cancelled=false;
            try { (void)controller->advance_final_plan_update(); } catch(const Cancelled &) { cancelled=true; }
            check(cancelled && !controller->is_final_plan(),"chained recovery cancellation must retain its original type on the same Result");
            observer->close(failure);gate->close(failure);return;
        }
        auto value=aq::NativeMaterializationResult::from(c::qualify_native(aq::NativeMaterializationMapStats::create(outer_binding.shuffle_id,{0})));
        producer.success(value);record->deliver_ready();auto final=controller->advance_final_plan_update();
        check(final.result && final.result->same_instance(value) && controller->is_final_plan(),
            "only the supplied Result handler value may complete chained source recovery");
    }
    gate->close({});
    observer->close({});
}

// Metadata-only intermediate gate and admitted mapper-domain boundaries.
void source_intermediate_hash_boundaries(e::PlanningOwnerAccess &access,const NativeRDDExecution &lowered,
        e::QueryExecution::Ptr qe,int scenario) {
    namespace aq=e::adaptive;
    auto session_scope = qe->session()->activate_query();
    check(bool(session_scope), "intermediate Hash fixture requires its actual metrics session");
    auto definition=CompiledQuery(lowered.query).bind_execution("source-middle-"+std::to_string(scenario)).plan;
    auto ids=NativeAQEControllerContext::create(access,lowered.query.validation);
    auto controller=make_native_adaptive_spark_plan(access,lowered,qe->to_rdd()->region(),
        make<aq::AdaptiveExecutionContext>(qe->session(),qe),definition,*ids,{},
        make<ChainMetadataServices>(make_native_row_adaptive_plan_services(access,qe)),qe->to_rdd());
    auto gate=make_native_coalesced_revision_driver_factory()(access,controller,definition);
    controller->enable_result_admission();
    c::PlanningFailure::Ptr closed;
    try { throw std::runtime_error("intermediate fixture closed"); } catch(...) { closed=c::PlanningFailure::capture_current(access); }
    auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),closed);
    auto producer=aq::MaterializationProducerGuard::create(access,outcome);
    using Capture=std::tuple<aq::MaterializationOutcome::Ptr>;
    auto handler=aq::ResultQueryStageExec::Handler::make(access,Capture{outcome},
        +[](e::PlanningOwnerAccess &,const Capture &capture,e::SparkPlan::Ptr) { return aq::MaterializationFuture(std::get<0>(capture)); });
    auto begun=controller->begin_final_plan_update(handler);
    check(begun.submissions.size()==1,"intermediate fixture needs its actual inner source Stage");
    auto inner=access.cast<const aq::ShuffleQueryStageExec>(begun.submissions[0]->stage());
    const auto inner_binding=controller->registry()->binding_for(inner->shuffle());
    const auto selected=[&](const NativeShuffleQueryStageBinding &binding,const auto &plan,uint64_t generation) {
        auto value=std::make_shared<Materialization>();value->generation=generation;
        std::vector<ResultManifest> manifests;
        for(const auto &stage:plan->plan().stages)if(stage.id==binding.producer_stage)for(const auto &task:stage.tasks) {
            ResultManifest manifest{{definition->query(),stage.id,task.id,uint32_t(generation-1)},{}};
            for(uint32_t bucket=0;bucket<binding.buckets;++bucket)
                manifest.outputs.push_back({bucket,"/tmp/source-middle-metadata-"+std::to_string(task.id)+"-"+std::to_string(bucket),1,10,binding.output_port});
            value->blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));manifests.push_back(std::move(manifest));
        }
        value->statistics=summarize_stage(plan->plan(),definition->query(),definition->sha256(),binding.producer_stage,manifests);
        return std::shared_ptr<const Materialization>(value);
    };
    auto observer=make_native_source_shuffle_query_stage_observer(access,controller->registry(),
        [](auto,auto) { return std::make_unique<RecoveryMetadataOwner>(); })(definition,{});
    auto current=selected(inner_binding,definition,1);
    auto conf=std::const_pointer_cast<sql::internal::SQLConf>(qe->session()->sql_conf());
    struct RestoreConf {
        std::shared_ptr<sql::internal::SQLConf> conf;
        std::vector<std::pair<std::string,std::optional<std::string>>> entries;
        ~RestoreConf() { for(const auto &entry:entries) { if(entry.second)conf->set_conf_string(entry.first,*entry.second);else conf->unset_conf(entry.first); } }
    } restore{conf,{}};
    if(scenario==4 || scenario==10) {
        for(const auto &entry:std::vector<std::pair<std::string,std::string>>{
                {"spark.sql.adaptive.advisoryPartitionSizeInBytes",std::to_string(current->statistics.port_partitions.at({inner_binding.output_port,0}).stored_bytes*2)},
                {"spark.sql.adaptive.coalescePartitions.minPartitionSize","1"}}) {
            restore.entries.push_back({entry.first,conf->get_conf_string(entry.first)});conf->set_conf_string(entry.first,entry.second);
        }
    }
    observer->completed(inner_binding.producer_stage,current);gate->completed(inner_binding.producer_stage,current);
    auto progress=controller->advance_final_plan_update();
    check(progress.submissions.empty() && controller->provisional_shuffle_plan() && !controller->provisional_result_plan(),
        "middle source Stage and Future must wait for native admission");
    const auto count=ids->ids(access,*definition)->current_id();
    auto exchange=access.cast<const e::exchange::ShuffleExchangeLike>(controller->provisional_shuffle_plan());
    const auto outer_binding=controller->registry()->binding_for(exchange);
    auto proposal=gate->prepare(access,controller,definition,outer_binding.producer_stage,1);
    if (!(proposal && proposal->decision.revised_stages.size()==2 && proposal->changed_computations.empty() &&
            proposal->sources.size()==1 && proposal->sources[0]==current && ids->ids(access,*definition)->current_id()==count)) {
        for (const auto &candidate : definition->plan().stages) {
            const auto proof = analyze_physical_shuffle_reads(definition->plan(), candidate);
            std::cerr << "Intermediate Stage " << candidate.id << " tasks=" << candidate.tasks.size() <<
                " declared_reads=" << candidate.shuffle_reads.size() << " analyzed_reads=" << proof.groups.size() <<
                " format=" << (candidate.native_fragment ? candidate.native_fragment->format_version : 0) <<
                " scope=" << (candidate.native_fragment ? unsigned(candidate.native_fragment->partitioning.scope) : 0) <<
                " ports=" << (candidate.tasks.empty() ? 0 : candidate.tasks.front().input_ports.size()) << '\n';
            if (candidate.native_fragment && is_native_region(*candidate.native_fragment)) {
                const auto region = decode_native_region(*candidate.native_fragment);
                for (const auto &node : region.nodes) std::cerr << "  region node " << node.identity <<
                    " format=" << node.fragment.format_version << " scope=" << unsigned(node.fragment.partitioning.scope) <<
                    " lineage=" << node.fragment.output_lineage.size() << " inputs=" << node.inputs.size() << '\n';
            }
        }
        throw std::runtime_error("one source decision must repair downstream inputs before allocating a middle Stage: scenario=" +
            std::to_string(scenario) + " proposal=" + std::to_string(bool(proposal)) +
            (proposal ? " revised=" + std::to_string(proposal->decision.revised_stages.size()) +
                " computations=" + std::to_string(proposal->changed_computations.size()) +
                " sources=" + std::to_string(proposal->sources.size()) : std::string{}) +
            "\nprepared:\n" + controller->provisional_shuffle_plan()->tree_string() +
            "\nconservative:\n" + controller->conservative_shuffle_plan()->tree_string());
    }
    if(scenario==4 || scenario==10) {
        const auto &stages=proposal->decision.snapshot->plan().stages;
        const auto &middle=*std::find_if(stages.begin(),stages.end(),[&](const auto &value) { return value.id==outer_binding.producer_stage; });
        check(middle.shuffle_reads[0].boundaries==std::vector<uint32_t>({0,2,4}) && middle.tasks.size()==2 &&
            middle.tasks[1].id>middle.tasks[0].id+1,"source multi-interval fixture must retain non-contiguous mapper TaskIds");
    }
    AdaptivePlanState admission(definition);
    const AdaptivePlanState::CurrentMaterialization lookup=[&](uint32_t id) {
        return id==inner_binding.producer_stage?current:std::shared_ptr<const Materialization>{};
    };
    if(scenario==2) {
        auto stale=proposal->decision.snapshot;
        observer->invalidated(current->statistics.selected.front(),"pending middle source lost");gate->invalidated(current->statistics.selected.front());
        auto renewed=controller->recover_invalidated_shuffles();
        check(renewed.submissions.size()==1 && !controller->provisional_shuffle_plan(),"middle candidate must withdraw before source replacement");
        rejects([&] { gate->finish(access,controller,definition,stale,true); });
        current=selected(inner_binding,definition,2);
        rejects([&] { (void)admission.prepare_source_revision(*proposal,lookup,[](const auto &) { return true; }); });
        observer->completed(inner_binding.producer_stage,current);gate->completed(inner_binding.producer_stage,current);
        check(controller->advance_final_plan_update().submissions.empty() && controller->provisional_shuffle_plan(),"replacement must reach a new middle gate");
        proposal=gate->prepare(access,controller,definition,outer_binding.producer_stage,1);
        check(proposal && proposal->sources[0]==current,"middle retry must use its exact replacement source");
    }
    auto prepared=admission.prepare_source_revision(*proposal,lookup,[&](const auto &) { return scenario!=0; });
    const bool installed=bool(prepared);
    if(prepared)admission.commit_revision(std::move(*prepared),[](const auto &) {},lookup);
    auto copy=make_plan_snapshot(proposal->decision.snapshot->plan(),definition->query(),definition);
    rejects([&] { gate->finish(access,controller,definition,copy,installed); });
    gate->finish(access,controller,definition,proposal->decision.snapshot,installed);
    auto receipt=gate->take_result_admission();check(receipt && *receipt==installed && !gate->take_result_admission(),"middle receipt must be consumed once");
    auto submitted=controller->resolve_shuffle_admission(installed);
    check(submitted.submissions.size()==1 && !controller->provisional_shuffle_plan(),"receipt must submit exactly one middle Shuffle");
    auto outer=access.cast<const aq::ShuffleQueryStageExec>(submitted.submissions[0]->stage());
    size_t reads=0;outer->plan()->foreach([&](const auto &node) { reads+=bool(access.cast<const aq::AQEShuffleReadExec>(node)); });
    check(reads==(installed?1U:0U),"middle source PP must match installed/rejected native admission");
    auto active=admission.validated_plan().snapshot();
    if(installed)rejects([&] { observer->completed(outer_binding.producer_stage,selected(outer_binding,definition,1)); });
    if(scenario==9) {
        restore.entries.push_back({"spark.sql.adaptive.coalescePartitions.enabled",conf->get_conf_string("spark.sql.adaptive.coalescePartitions.enabled")});
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled","false");
    }
    auto outer_source=selected(outer_binding,active,1);
    observer->completed(outer_binding.producer_stage,outer_source);gate->completed(outer_binding.producer_stage,outer_source);
    check(controller->advance_final_plan_update().submissions.empty() && controller->provisional_result_plan(),"middle completion must reach the existing Result gate");
    if(scenario==4 || scenario==10)controller->provisional_result_plan()->foreach([&](const auto &node) {
        if(auto read=access.cast<const aq::AQEShuffleReadExec>(node)) {
            auto core=access.cast<const NativeAQEShuffleReadPlanningRDD>(read->execute())->read_core();
            std::vector<uint32_t> maps;
            for(const auto &stage:active->plan().stages)if(stage.id==outer_binding.producer_stage)
                for(const auto &task:stage.tasks)maps.push_back(task.id);
            std::sort(maps.begin(),maps.end());
            for(const auto &partition:*core->partitions()) {
                auto inputs=core->selected_inputs(*partition);
                check(inputs.size()==2 && inputs[0].producer.task_id==maps[0] && inputs[1].producer.task_id==maps[1] &&
                    core->original()->parent()->get_num_partitions()==4,
                    "admitted mapper slots must use current TaskIds while authenticating the original lowering dependency");
            }
        }
    });
    bool terminal_installed=false;
    const auto middle_snapshot=active;
    if(scenario>=5 && scenario!=9) {
        const auto result_stage=active->plan().result_stage;
        rejects([&] { (void)gate->prepare(access,controller,definition,result_stage,1); });
        auto equal_base=make_plan_snapshot(active->plan(),definition->query(),definition);
        rejects([&] { (void)gate->prepare(access,controller,equal_base,result_stage,1); });
        auto terminal=gate->prepare(access,controller,active,result_stage,1);
        check(terminal && terminal->base==middle_snapshot && terminal->sources.size()==1 && terminal->sources[0]==outer_source &&
            terminal->decision.original_plan_sha256==definition->sha256() && middle_snapshot->sha256()!=definition->sha256() &&
            terminal->decision.revised_stages==std::vector<uint32_t>{result_stage},
            "terminal proposal must follow the installed middle EP while retaining original query identity");
        for(const auto &stage:middle_snapshot->plan().stages)if(stage.id!=result_stage) {
            const auto &stages=terminal->decision.snapshot->plan().stages;
            auto unchanged=std::find_if(stages.begin(),stages.end(),[&](const auto &value) { return value.id==stage.id; });
            check(unchanged!=stages.end() && plan_comparison_detail::Comparison::same(stage,*unchanged),
                "second decision must preserve both installed producer contracts");
        }
        std::vector<uint32_t> boundaries;
        for(const auto &stage:terminal->decision.snapshot->plan().stages)if(stage.id==result_stage)boundaries=stage.shuffle_reads.front().boundaries;
        rejects([&] { (void)coalesce_shuffle_reads_to_boundaries(active,result_stage,*outer_source,boundaries); });
        rejects([&] { (void)coalesce_shuffle_reads_to_boundaries(active,result_stage,*outer_source,boundaries,active); });
        const AdaptivePlanState::CurrentMaterialization terminal_lookup=[&](uint32_t id) {
            return id==outer_binding.producer_stage?outer_source:std::shared_ptr<const Materialization>{};
        };
        if(scenario==7 || scenario==8) {
            const auto stale=terminal->decision.snapshot;
            const auto lost=scenario==7?outer_source:current;
            observer->invalidated(lost->statistics.selected.front(),"pending second source decision lost");gate->invalidated(lost->statistics.selected.front());
            auto renewed=controller->recover_invalidated_shuffles();
            rejects([&] { gate->finish(access,controller,middle_snapshot,stale,true); });
            check(admission.validated_plan().snapshot()==middle_snapshot,"withdrawn second proposal must retain the first installed version");
            if(scenario==7) {
                check(renewed.submissions.size()==1 && !controller->provisional_result_plan(),"outer loss must rebuild only its admitted middle Stage");
                outer_source=selected(outer_binding,middle_snapshot,2);
                rejects([&] { (void)admission.prepare_source_revision(*terminal,terminal_lookup,[](const auto &) { return true; }); });
                observer->completed(outer_binding.producer_stage,outer_source);gate->completed(outer_binding.producer_stage,outer_source);
                check(controller->advance_final_plan_update().submissions.empty(),"replacement outer still needs terminal admission");
            } else {
                check(renewed.submissions.empty() && controller->provisional_result_plan(),"historical inner loss must preserve healthy outer at the second gate");
                current=selected(inner_binding,middle_snapshot,2);
                observer->completed(inner_binding.producer_stage,current);gate->completed(inner_binding.producer_stage,current);
            }
            terminal=gate->prepare(access,controller,middle_snapshot,result_stage,1);
            check(terminal && terminal->sources[0]==outer_source,"new terminal proposal must authenticate its current selected outer");
        }
        auto second=admission.prepare_source_revision(*terminal,terminal_lookup,[&](const auto &) { return scenario!=6; });
        terminal_installed=bool(second);
        if(second)admission.commit_revision(std::move(*second),[](const auto &) {},terminal_lookup);
        auto equal_proposed=make_plan_snapshot(terminal->decision.snapshot->plan(),definition->query(),middle_snapshot);
        rejects([&] { gate->finish(access,controller,middle_snapshot,equal_proposed,terminal_installed); });
        rejects([&] { gate->finish(access,controller,definition,terminal->decision.snapshot,terminal_installed); });
        gate->finish(access,controller,middle_snapshot,terminal->decision.snapshot,terminal_installed);
        receipt=gate->take_result_admission();
        check(receipt && *receipt==terminal_installed && !gate->take_result_admission(),"second receipt must be distinct and consumed once");
        check(admission.validated_plan().snapshot()==(terminal_installed?terminal->decision.snapshot:middle_snapshot),
            "terminal rejection must keep the previously installed middle plan");
        rejects([&] { gate->finish(access,controller,middle_snapshot,terminal->decision.snapshot,terminal_installed); });
        active=admission.validated_plan().snapshot();
    } else {
        if(scenario!=9)gate->set_replanning_enabled(false);
        check(!gate->prepare(access,controller,active,active->plan().result_stage,1),"disabled terminal coalescing must retain its middle version");
        receipt=gate->take_result_admission();check(receipt && !*receipt,"terminal fallback must consume its own receipt");
        check(admission.validated_plan().snapshot()==middle_snapshot,"disabled terminal optimization must retain the last installed version");
    }
    auto result=controller->resolve_result_admission(terminal_installed,gate->result_fallback(access));
    check(result.submissions.size()==1 && gate->result_submitted(access,controller,result.submissions[0]),"middle action must submit one authenticated Result");
    controller->handoff_result_read_recovery(result.submissions[0]);
    const auto final_ids=ids->ids(access,*definition)->current_id();
    observer->invalidated(current->statistics.selected.front(),"running middle input lost");controller->invalidate_result_reads();
    current=selected(inner_binding,active,current->generation+1);observer->completed(inner_binding.producer_stage,current);
    observer->invalidated(outer_source->statistics.selected.front(),"running middle output lost");controller->invalidate_result_reads();
    observer->completed(outer_binding.producer_stage,selected(outer_binding,active,outer_source->generation+1));
    check(controller->advance_final_plan_update().submissions.empty() && !result.submissions[0]->future().ready() &&
        ids->ids(access,*definition)->current_id()==final_ids,"middle recovery must preserve the same pending Result and source IDs");
    if(scenario==3 || scenario==11) {
        auto failure=std::make_exception_ptr(Cancelled());
        producer.failure(c::PlanningFailure::export_handle(access,capture_native_materialization_failure(access,failure)));
        result.submissions[0]->deliver_ready();bool cancelled=false;
        try { (void)controller->advance_final_plan_update(); } catch(const Cancelled &) { cancelled=true; }
        check(cancelled,"middle Result must retain the native cancellation type");observer->close(failure);gate->close(failure);return;
    }
    auto value=aq::NativeMaterializationResult::from(c::qualify_native(aq::NativeMaterializationMapStats::create(outer_binding.shuffle_id,{0})));
    producer.success(value);result.submissions[0]->deliver_ready();
    check(controller->advance_final_plan_update().result && controller->is_final_plan(),"only the actual handler may finish the middle Result");
    observer->close({});gate->close({});
}

// Metadata-only arbitrary-depth source chain. All snapshots are synthetic;
// actual Stage/Future/registry/reader identities and source events are used.
void source_deep_hash_boundaries(e::PlanningOwnerAccess &access,const NativeRDDExecution &lowered,
        e::QueryExecution::Ptr qe,size_t cuts,int scenario) {
    const auto session_scope = qe->session()->activate_query();
    namespace aq=e::adaptive;
    auto definition=CompiledQuery(lowered.query).bind_execution("source-deep-"+std::to_string(cuts)+"-"+std::to_string(scenario)).plan;
    auto ids=NativeAQEControllerContext::create(access,lowered.query.validation);
    auto controller=make_native_adaptive_spark_plan(access,lowered,qe->to_rdd()->region(),
        make<aq::AdaptiveExecutionContext>(qe->session(),qe),definition,*ids,{},
        make<ChainMetadataServices>(make_native_row_adaptive_plan_services(access,qe)),qe->to_rdd());
    auto gate=make_native_conservative_revision_driver_factory()(access,controller,definition);controller->enable_result_admission();
    c::PlanningFailure::Ptr closed;
    try { throw std::runtime_error("deep source fixture closed"); } catch(...) { closed=c::PlanningFailure::capture_current(access); }
    auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),closed);
    auto producer=aq::MaterializationProducerGuard::create(access,outcome);
    using Capture=std::tuple<aq::MaterializationOutcome::Ptr>;
    auto handler=aq::ResultQueryStageExec::Handler::make(access,Capture{outcome},
        +[](e::PlanningOwnerAccess &,const Capture &capture,e::SparkPlan::Ptr) { return aq::MaterializationFuture(std::get<0>(capture)); });
    auto observer=make_native_source_shuffle_query_stage_observer(access,controller->registry(),
        [](auto,auto) { return std::make_unique<RecoveryMetadataOwner>(); })(definition,{});
    const auto selected=[&](const NativeShuffleQueryStageBinding &binding,uint64_t generation) {
        auto value=std::make_shared<Materialization>();value->generation=generation;std::vector<ResultManifest> manifests;
        for(const auto &stage:definition->plan().stages)if(stage.id==binding.producer_stage)for(const auto &task:stage.tasks) {
            ResultManifest manifest{{definition->query(),stage.id,task.id,uint32_t(generation-1)},{}};
            for(uint32_t bucket=0;bucket<binding.buckets;++bucket)
                manifest.outputs.push_back({bucket,"/tmp/source-deep-metadata-"+std::to_string(task.id)+"-"+std::to_string(bucket),1,10,binding.output_port});
            value->blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));manifests.push_back(std::move(manifest));
        }
        value->statistics=summarize_stage(definition->plan(),definition->query(),definition->sha256(),binding.producer_stage,manifests);
        return std::shared_ptr<const Materialization>(value);
    };
    std::vector<Borrow<aq::ShuffleQueryStageExec>> stages;
    std::vector<NativeShuffleQueryStageBinding> bindings;
    std::vector<std::shared_ptr<const Materialization>> sources;
    auto progress=controller->begin_final_plan_update(handler);
    for(size_t layer=0;layer<cuts;++layer) {
        check(progress.submissions.size()==1,"serial source must create only its next actual Shuffle frontier");
        auto stage=access.cast<const aq::ShuffleQueryStageExec>(progress.submissions[0]->stage());
        check(bool(stage),"serial frontier must be a source Shuffle Stage");
        stages.push_back(stage);bindings.push_back(controller->registry()->binding_for(stage->shuffle()));
        sources.push_back(selected(bindings.back(),1));
        if(layer+1==cuts && scenario>=1) {
            const auto count=ids->ids(access,*definition)->current_id();const auto pending=stage->outcome();
            for(size_t i=0;i+1<cuts;++i) {
                const auto publication=published_shuffle(stages[i]);
                observer->invalidated(sources[i]->statistics.selected.front(),"deep historical ancestor loss");gate->invalidated(sources[i]->statistics.selected.front());
                check(controller->recover_invalidated_shuffles().submissions.empty() && stage->outcome()==pending &&
                    ids->ids(access,*definition)->current_id()==count,"historical loss at any depth must preserve the pending frontier");
                sources[i]=selected(bindings[i],2);observer->completed(bindings[i].producer_stage,sources[i]);gate->completed(bindings[i].producer_stage,sources[i]);
                check(controller->advance_final_plan_update().submissions.empty() && published_shuffle(stages[i])==publication,
                    "deep replacement metadata must not republish a historical source cell");
                rejects([&] { (void)observer->shuffle_statistics(sources[i],bindings[i].output_port); });
            }
        }
        observer->completed(bindings.back().producer_stage,sources.back());gate->completed(bindings.back().producer_stage,sources.back());
        if(layer==0 && scenario==0) {
            observer->invalidated(sources[0]->statistics.selected.front(),"visible first frontier loss");gate->invalidated(sources[0]->statistics.selected.front());
            auto renewed=controller->recover_invalidated_shuffles();check(renewed.submissions.size()==1,"visible loss must renew its one source frontier");
            stages[0]=access.cast<const aq::ShuffleQueryStageExec>(renewed.submissions[0]->stage());
            observer->completed(bindings[0].producer_stage,sources[0]);
            check(!stages[0]->outcome()->ready(),"old completion must not settle the renewed first frontier");
            sources[0]=selected(bindings[0],2);observer->completed(bindings[0].producer_stage,sources[0]);gate->completed(bindings[0].producer_stage,sources[0]);
        }
        if(layer+1==cuts && (scenario==2 || scenario==3)) {
            observer->invalidated(sources.back()->statistics.selected.front(),"deep frontier lost after ancestor replacements");gate->invalidated(sources.back()->statistics.selected.front());
            auto renewed=controller->recover_invalidated_shuffles();
            check(renewed.submissions.size()==cuts,"each ready ancestor must replay on a new source cell without another native completion");
            for(size_t i=0;i<cuts;++i) {
                auto fresh=access.cast<const aq::ShuffleQueryStageExec>(renewed.submissions[i]->stage());
                check(fresh && fresh!=stages[i] && controller->registry()->binding_for(fresh->shuffle()).exchange_id==bindings[i].exchange_id &&
                    (i+1==cuts || fresh->is_materialized()),"deep replay must retain exact original domains in source order");
                stages[i]=fresh;
            }
            if(scenario==3) {
                const size_t again=cuts/2;
                observer->invalidated(sources[again]->statistics.selected.front(),"ready deep replay lost before observer synchronization");gate->invalidated(sources[again]->statistics.selected.front());
                check(controller->recover_invalidated_shuffles().submissions.empty(),"second hidden loss must preserve its new pending frontier");
                sources[again]=selected(bindings[again],3);observer->completed(bindings[again].producer_stage,sources[again]);gate->completed(bindings[again].producer_stage,sources[again]);
            }
            sources.back()=selected(bindings.back(),2);observer->completed(bindings.back().producer_stage,sources.back());gate->completed(bindings.back().producer_stage,sources.back());
        }
        progress=controller->advance_final_plan_update();
    }
    check(progress.submissions.empty() && controller->provisional_result_plan(),"complete source chain must reach one deferred Result");
    check(!gate->prepare(access,controller,definition,definition->plan().result_stage,1),"deep conservative gate must retain its original EP");
    auto receipt=gate->take_result_admission();check(receipt && !*receipt && !gate->take_result_admission(),"deep conservative Result needs one receipt");
    auto result=controller->resolve_result_admission(false,gate->result_fallback(access));
    check(result.submissions.size()==1 && gate->result_submitted(access,controller,result.submissions[0]),"deep source must submit exactly one authenticated Result");
    controller->handoff_result_read_recovery(result.submissions[0]);
    const auto count=ids->ids(access,*definition)->current_id();
    for(size_t i=0;i<cuts;++i) {
        observer->invalidated(sources[i]->statistics.selected.front(),"in-flight deep read domain lost");controller->invalidate_result_reads();
        sources[i]=selected(bindings[i],sources[i]->generation+1);observer->completed(bindings[i].producer_stage,sources[i]);
        rejects([&] { observer->completed(bindings[i].producer_stage,std::make_shared<const Materialization>(*sources[i])); });
    }
    check(controller->advance_final_plan_update().submissions.empty() && !result.submissions[0]->future().ready() &&
        ids->ids(access,*definition)->current_id()==count,"all deep replacements must preserve the original pending Result and source ID domain");
    if(scenario==4) {
        auto failure=std::make_exception_ptr(Cancelled());producer.failure(c::PlanningFailure::export_handle(access,capture_native_materialization_failure(access,failure)));
        result.submissions[0]->deliver_ready();bool cancelled=false;
        try { (void)controller->advance_final_plan_update(); } catch(const Cancelled &) { cancelled=true; }
        check(cancelled,"deep recovery must settle the same Result with native Cancelled type");observer->close(failure);gate->close(failure);return;
    }
    auto value=aq::NativeMaterializationResult::from(c::qualify_native(aq::NativeMaterializationMapStats::create(bindings.back().shuffle_id,{0})));
    producer.success(value);result.submissions[0]->deliver_ready();
    check(controller->advance_final_plan_update().result && controller->is_final_plan(),"only the actual handler may finish deep source recovery");
    observer->close({});gate->close({});
}

// Metadata-only per-Stage row-local/Partial admissions and recovery. The fixture
// uses the real source rules/registry and existing admission owner API.
bool nested_count_final_writer(const PlanStage &stage) {
    if (!stage.native_fragment || stage.exchanges.size() != 1) return false;
    const auto fragment = native_output_fragment(*stage.native_fragment,stage.exchanges.front().port);
    if (fragment.partitioning.scope == NativePartitionScope::HashAggregate) return true;
    if (fragment.format_version != 3 || fragment.partitioning.scope != NativePartitionScope::PartialAggregate) return false;
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    const auto restored = restore_native_task_plan(connection, fragment);
    const auto sources = native_fragment_sources(*restored.root);
    return sources.size() == 1 && sources.front().types.size() == 2 &&
        sources.front().types[1].IsAggregateState() && restored.types.size() == 2 &&
        restored.types[1].EqualsIncludingCollation(d::LogicalType::BIGINT);
}

void source_serial_hash_boundaries(e::PlanningOwnerAccess &access,const NativeRDDExecution &lowered,
        e::QueryExecution::Ptr qe,size_t cuts,int scenario,bool partial_earlier=false,bool sort_final=false) {
    const auto session_scope = qe->session()->activate_query();
    namespace aq=e::adaptive;
    auto definition=CompiledQuery(lowered.query).bind_execution("source-serial-"+std::to_string(cuts)+"-"+std::to_string(partial_earlier)+"-"+std::to_string(sort_final)+"-"+std::to_string(scenario)).plan;
    auto ids=NativeAQEControllerContext::create(access,lowered.query.validation);
    auto controller=make_native_adaptive_spark_plan(access,lowered,qe->to_rdd()->region(),
        make<aq::AdaptiveExecutionContext>(qe->session(),qe),definition,*ids,{},
        make<ChainMetadataServices>(make_native_row_adaptive_plan_services(access,qe)),qe->to_rdd());
    auto gate=make_native_coalesced_revision_driver_factory()(access,controller,definition);controller->enable_result_admission();
    c::PlanningFailure::Ptr closed;
    try { throw std::runtime_error("serial source fixture closed"); } catch(...) { closed=c::PlanningFailure::capture_current(access); }
    auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),closed);
    auto producer=aq::MaterializationProducerGuard::create(access,outcome);
    using Capture=std::tuple<aq::MaterializationOutcome::Ptr>;
    auto handler=aq::ResultQueryStageExec::Handler::make(access,Capture{outcome},
        +[](e::PlanningOwnerAccess &,const Capture &capture,e::SparkPlan::Ptr) { return aq::MaterializationFuture(std::get<0>(capture)); });
    auto observer=make_native_source_shuffle_query_stage_observer(access,controller->registry(),
        [](auto,auto) { return std::make_unique<RecoveryMetadataOwner>(); })(definition,{});
    AdaptivePlanState admission(definition);
    std::map<uint32_t,std::shared_ptr<const Materialization>> sources;
    const AdaptivePlanState::CurrentMaterialization lookup=[&](uint32_t id) {
        auto found=sources.find(id);return found==sources.end()?std::shared_ptr<const Materialization>{}:found->second;
    };
    const auto selected=[&](const NativeShuffleQueryStageBinding &binding,uint64_t generation) {
        auto value=std::make_shared<Materialization>();value->generation=generation;std::vector<ResultManifest> manifests;
        const auto plan=admission.validated_plan().snapshot();
        for(const auto &stage:plan->plan().stages)if(stage.id==binding.producer_stage)for(const auto &task:stage.tasks) {
            ResultManifest manifest{{definition->query(),stage.id,task.id,uint32_t(generation-1)},{}};
            for(uint32_t bucket=0;bucket<binding.buckets;++bucket)
                manifest.outputs.push_back({bucket,"/tmp/source-serial-"+std::to_string(stage.id)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),1,10,binding.output_port});
            value->blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));manifests.push_back(std::move(manifest));
        }
        value->statistics=summarize_stage(plan->plan(),definition->query(),definition->sha256(),binding.producer_stage,manifests);
        return std::shared_ptr<const Materialization>(value);
    };
    auto conf=std::const_pointer_cast<sql::internal::SQLConf>(qe->session()->sql_conf());
    struct RestoreConf {
        std::shared_ptr<sql::internal::SQLConf> conf;std::vector<std::pair<std::string,std::optional<std::string>>> entries;
        ~RestoreConf() { for(const auto &entry:entries) { if(entry.second)conf->set_conf_string(entry.first,*entry.second);else conf->unset_conf(entry.first); } }
    } restore{conf,{}};
    if(scenario==3)for(const auto &key:std::vector<std::string>{"spark.sql.adaptive.advisoryPartitionSizeInBytes",
            "spark.sql.adaptive.coalescePartitions.minPartitionSize"})
        restore.entries.push_back({key,conf->get_conf_string(key)});
    if(scenario==3) { conf->set_conf_string("spark.sql.adaptive.coalescePartitions.minPartitionSize","1"); }
    size_t installed_count=0;
    const auto finish=[&](std::unique_ptr<SourceAdaptiveRevision> &proposal,bool accept) {
        const auto base=admission.validated_plan().snapshot();
        check(proposal && proposal->base==base && proposal->sources.size()==1 && proposal->changed_computations.empty(),
            "each serial decision must use its exact current base and one selected source");
        for(const auto &stage:base->plan().stages)if(std::find(proposal->decision.revised_stages.begin(),proposal->decision.revised_stages.end(),stage.id)==proposal->decision.revised_stages.end()) {
            const auto &next=proposal->decision.snapshot->plan().stages;
            auto same=std::find_if(next.begin(),next.end(),[&](const auto &value) { return value.id==stage.id; });
            check(same!=next.end() && plan_comparison_detail::Comparison::same(stage,*same),"serial decision changed an undeclared Stage");
        }
        auto prepared=admission.prepare_source_revision(*proposal,lookup,[&](const auto &) { return accept; });
        check(bool(prepared)==accept,"serial decision must obey the existing capability admission");
        if(prepared) { admission.commit_revision(std::move(*prepared),[](const auto &) {},lookup);++installed_count; }
        auto copy=make_plan_snapshot(proposal->decision.snapshot->plan(),definition->query(),base);
        rejects([&] { gate->finish(access,controller,base,copy,accept); });
        gate->finish(access,controller,base,proposal->decision.snapshot,accept);
        auto receipt=gate->take_result_admission();check(receipt && *receipt==accept && !gate->take_result_admission(),"each consumer needs its own one-shot receipt");
        if(!accept)check(admission.validated_plan().snapshot()==base,"rejected consumer must preserve all earlier installed domains");
    };
    std::vector<Borrow<aq::ShuffleQueryStageExec>> stages;std::vector<NativeShuffleQueryStageBinding> bindings;
    auto progress=controller->begin_final_plan_update(handler);
    for(size_t layer=0;layer<cuts;++layer) {
        if(layer) {
            check(progress.submissions.empty() && controller->provisional_shuffle_plan(),"each later consumer must await its source receipt");
            auto exchange=access.cast<const e::exchange::ShuffleExchangeLike>(controller->provisional_shuffle_plan());
            const auto consumer=controller->registry()->binding_for(exchange).producer_stage;
            auto proposal=gate->prepare(access,controller,admission.validated_plan().snapshot(),consumer,1);
            if (!proposal) {
                const auto base = admission.validated_plan().snapshot();
                const auto &plan = base->plan();
                std::string nodes;
                for (const auto &stage : plan.stages) {
                    const auto analyzed=analyze_physical_shuffle_reads(plan,stage);
                    nodes += "\nStage " + std::to_string(stage.id) + " reads=" + std::to_string(stage.shuffle_reads.size()) +
                        " analyzed=" + std::to_string(analyzed.groups.size());
                    for (const auto &entry : analyzed.skipped) { nodes += " " + entry.second; break; }
                    if (const auto region = base->task_base(stage.id,0)->region()) {
                        nodes += " version=" + std::to_string(region->version) +
                            " sort=" + std::to_string(coalescible_sort_final_region(*region));
                        for (const auto &node : region->nodes)
                            nodes += " " + std::to_string(node.fragment.format_version) + "/" +
                                std::to_string(unsigned(node.fragment.partitioning.scope)) + "/" +
                                std::to_string(node.fragment.output_lineage.size());
                    }
                }
                throw std::runtime_error("source rules must offer a supported intermediate consumer candidate: sort=" +
                    std::to_string(sort_final) + " scenario=" + std::to_string(scenario) + " layer=" + std::to_string(layer) +
                    " stage=" + std::to_string(consumer) +
                    " nodes format/scope/lineage=" + nodes + "\nprovisional:\n" +
                    controller->provisional_shuffle_plan()->tree_string() + "\noriginal:\n" +
                    controller->conservative_shuffle_plan()->tree_string());
            }
            if((layer==size_t(partial_earlier?3:2) && scenario==2) || (partial_earlier && layer==2 && scenario==7)) {
                auto stale=proposal->decision.snapshot;const auto base=admission.validated_plan().snapshot();
                auto &prior=sources.at(bindings.back().producer_stage);
                observer->invalidated(prior->statistics.selected.front(),"pending later serial decision lost its source");gate->invalidated(prior->statistics.selected.front());
                auto renewed=controller->recover_invalidated_shuffles();
                check(renewed.submissions.size()==1 && !controller->provisional_shuffle_plan(),"submitted prior consumer must replay its own fixed domain");
                rejects([&] { gate->finish(access,controller,base,stale,true); });
                stages.back()=access.cast<const aq::ShuffleQueryStageExec>(renewed.submissions[0]->stage());
                prior=selected(bindings.back(),2);
                rejects([&] { (void)admission.prepare_source_revision(*proposal,lookup,[](const auto &) { return true; }); });
                observer->completed(bindings.back().producer_stage,prior);gate->completed(bindings.back().producer_stage,prior);
                check(controller->advance_final_plan_update().submissions.empty() && controller->provisional_shuffle_plan(),"renewed source must reach the later gate again");
                proposal=gate->prepare(access,controller,base,consumer,1);
            }
            check(proposal && proposal->decision.revised_stages.size()==2,"intermediate decision must also repair exactly its next input domain");
            for(const auto &stage:proposal->base->plan().stages)if(stage.id!=consumer &&
                    std::find(proposal->decision.revised_stages.begin(),proposal->decision.revised_stages.end(),stage.id)!=proposal->decision.revised_stages.end()) {
                const auto &next=proposal->decision.snapshot->plan().stages;
                auto repaired=std::find_if(next.begin(),next.end(),[&](const auto &value) { return value.id==stage.id; });
                check(repaired!=next.end() && repaired->tasks.size()==stage.tasks.size() &&
                    plan_comparison_detail::Comparison::optional(repaired->native_fragment,stage.native_fragment) &&
                    plan_comparison_detail::Comparison::sequence(repaired->exchanges,stage.exchanges),
                    "next consumer repair must preserve its Task count, computation and Exchange");
            }
            if(scenario==3)for(const auto &stage:proposal->decision.snapshot->plan().stages)if(stage.id==consumer)
                check(stage.shuffle_reads.front().boundaries==std::vector<uint32_t>({0,2,4}) && stage.tasks.size()==2,
                    "each serial Stage must retain its independent two-interval decision");
            if(partial_earlier && layer==1) {
                const auto &old=proposal->base->plan().stages;
                auto partial=std::find_if(old.begin(),old.end(),[&](const auto &stage) { return stage.id==consumer; });
                check(partial!=old.end() && partial->native_fragment && partial->exchanges.size()==1 &&
                    native_output_fragment(*partial->native_fragment,partial->exchanges.front().port).partitioning.scope==
                        NativePartitionScope::PartialAggregate,
                    "earlier candidate must execute the actual Partial aggregate");
                const auto &next=proposal->decision.snapshot->plan().stages;
                auto final=std::find_if(next.begin(),next.end(),[&](const auto &stage) { return stage.id!=consumer &&
                    std::find(proposal->decision.revised_stages.begin(),proposal->decision.revised_stages.end(),stage.id)!=proposal->decision.revised_stages.end(); });
                if (final==next.end() || final->id==definition->plan().result_stage || !final->native_fragment)
                    throw std::runtime_error("earlier Partial did not revise an intermediate Stage");
                const auto final_region = proposal->decision.snapshot->task_base(final->id,0)->region();
                if (!nested_count_final_writer(*final) &&
                    !(sort_final && final_region && coalescible_sort_final_region(*final_region))) {
                    std::string detail;
                    if (final_region) for (const auto &node : final_region->nodes)
                        detail += " " + std::to_string(node.fragment.format_version) + "/" +
                            std::to_string(unsigned(node.fragment.partitioning.scope)) + "/" +
                            std::to_string(node.fragment.output_lineage.size());
                    throw std::runtime_error("earlier Partial must repair the actual intermediate Final mapper input: stage=" +
                        std::to_string(final->id) + " sort=" + std::to_string(sort_final) + " formats/scopes/lineages=" + detail +
                        "\n" + qe->executed_plan()->tree_string() + "\n" + describe_plan(proposal->decision.snapshot->plan(), 8192));
                }
            }
            if(partial_earlier && layer==2) {
                auto changed=proposal->base->plan();
                auto final=std::find_if(changed.stages.begin(),changed.stages.end(),[&](const auto &stage) { return stage.id==consumer; });
                check(final!=changed.stages.end() && final->native_fragment &&
                    (nested_count_final_writer(*final) || (sort_final &&
                        coalescible_sort_final_region(*proposal->base->task_base(final->id,0)->region()))),"candidate must execute the actual intermediate Final");
                if(sort_final) {
                    const auto &program=*proposal->base->task_base(consumer,0)->region();
                    check(coalescible_sort_final_region(program),"Sort Final must retain its input Sort/core/output Sort program");
                    auto missing_sort=program;missing_sort.nodes.back().fragment.format_version=39;
                    check(!coalescible_sort_final_region(missing_sort),"ordinary pipeline cannot replace the certified output Sort");
                    auto shared=program;shared.nodes[0].shared=true;
                    check(!coalescible_sort_final_region(shared),"shared evaluation cannot acquire Sort Final coalescing");
                    auto undeclared=proposal->decision.snapshot->plan();
                    for(auto &stage:undeclared.stages)if(stage.id==consumer) {
                        check(!stage.shuffle_reads.empty(),"Sort Final must declare its candidate read groups");
                        ++stage.shuffle_reads.front().boundaries.back();
                    }
                    rejects([&] { (void)make_plan_snapshot(undeclared,definition->query(),proposal->base); });
                }
                final->native_variants.push_back(*final->native_fragment);
                const auto variants=make_plan_snapshot(std::move(changed),definition->query(),proposal->base);
                const auto producer=bindings.back().producer_stage;
                check(!coalesce_shuffle_reads_to_boundaries(variants,consumer,*sources.at(producer),{0,bindings.back().buckets},definition),
                    "intermediate Final computation variants must retain the conservative plan");
            }
            const bool accept=!((scenario==1 && layer==1) || (scenario==6 && layer==2));finish(proposal,accept);
            progress=controller->resolve_shuffle_admission(accept);
        }
        check(progress.submissions.size()==1,"serial receipt must create only its next actual source Stage");
        auto stage=access.cast<const aq::ShuffleQueryStageExec>(progress.submissions[0]->stage());
        stages.push_back(stage);bindings.push_back(controller->registry()->binding_for(stage->shuffle()));
        auto &source=sources[bindings.back().producer_stage];source=selected(bindings.back(),1);
        observer->completed(bindings.back().producer_stage,source);gate->completed(bindings.back().producer_stage,source);
        if((layer==1 && scenario==1) || (layer==2 && scenario==6)) {
            observer->invalidated(source->statistics.selected.front(),"rejected serial Stage lost its selected output");gate->invalidated(source->statistics.selected.front());
            auto renewed=controller->recover_invalidated_shuffles();
            check(renewed.submissions.size()==1 && !controller->provisional_shuffle_plan(),"conservative submitted Stage must not reopen optional admission on retry");
            stages.back()=access.cast<const aq::ShuffleQueryStageExec>(renewed.submissions[0]->stage());
            source=selected(bindings.back(),2);observer->completed(bindings.back().producer_stage,source);gate->completed(bindings.back().producer_stage,source);
        }
        if(scenario==3)conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes",
            std::to_string(source->statistics.port_partitions.at({bindings.back().output_port,0}).stored_bytes*2));
        progress=controller->advance_final_plan_update();
    }
    check(progress.submissions.empty() && controller->provisional_result_plan(),"all intermediate domains must complete before the terminal decision");
    auto terminal=gate->prepare(access,controller,admission.validated_plan().snapshot(),definition->plan().result_stage,1);
    const bool terminal_accept=scenario!=4;finish(terminal,terminal_accept);
    check(installed_count==cuts-size_t(scenario==1)-size_t(scenario==4)-size_t(scenario==6),"per-Stage record set must retain every independently installed domain");
    auto result=controller->resolve_result_admission(terminal_accept,gate->result_fallback(access));
    check(result.submissions.size()==1 && gate->result_submitted(access,controller,result.submissions[0]),"serial sequence must submit one actual Result");
    controller->handoff_result_read_recovery(result.submissions[0]);const auto count=ids->ids(access,*definition)->current_id();
    for(size_t i=0;i<cuts;++i) {
        auto &source=sources.at(bindings[i].producer_stage);
        observer->invalidated(source->statistics.selected.front(),"in-flight per-Stage serial read lost");controller->invalidate_result_reads();
        source=selected(bindings[i],source->generation+1);observer->completed(bindings[i].producer_stage,source);
    }
    check(controller->advance_final_plan_update().submissions.empty() && !result.submissions[0]->future().ready() &&
        ids->ids(access,*definition)->current_id()==count,"per-Stage replacements must retain the same pending Result and source IDs");
    if(scenario==5) {
        auto failure=std::make_exception_ptr(Cancelled());producer.failure(c::PlanningFailure::export_handle(access,capture_native_materialization_failure(access,failure)));
        result.submissions[0]->deliver_ready();bool cancelled=false;
        try { (void)controller->advance_final_plan_update(); } catch(const Cancelled &) { cancelled=true; }
        check(cancelled,"serial sequence must retain native cancellation type");observer->close(failure);gate->close(failure);return;
    }
    auto value=aq::NativeMaterializationResult::from(c::qualify_native(aq::NativeMaterializationMapStats::create(bindings.back().shuffle_id,{0})));
    producer.success(value);result.submissions[0]->deliver_ready();
    check(controller->advance_final_plan_update().result && controller->is_final_plan(),"actual handler must finish the same serial Result");
    observer->close({});gate->close({});
}


// Preserve a real shared native Hash cut, rather than equating two native
// producers by canonical plan. The right row-local filter/projection keeps its
// actual output occurrences while both branches execute the same left reader.
e::PlanningRDD::Ptr shared_hash_dag_source(e::PlanningOwnerAccess &access,e::QueryExecution::Ptr qe,int shape=0) {
    auto session_scope = qe->session()->activate_query();
    check(bool(session_scope), "shared Hash DAG fixture requires its actual metrics session");
    e::PlanningBorrow<const e::joins::ShuffledHashJoinExec> join;
    qe->executed_plan()->foreach([&](const auto &node) { if(auto actual=access.cast<const e::joins::ShuffledHashJoinExec>(node))join=actual; });
    check(bool(join),"shared DAG fixture requires its actual ShuffledHashJoin");
    std::vector<e::PlanningBorrow<const e::exchange::ShuffleExchangeExec>> left,right;
    join->left()->foreach([&](const auto &node) { if(auto cut=access.cast<const e::exchange::ShuffleExchangeExec>(node))left.push_back(cut); });
    join->right()->foreach([&](const auto &node) { if(auto cut=access.cast<const e::exchange::ShuffleExchangeExec>(node))right.push_back(cut); });
    check(left.size()==2 && right.size()==2,"shared DAG fixture must retain both two-cut branches");
    // Physical preparation can remove logical aliases. Match the exact
    // source occurrences by position in the two original inner Hash cuts.
    const auto left_columns=left.back()->output();
    const auto right_columns=right.back()->output();
    check(left_columns.size()==2 && right_columns.size()==2,"shared DAG fixture lost a source field");
    const auto common=shape?left.front():left.back(),replaced=shape?right.front():right.back();
    const auto actual_left=common->output(),actual_right=replaced->output();
    const auto source_column=[&](size_t ordinal) {
        auto found=std::find_if(actual_left.begin(),actual_left.end(),[&](const auto &column) { return column->expr_id()==left_columns.at(ordinal)->expr_id(); });
        if (found==actual_left.end())
            throw std::runtime_error("shared Hash reader lost its actual input occurrence: shape=" +
                std::to_string(shape) + " required=" + left_columns.at(ordinal)->tree_string() + "\nleft:\n" +
                common->tree_string() + "\nright:\n" + replaced->tree_string());return *found;
    };
    e::SparkPlan::Ptr filtered=common;
    if(!shape)filtered=make<e::FilterExec>(make<c::And>(make<c::IsNotNull>(source_column(0)),make<c::IsNotNull>(source_column(1))),common);
    const auto filtered_output=filtered->output();
    e::ProjectExec::NamedList aliases;
    for(const auto &column:actual_right) {
        auto found=std::find_if(right_columns.begin(),right_columns.end(),[&](const auto &input) { return input->expr_id()==column->expr_id(); });
        check(found!=right_columns.end(),"shared DAG right output is not an original bound occurrence");
        const auto source_id=source_column(size_t(found-right_columns.begin()))->expr_id();
        const auto input=std::find_if(filtered_output.begin(),filtered_output.end(),[&](const auto &field) {
            return field->expr_id()==source_id;
        });
        check(input!=filtered_output.end(),"shared DAG filter lost the mapped left output");
        check(!(*input)->nullable() || column->nullable(),"shared DAG alias cannot claim an unproved non-NULL field");
        const auto occurrence=(*input)->with_nullability(column->nullable());
        auto alias=make<c::Alias>(occurrence,column->name(),column->expr_id(),column->qualifier(),
            std::optional<c::Metadata>(column->metadata()));
        if (!alias->to_attribute()->fast_equals(*column))
            throw std::runtime_error("shared DAG alias changed its actual type/identity: shape=" + std::to_string(shape) +
                " alias=" + alias->to_attribute()->tree_string() + " expected=" + column->tree_string() +
                " alias nullable=" + std::to_string(alias->nullable()) + " expected nullable=" + std::to_string(column->nullable()));
        aliases.push_back(alias);
    }
    auto projected=make<e::ProjectExec>(aliases,filtered);projected->set_logical_link(replaced->logical_link());
    e::SparkPlan::Ptr replacement=projected;
    if (shape==2) {
        // B(S) must have an independent writer even when S already routes by
        // the join key. AQE removes an equivalent explicit repartition here.
        replacement=make<e::exchange::ShuffleExchangeExec>(replaced->output_partitioning(),projected,
            e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL);
        replacement->set_logical_link(replaced->logical_link());
    }
    auto plan=qe->executed_plan()->transform_down([&](const e::SparkPlan::Ptr &node)->std::optional<e::SparkPlan::Ptr> {
        return node==replaced?std::optional<e::SparkPlan::Ptr>(replacement):std::nullopt;
    });
    const auto options=qe->session()->native_batch_preparation_options();check(bool(options),"shared DAG lost its native preparation profile");
    e::validate_native_batch_preparation_output(plan,*options);plan->bind_rdd_backend(qe->session()->native_rdd_backend());
    return make<e::SQLPlanningRDD>(plan->execute(),*qe->session()->sql_conf());
}

// Actual source/registry DAG events with synthetic selected manifests. This
// fixture does not execute payloads; the network matrix below owns that proof.
void source_hash_dag_boundaries(e::PlanningOwnerAccess &access,const NativeRDDExecution &lowered,
        e::QueryExecution::Ptr qe,int scenario,e::PlanningRDD::Ptr actual_source={}) {
    const auto session_scope = qe->session()->activate_query();
    namespace aq=e::adaptive;
    if(!actual_source)actual_source=qe->to_rdd();
    auto definition=CompiledQuery(lowered.query).bind_execution("source-dag-"+std::to_string(lowered.query.stages.size())+"-"+std::to_string(scenario)).plan;
    auto ids=NativeAQEControllerContext::create(access,lowered.query.validation);
    auto controller=make_native_adaptive_spark_plan(access,lowered,actual_source->region(),
        make<aq::AdaptiveExecutionContext>(qe->session(),qe),definition,*ids,{},
        make<ChainMetadataServices>(make_native_row_adaptive_plan_services(access,qe)),actual_source);
    bool branched=false;
    for(const auto &stage:definition->plan().stages) {
        std::set<uint32_t> parents;
        for(const auto &task:stage.tasks)for(const auto &input:task.inputs)if(input.producer)parents.insert(input.producer->stage_id);
        branched|=parents.size()>1;
    }
    check(branched,"DAG fixture lost its actual distributed branches");
    auto gate=make_native_coalesced_revision_driver_factory()(access,controller,definition);controller->enable_result_admission();
    c::PlanningFailure::Ptr closed;
    try { throw std::runtime_error("DAG fixture closed"); } catch(...) { closed=c::PlanningFailure::capture_current(access); }
    auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),closed);
    auto producer=aq::MaterializationProducerGuard::create(access,outcome);
    using Capture=std::tuple<aq::MaterializationOutcome::Ptr>;
    auto handler=aq::ResultQueryStageExec::Handler::make(access,Capture{outcome},
        +[](e::PlanningOwnerAccess &,const Capture &capture,e::SparkPlan::Ptr) { return aq::MaterializationFuture(std::get<0>(capture)); });
    auto observer=make_native_source_shuffle_query_stage_observer(access,controller->registry(),
        [](auto,auto) { return std::make_unique<RecoveryMetadataOwner>(); })(definition,{});
    std::map<uint32_t,Borrow<aq::ShuffleQueryStageExec>> stages;
    std::map<uint32_t,NativeShuffleQueryStageBinding> bindings;
    std::map<uint32_t,std::shared_ptr<const Materialization>> sources;
    const auto remember=[&](const auto &progress) {
        for(const auto &record:progress.submissions) {
            auto stage=access.cast<const aq::ShuffleQueryStageExec>(record->stage());
            check(bool(stage),"DAG frontier unexpectedly created Result before its gate");
            auto binding=controller->registry()->binding_for(stage->shuffle());stages[binding.producer_stage]=stage;bindings[binding.producer_stage]=binding;
        }
    };
    const auto selected=[&](uint32_t id,uint64_t generation) {
        const auto &binding=bindings.at(id);auto value=std::make_shared<Materialization>();value->generation=generation;
        std::vector<ResultManifest> manifests;
        for(const auto &stage:definition->plan().stages)if(stage.id==id)for(const auto &task:stage.tasks) {
            ResultManifest manifest{{definition->query(),id,task.id,uint32_t(generation-1)},{}};
            for(uint32_t bucket=0;bucket<binding.buckets;++bucket)
                manifest.outputs.push_back({bucket,"/tmp/source-dag-"+std::to_string(id)+"-"+std::to_string(task.id)+"-"+std::to_string(bucket),1,10,binding.output_port});
            value->blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));manifests.push_back(std::move(manifest));
        }
        value->statistics=summarize_stage(definition->plan(),definition->query(),definition->sha256(),id,manifests);
        return std::shared_ptr<const Materialization>(value);
    };
    const auto complete=[&](uint32_t id,uint64_t generation) {
        auto source=selected(id,generation);sources[id]=source;observer->completed(id,source);gate->completed(id,source);
    };
    const auto reject_gate=[&](uint32_t id) {
        auto candidate=gate->prepare(access,controller,definition,id,1);
        if(candidate)gate->finish(access,controller,definition,candidate->decision.snapshot,false);
        auto receipt=gate->take_result_admission();check(receipt && !*receipt && !gate->take_result_admission(),"DAG gate needs its own one-shot rejection");
        auto progress=controller->resolve_shuffle_admission(false);
        remember(progress);
        // As in the network action, drain completions left in the queue by
        // this receipt before waiting for another native Stage event.
        auto resumed=controller->advance_final_plan_update();
        remember(resumed);
        check(!resumed.result,"a sibling receipt cannot complete the Result");
        progress.submissions.insert(progress.submissions.end(), resumed.submissions.begin(), resumed.submissions.end());
        return progress;
    };
    auto progress=controller->begin_final_plan_update(handler);remember(progress);
    check(progress.submissions.size()==2,"both ready Hash branches must be submitted in the original DFS pass");
    const auto roots=bindings;
    for(const auto &root:roots)complete(root.first,1);
    progress=controller->advance_final_plan_update();remember(progress);
    check(bool(controller->provisional_shuffle_plan()),"DAG needs its intermediate sibling barriers");
    const auto first=controller->registry()->binding_for(access.cast<const e::exchange::ShuffleExchangeLike>(controller->conservative_shuffle_plan())).producer_stage;
    std::set<uint32_t> siblings;
    for(const auto &stage:definition->plan().stages)if(stage.id!=definition->plan().result_stage && !roots.count(stage.id)) {
        std::set<uint32_t> parents;for(const auto &task:stage.tasks)for(const auto &input:task.inputs)if(input.producer)parents.insert(input.producer->stage_id);
        if(parents.size()==1 && roots.count(*parents.begin()))siblings.insert(stage.id);
    }
    check(siblings.size()==2 && siblings.count(first),"DAG fixture lost its two actual sibling consumers");
    const auto other=*std::find_if(siblings.begin(),siblings.end(),[&](auto id) { return id!=first; });
    check(controller->has_pending_shuffle_admission(other),"the same source pass must retain both sibling admission candidates");
    const auto old_ids=ids->ids(access,*definition)->current_id();
    check(!gate->prepare(access,controller,definition,other,1) && !gate->take_result_admission() &&
        ids->ids(access,*definition)->current_id()==old_ids && controller->has_pending_shuffle_admission(first),
        "a later sibling cannot consume the source prefix or allocate an ID through the wrong native fence");
    uint32_t ancestor=0;
    for(const auto &stage:definition->plan().stages)if(stage.id==first)
        for(const auto &task:stage.tasks)for(const auto &input:task.inputs)if(input.producer)ancestor=input.producer->stage_id;
    check(roots.count(ancestor),"first sibling must retain its exact upstream binding");
    if(scenario==1) {
        const auto old=sources.at(ancestor);std::optional<uint32_t> healthy;
        for(const auto &entry:roots)if(entry.first!=ancestor)healthy=entry.first;
        aq::ShuffleQueryStageExec::MapStatsPtr published_stats;if(healthy)published_stats=stages.at(*healthy)->map_stats();
        observer->invalidated(old->statistics.selected.front(),"DAG pending sibling source lost");gate->invalidated(old->statistics.selected.front());
        progress=controller->recover_invalidated_shuffles();remember(progress);
        check(!progress.submissions.empty(),"invalidated visible root must get a fresh actual source Stage");
        for(const auto &record:progress.submissions)check(controller->registry()->binding_for(access.cast<const aq::ShuffleQueryStageExec>(record->stage())->shuffle()).producer_stage==ancestor,
            "one branch recovery recreated an unrelated sibling root");
        if(healthy)check(stages.at(*healthy)->map_stats()==published_stats,"pending recovery changed a healthy sibling publication");
        complete(ancestor,2);remember(controller->advance_final_plan_update());
        while(auto pending=controller->provisional_shuffle_plan()) {
            const auto id=controller->registry()->binding_for(access.cast<const e::exchange::ShuffleExchangeLike>(pending)).producer_stage;
            (void)reject_gate(id);
        }
    } else {
        progress=reject_gate(first);
        check(progress.submissions.size()==1 && ids->ids(access,*definition)->current_id()==old_ids+1,
            "the first sibling Stage must be created only after its own receipt");
        check(controller->registry()->binding_for(access.cast<const aq::ShuffleQueryStageExec>(progress.submissions[0]->stage())->shuffle()).producer_stage==first,
            "source DFS order changed after a later native sibling fence");
        progress=reject_gate(other);
        check(progress.submissions.size()==1 && ids->ids(access,*definition)->current_id()==old_ids+2,
            "the later sibling needs its own receipt after the source prefix settles");
    }
    for (auto id:siblings) if (!stages.count(id)) {
        std::string submitted;
        for (const auto &entry:stages) submitted += " " + std::to_string(entry.first);
        throw std::runtime_error("DAG sibling was omitted after admission: scenario=" + std::to_string(scenario) +
            " shared=" + std::to_string(bool(actual_source && actual_source!=qe->to_rdd())) +
            " first=" + std::to_string(first) + " other=" + std::to_string(other) + " missing=" +
            std::to_string(id) + " submitted=" + submitted + "\n" + controller->executed_plan()->tree_string() +
            "\noriginal:\n" + actual_source->region()->tree_string());
    }
    complete(first,1);remember(controller->advance_final_plan_update());
    if(scenario==2) {
        auto old=sources.at(ancestor);observer->invalidated(old->statistics.selected.front(),"DAG hidden ancestor lost");gate->invalidated(old->statistics.selected.front());
        const auto healthy=stages.at(other)->outcome();const auto count=ids->ids(access,*definition)->current_id();
        check(controller->recover_invalidated_shuffles().submissions.empty() && stages.at(other)->outcome()==healthy &&
            ids->ids(access,*definition)->current_id()==count,"hidden loss must preserve healthy/running DAG siblings");
        complete(ancestor,old->generation+1);
    }
    complete(other,1);remember(controller->advance_final_plan_update());
    while(auto pending=controller->provisional_shuffle_plan()) {
        const auto id=controller->registry()->binding_for(access.cast<const e::exchange::ShuffleExchangeLike>(pending)).producer_stage;
        (void)reject_gate(id);
    }
    std::vector<uint32_t> remaining;
    for(const auto &entry:bindings)if(!sources.count(entry.first))remaining.push_back(entry.first);
    check(remaining.size()==1,"DAG must create one real Join/Partial Hash producer after both branches publish");
    complete(remaining.front(),1);remember(controller->advance_final_plan_update());
    check(bool(controller->provisional_result_plan()),"DAG Result must await its unique terminal admission");
    auto candidate=gate->prepare(access,controller,definition,definition->plan().result_stage,1);
    check(candidate && candidate->sources.size()==1 && candidate->changed_computations.empty(),"DAG terminal must use only its actual selected outer Hash");
    if(scenario==4) {
        auto stale=candidate->decision.snapshot;auto old=sources.at(ancestor);
        observer->invalidated(old->statistics.selected.front(),"DAG ancestor lost during terminal admission");gate->invalidated(old->statistics.selected.front());
        check(controller->recover_invalidated_shuffles().submissions.empty(),"healthy DAG output must not recreate historical ancestors");
        rejects([&] { gate->finish(access,controller,definition,stale,true); });complete(ancestor,old->generation+1);
        candidate=gate->prepare(access,controller,definition,definition->plan().result_stage,1);
    }
    AdaptivePlanState admission(definition);const AdaptivePlanState::CurrentMaterialization lookup=[&](uint32_t id) {
        auto found=sources.find(id);return found==sources.end()?std::shared_ptr<const Materialization>{}:found->second;
    };
    auto prepared=admission.prepare_source_revision(*candidate,lookup,[](const auto &) { return true; });
    check(bool(prepared),"DAG terminal revision must retain native admission fences");admission.commit_revision(std::move(*prepared),[](const auto &) {},lookup);
    gate->finish(access,controller,definition,candidate->decision.snapshot,true);
    auto receipt=gate->take_result_admission();check(receipt && *receipt && !gate->take_result_admission(),"DAG terminal needs one exact installed receipt");
    auto result=controller->resolve_result_admission(true,gate->result_fallback(access));
    check(result.submissions.size()==1 && gate->result_submitted(access,controller,result.submissions[0]),"DAG must submit only one real Result");
    controller->handoff_result_read_recovery(result.submissions[0]);const auto count=ids->ids(access,*definition)->current_id();
    if(scenario==3 || scenario==5)for(const auto &entry:bindings) {
        auto old=sources.at(entry.first);observer->invalidated(old->statistics.selected.front(),"DAG in-flight Result read lost");controller->invalidate_result_reads();
        auto replacement=selected(entry.first,old->generation+1);sources[entry.first]=replacement;observer->completed(entry.first,replacement);
    }
    check(controller->advance_final_plan_update().submissions.empty() && ids->ids(access,*definition)->current_id()==count &&
        !result.submissions[0]->future().ready(),"DAG replacements must preserve the same Result Future and source IDs");
    if(scenario==5) {
        auto failure=std::make_exception_ptr(Cancelled());producer.failure(c::PlanningFailure::export_handle(access,capture_native_materialization_failure(access,failure)));
        result.submissions[0]->deliver_ready();bool cancelled=false;
        try { (void)controller->advance_final_plan_update(); } catch(const Cancelled &) { cancelled=true; }
        check(cancelled,"DAG cancellation must preserve its native type");observer->close(failure);gate->close(failure);return;
    }
    auto value=aq::NativeMaterializationResult::from(c::qualify_native(aq::NativeMaterializationMapStats::create(bindings.at(remaining.front()).shuffle_id,{0})));
    producer.success(value);result.submissions[0]->deliver_ready();
    check(controller->advance_final_plan_update().result && controller->is_final_plan(),"only the actual DAG Result handler may publish success");
    observer->close({});gate->close({});
}

// Nested shared cuts without source cache reuse, including J(S, B(S)) where
// a renewed visible S coexists with its exact retired occurrence inside B.
void source_shared_alias_boundaries(e::PlanningOwnerAccess &access,const NativeRDDExecution &lowered,
        e::QueryExecution::Ptr qe,e::PlanningRDD::Ptr source,bool mixed) {
    const auto session_scope = qe->session()->activate_query();
    namespace aq=e::adaptive;
    auto definition=CompiledQuery(lowered.query).bind_execution(mixed?"shared-mixed":"shared-nested").plan;
    auto ids=NativeAQEControllerContext::create(access,lowered.query.validation);
    auto controller=make_native_adaptive_spark_plan(access,lowered,source->region(),
        make<aq::AdaptiveExecutionContext>(qe->session(),qe),definition,*ids,{},
        make<ChainMetadataServices>(make_native_row_adaptive_plan_services(access,qe)),source);
    auto gate=make_native_coalesced_revision_driver_factory()(access,controller,definition);controller->enable_result_admission();
    c::PlanningFailure::Ptr closed;
    try { throw std::runtime_error("shared alias fixture closed"); } catch(...) { closed=c::PlanningFailure::capture_current(access); }
    auto outcome=aq::MaterializationOutcome::from_signal(access,aq::NativeMaterializationSignal::create(),closed);
    auto producer=aq::MaterializationProducerGuard::create(access,outcome);
    using Capture=std::tuple<aq::MaterializationOutcome::Ptr>;
    auto handler=aq::ResultQueryStageExec::Handler::make(access,Capture{outcome},
        +[](e::PlanningOwnerAccess &,const Capture &capture,e::SparkPlan::Ptr) { return aq::MaterializationFuture(std::get<0>(capture)); });
    auto observer=make_native_source_shuffle_query_stage_observer(access,controller->registry(),
        [](auto,auto) { return std::make_unique<RecoveryMetadataOwner>(); })(definition,{});
    std::map<uint32_t,Borrow<aq::ShuffleQueryStageExec>> stages;
    std::map<uint32_t,aq::MaterializationOutcome::Ptr> settled;
    std::map<uint32_t,std::shared_ptr<const Materialization>> sources;
    const auto remember=[&](const auto &progress) {
        for(const auto &record:progress.submissions) {
            auto stage=access.cast<const aq::ShuffleQueryStageExec>(record->stage());
            check(bool(stage),"shared alias fixture bypassed Result admission");
            stages[controller->registry()->binding_for(stage->shuffle()).producer_stage]=stage;
        }
    };
    const auto complete=[&](uint32_t id) {
        const auto binding=controller->registry()->binding_for(stages.at(id)->shuffle());
        auto value=std::make_shared<Materialization>();value->generation=sources.count(id)?sources.at(id)->generation+1:1;
        std::vector<ResultManifest> manifests;
        for(const auto &stage:definition->plan().stages)if(stage.id==id)for(const auto &task:stage.tasks) {
            ResultManifest manifest{{definition->query(),id,task.id,uint32_t(value->generation-1)},{}};
            const auto root=fs::path("/tmp/shared-alias")/remote_task_key(manifest.identity);
            for (uint32_t bucket=0;bucket<binding.buckets;++bucket)
                manifest.outputs.push_back({bucket,root/output_file_name(binding.output_port,bucket),1,10,binding.output_port});
            value->blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));manifests.push_back(std::move(manifest));
        }
        value->statistics=summarize_stage(definition->plan(),definition->query(),definition->sha256(),id,manifests);
        sources[id]=value;observer->completed(id,value);gate->completed(id,value);settled[id]=stages.at(id)->outcome();
    };
    std::map<uint32_t,std::set<uint32_t>> children;
    for(const auto &stage:definition->plan().stages)for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
        if(input.producer)children[input.producer->stage_id].insert(stage.id);
    uint32_t shared=0,branch=0;
    if(mixed) {
        for(const auto &entry:children)if(entry.second.size()==2) {
            shared=entry.first;
            for(auto child:entry.second)if(child!=definition->plan().result_stage) {
                const auto &stage=*std::find_if(definition->plan().stages.begin(),definition->plan().stages.end(),[&](const auto &stage) { return stage.id==child; });
                std::set<uint32_t> parents;for(const auto &task:stage.tasks)for(const auto &input:task.inputs)if(input.producer)parents.insert(input.producer->stage_id);
                if(parents==std::set<uint32_t>{shared})branch=child;
            }
        }
        check(shared && branch,"mixed shared fixture needs its actual S and B(S) dependency edges");
    }
    bool invalidated=false;remember(controller->begin_final_plan_update(handler));
    for(int turn=0;turn<16 && !controller->provisional_result_plan();++turn) {
        if(mixed && !invalidated && stages.count(branch)) {
            const auto healthy=stages.at(branch)->outcome();auto old=sources.at(shared);
            auto retired=stages.at(shared);const auto before=ids->ids(access,*definition)->current_id();
            observer->invalidated(old->statistics.selected.front(),"visible and hidden shared source lost");gate->invalidated(old->statistics.selected.front());
            remember(controller->recover_invalidated_shuffles());
            check(stages.at(branch)->outcome()==healthy && stages.at(shared)->outcome()!=retired->outcome() &&
                ids->ids(access,*definition)->current_id()==before+1,"mixed recovery must renew only visible S and retain B's actual outcome");
            invalidated=true;
        }
        for(const auto &entry:stages)if(!settled.count(entry.first) || settled.at(entry.first)!=entry.second->outcome())complete(entry.first);
        remember(controller->advance_final_plan_update());
        while(auto pending=controller->provisional_shuffle_plan()) {
            const auto id=controller->registry()->binding_for(access.cast<const e::exchange::ShuffleExchangeLike>(pending)).producer_stage;
            auto candidate=gate->prepare(access,controller,definition,id,1);
            if(candidate)gate->finish(access,controller,definition,candidate->decision.snapshot,false);
            const auto receipt=gate->take_result_admission();check(receipt && !*receipt,"shared alias intermediate must retain its original Task domain");
            remember(controller->resolve_shuffle_admission(false));
        }
    }
    check(controller->provisional_result_plan() && (!mixed || invalidated),"shared alias graph did not reach its actual terminal gate");
    auto candidate=gate->prepare(access,controller,definition,definition->plan().result_stage,1);
    if(candidate)gate->finish(access,controller,definition,candidate->decision.snapshot,false);
    const auto receipt=gate->take_result_admission();check(receipt && !*receipt,"shared alias Result must consume its conservative receipt");
    auto result=controller->resolve_result_admission(false,gate->result_fallback(access));
    check(result.submissions.size()==1 && gate->result_submitted(access,controller,result.submissions[0]),"shared alias graph must submit one authenticated Result");
    controller->handoff_result_read_recovery(result.submissions[0]);
    auto value=aq::NativeMaterializationResult::from(c::qualify_native(aq::NativeMaterializationMapStats::create(0,{0})));
    producer.success(value);result.submissions[0]->deliver_ready();
    check(controller->advance_final_plan_update().result && controller->is_final_plan(),"shared alias Result must settle only from its original handler");
    observer->close({});gate->close({});
}

// Hold back one producer until the first completion reaches the planning owner.
// The next completion cannot enter that owner until the first turn has returned.
struct BroadcastInputOrder {
    uint32_t probe, build;
    bool build_first;
    std::atomic<bool> first_completed{false};
    e::PlanningObjectIdentity candidate;
    std::optional<e::adaptive::BroadcastReview> review;
    std::weak_ptr<const ExecutionPlanSnapshot> reviewed_graph;
    std::string base_digest, proposed_digest, followup_digest;
    std::weak_ptr<const ExecutionPlanSnapshot> followup_graph;
    bool followup_settled=false;
    bool closed_pending=false, released=false;
    bool pending=false, checked_prepare=false, checked_stale=false, checked_receipt=false, checked_result=false;
    BroadcastInputOrder(uint32_t left,uint32_t right,bool right_first)
        : probe(left),build(right),build_first(right_first) {}
    bool ready(uint32_t stage) const {
        return stage!=(build_first ? probe : build) || first_completed.load();
    }
};
struct NaturalBroadcastObservation {
    uint32_t probe_stage, build_stage;
    std::string digest;
    bool bound=false, probe_published=false, build_published=false;
};
struct CoalescedDriverFacts {
    std::optional<NaturalBroadcastObservation> natural;
    bool check_trace_disabled=false;
    bool omit_review=false;
    bool dense_probe=false;
    std::shared_ptr<BroadcastInputOrder> order;
    size_t jobs=0, proposals=0, installed=0, results=0, submitted=0, rejected=0, closed=0;
    uint32_t result_stage=0;
    bool verify_distinct_reads=false;
    bool verify_position_proof=false;
    size_t distinct_read_checks=0;
    bool final=false;
    bool reject_broadcast=false;
    bool reject_skew_join=false;
    bool reject_second_graph=false;
    bool reject_live_broadcast_graph=false;
    bool result_has_broadcast=false;
    bool result_has_left_broadcast=false;
    bool result_has_cross_broadcast=false;
    bool result_has_semi_broadcast=false;
    bool result_has_projected_local_probe=false;
    bool result_has_anti_broadcast=false;
    bool result_has_shuffled_hash=false;
    std::optional<bool> result_hash_build_left;
    bool result_has_sort_merge=false;
    bool result_has_left_outer_build_left=false;
    bool result_has_right_outer_build_right=false;
    bool result_has_skew_cross=false;
    bool result_has_projected_skew_join=false;
    bool result_has_sorted_skew_merge=false;
    bool result_has_sort_aggregate=false;
    size_t broadcast_rejections=0;
    size_t skew_rejections=0;
    std::exception_ptr error;
    e::PlanningObjectIdentity result_identity;
    std::vector<std::shared_ptr<const Materialization>> generations;
    std::vector<TaskIdentity> invalidated;
    std::shared_ptr<const ExecutionPlanSnapshot> admitted;
    std::vector<std::pair<std::shared_ptr<const ExecutionPlanSnapshot>,std::shared_ptr<const ExecutionPlanSnapshot>>> installations;
    std::vector<std::shared_ptr<const ExecutionPlanSnapshot>> graph_installations;
    enum class LeftStrategy { Other, SortMerge, HashBuildLeft };
    std::vector<LeftStrategy> graph_left_strategies;
};
class RecordedCoalescedRevision final : public NativeAdaptiveRevisionDriver {
public:
    RecordedCoalescedRevision(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base,std::shared_ptr<CoalescedDriverFacts> facts,
            NativeAdaptiveRevisionDriverFactory revision_factory=make_native_coalesced_revision_driver_factory())
        : next_(revision_factory(access,controller,std::move(base))),
          controller_(access.export_root(controller)),facts_(std::move(facts)) {}
    bool needs_result_admission() const override { return next_->needs_result_admission(); }
    void set_replanning_enabled(bool enabled) override { next_->set_replanning_enabled(enabled); }
    void completed(uint32_t stage,std::shared_ptr<const Materialization> source) override {
        auto order=facts_->order;
        if (order && order->checked_receipt && (stage==order->probe || stage==order->build)) {
            check(stage==order->probe && facts_->submitted==1 && !order->pending &&
                facts_->invalidated.size()==1 && facts_->invalidated.front().stage_id==stage &&
                order->reviewed_graph.lock()==facts_->admitted,
                "only a repaired probe may complete again after the broadcast receipt");
        } else if (order && (stage==order->probe || stage==order->build)) {
            auto access=e::CurrentAccess::get();
            auto plan=access.borrow(controller_);
            const auto &partitions=source->statistics.port_partitions;
            const auto nonempty=std::count_if(partitions.begin(),partitions.end(),[](const auto &p) {
                return p.second.stored_bytes!=0;
            });
            check(partitions.size()==4 && (stage==order->probe ? nonempty==(facts_->dense_probe?4:1) : nonempty>=2),
                "ordered join has unexpected probe density or sparse build");
            const bool first=!order->first_completed.load();
            check((stage==(order->build_first ? order->build : order->probe))==first,
                "unexpected broadcast input completion order");
            const auto candidate=plan->provisional_replan_plan();
            const bool broadcast=candidate && candidate->exists([&](const auto &node) {
                return bool(access.cast<const e::joins::BroadcastHashJoinExec>(node));
            });
            if (broadcast!=(!first && order->build_first) || (first && candidate))
                throw std::runtime_error("unexpected input candidate: "+(candidate ? candidate->tree_string() : "none"));
            if (candidate) {
                order->pending=true;
                order->candidate=access.identity_key(candidate);
            }
            if (first) {
                plan->executed_plan()->foreach([&](const auto &node) {
                    auto input=access.cast<const e::adaptive::ShuffleQueryStageExec>(node);
                    if (!input) return;
                    auto id=plan->registry()->binding_for(input->shuffle()).producer_stage;
                    if (id==order->probe) probe_=access.export_root(input);
                    if (id==order->build) build_=access.export_root(input);
                });
                check(probe_ && build_,"ordered fixture needs both original Shuffle stages");
                order->first_completed.store(true);
            }
            check_visibility(!first && !order->build_first,!first && order->build_first);
            if (broadcast) {
                // The second event is queued but has not advanced the planning owner.
                evidence_=e::adaptive::late_probe_policy(*plan->input_plan(),*candidate,
                    *plan->context()->session()->sql_conf());
                evidence_.inputs_bound=e::adaptive::late_probe_inputs_match(plan->executed_plan(),candidate,
                    access.borrow(probe_),access.borrow(build_));
                if (!evidence_.inputs_bound)
                    throw std::runtime_error("unmatched broadcast inputs: "+plan->executed_plan()->tree_string()+
                        " pending: "+candidate->tree_string());
                evidence_.probe_published=access.borrow(probe_)->is_materialized();
                evidence_.build_published=access.borrow(build_)->is_materialized();
            }
        }
        if(stage!=facts_->result_stage)facts_->generations.push_back(source);
        if(facts_->submitted) {
            auto access=e::CurrentAccess::get();
            check(access.matches_identity(facts_->result_identity,access.borrow(controller_)->executed_plan()),
                "native recovery replaced the pending source Result Stage");
        }
        next_->completed(stage,std::move(source));
    }
    void invalidated(const TaskIdentity &id) override { facts_->invalidated.push_back(id);next_->invalidated(id); }
    bool result_submitted(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr controller,
            e::adaptive::StageMaterializationSubmission::Ptr record) override {
        if (facts_->order) {
            check_visibility(true,true);
            facts_->order->checked_result=true;
        }
        const bool supported=next_->result_submitted(access,controller,record);
        facts_->result_has_broadcast=record->stage()->plan()->exists([&](const auto &node) {
            return bool(access.cast<const e::joins::BroadcastHashJoinExec>(node));
        });
        facts_->result_has_projected_local_probe=record->stage()->plan()->exists([&](const auto &node) {
            const auto join=access.cast<const e::joins::BroadcastHashJoinExec>(node);
            if (!join) return false;
            const auto probe=join->build_side()==c::BuildLeft ? join->right() : join->left();
            const auto project=access.cast<const e::ProjectExec>(probe);
            const auto read=project ? access.cast<const e::adaptive::AQEShuffleReadExec>(project->child()) : nullptr;
            return read && read->is_local_read();
        });
        facts_->result_has_left_broadcast=record->stage()->plan()->exists([&](const auto &node) {
            const auto join = access.cast<const e::joins::BroadcastHashJoinExec>(node);
            return join && join->build_side() == c::BuildLeft;
        });
        facts_->result_has_cross_broadcast=record->stage()->plan()->exists([&](const auto &node) {
            const auto join=access.cast<const e::joins::BroadcastHashJoinExec>(node);
            return join && access.cast<const c::Cross>(join->join_type());
        });
        facts_->result_has_semi_broadcast=record->stage()->plan()->exists([&](const auto &node) {
            const auto join=access.cast<const e::joins::BroadcastHashJoinExec>(node);
            return join && access.cast<const c::LeftSemi>(join->join_type());
        });
        facts_->result_has_anti_broadcast=record->stage()->plan()->exists([&](const auto &node) {
            const auto join=access.cast<const e::joins::BroadcastHashJoinExec>(node);
            return join && !join->is_null_aware_anti_join() && access.cast<const c::LeftAnti>(join->join_type());
        });
        facts_->result_has_sort_merge=record->stage()->plan()->exists([&](const auto &node) {
            return bool(access.cast<const e::joins::SortMergeJoinExec>(node));
        });
        facts_->result_has_shuffled_hash=record->stage()->plan()->exists([&](const auto &node) {
            const auto join=access.cast<const e::joins::ShuffledHashJoinExec>(node);
            if (join) facts_->result_hash_build_left=join->build_side()==c::BuildLeft;
            return bool(join);
        });
        facts_->result_has_left_outer_build_left=record->stage()->plan()->exists([&](const auto &node) {
            const auto join=access.cast<const e::joins::ShuffledHashJoinExec>(node);
            return join && join->build_side()==c::BuildLeft && access.cast<const c::LeftOuter>(join->join_type());
        });
        facts_->result_has_right_outer_build_right=record->stage()->plan()->exists([&](const auto &node) {
            const auto join=access.cast<const e::joins::ShuffledHashJoinExec>(node);
            return join && join->build_side()==c::BuildRight && access.cast<const c::RightOuter>(join->join_type());
        });
        if (const auto output=access.cast<const e::ProjectExec>(record->stage()->plan())) {
            const auto join=access.cast<const e::joins::ShuffledHashJoinExec>(output->child());
            if (join && join->is_skew_join()) {
                const auto projected_read=[&](e::SparkPlan::Ptr child) {
                    const auto project=access.cast<const e::ProjectExec>(child);
                    return project && access.cast<const e::adaptive::AQEShuffleReadExec>(project->child());
                };
                facts_->result_has_projected_skew_join=projected_read(join->left()) && projected_read(join->right());
            }
        }
        facts_->result_has_skew_cross=record->stage()->plan()->exists([&](const auto &node) {
            const auto join=access.cast<const e::joins::ShuffledHashJoinExec>(node);
            return join && join->is_skew_join() && access.cast<const c::Cross>(join->join_type());
        });
        facts_->result_has_sorted_skew_merge=record->stage()->plan()->exists([&](const auto &node) {
            const auto join=access.cast<const e::joins::SortMergeJoinExec>(node);
            if (!join || !join->is_skew_join() || !access.cast<const c::Inner>(join->join_type())) return false;
            const auto reads_below_sort=[&](auto child) {
                const auto sort=access.cast<const e::SortExec>(child);
                if (!sort || sort->global()) return false;
                auto input=sort->child();
                if (const auto projection=access.cast<const e::ProjectExec>(input)) input=projection->child();
                return bool(access.cast<const e::adaptive::AQEShuffleReadExec>(input));
            };
            return reads_below_sort(join->left()) && reads_below_sort(join->right());
        });
        facts_->result_has_sort_aggregate=record->stage()->plan()->exists([&](const auto &node) {
            return bool(access.cast<const e::aggregate::SortAggregateExec>(node));
        });
        ++facts_->submitted;facts_->result_identity=access.identity_key(record->stage());
        return supported;
    }
    std::optional<bool> take_result_admission() override {
        auto receipt=next_->take_result_admission();
        if (receipt && !*receipt) ++facts_->rejected;
        auto order=facts_->order;
        if (receipt && order && order->build_first && order->checked_stale && !order->checked_receipt) {
            auto access=e::CurrentAccess::get();
            const auto candidate=access.borrow(controller_)->provisional_replan_plan();
            check(candidate && access.matches_identity(order->candidate,candidate) &&
                *receipt==!facts_->reject_broadcast,"broadcast receipt did not settle the original candidate");
            check_visibility(false,true);
            order->checked_receipt=true;
            clear_candidate(*order);
        } else if (receipt && order && !order->followup_digest.empty() && !order->followup_settled) {
            auto access=e::CurrentAccess::get();
            check(!*receipt && access.matches_identity(order->candidate,
                access.borrow(controller_)->provisional_replan_plan()),"dense follow-up was not rejected");
            check_visibility(true,true);
            order->followup_settled=true;
            clear_candidate(*order);
        }
        return receipt;
    }
    e::SparkPlan::Ptr result_fallback(e::PlanningOwnerAccess &access) const override { return next_->result_fallback(access); }
    std::unique_ptr<SourceAdaptiveRevision> prepare(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base,uint32_t stage,uint32_t parallelism) override {
        if (stage==base->plan().result_stage && !facts_->submitted) {
            check((controller->provisional_result_plan() || controller->provisional_replan_plan()) &&
                !access.cast<const e::adaptive::ResultQueryStageExec>(controller->executed_plan()),
                "Result handler was submitted before native admission");
        }
        if(facts_->admitted)check(base==facts_->admitted,"source prepare must follow the latest exact installed snapshot");
        auto order=facts_->order;
        if (order && stage==facts_->result_stage && !order->checked_prepare) {
            check_visibility(!order->build_first || !order->pending,order->build_first || !order->pending);
            if (order->pending)
                check(access.matches_identity(order->candidate,controller->provisional_replan_plan()),
                    "queued probe completion replaced the pending broadcast candidate");
            else if (auto candidate=controller->provisional_replan_plan())
                check(!candidate->exists([&](const auto &node) {
                    return bool(access.cast<const e::joins::BroadcastHashJoinExec>(node));
                }),"sparse published probe should inhibit broadcast");
            order->checked_prepare=true;
        }
        auto result=next_->prepare(access,controller,base,stage,parallelism);
        check(!facts_->submitted || !result,"source recovery must keep the submitted Result plan");
        if(result) {
            ++facts_->proposals;
            if(result->decision.rule==AdaptiveRule::SourceReplan) {
                check(result->native_job && !result->changed_computations.empty(),"graph proposal lacks native compilation");
                if (order && order->build_first && !order->checked_stale) {
                    check(result->sources.size()==2 && facts_->generations.size()==2 &&
                        std::is_permutation(result->sources.begin(),result->sources.end(),facts_->generations.begin()),
                        "both native snapshots must fence the pending broadcast");
                    // Validate a copy against a changed probe snapshot. The coordinator
                    // still receives the untouched proposal and real selected outputs.
                    AdaptivePlanState admission(base);
                    auto replacement=std::make_shared<Materialization>(*facts_->generations.back());
                    ++replacement->generation;
                    bool admitted=false;
                    try {
                        (void)admission.prepare_source_revision(*result,[&](uint32_t id) -> std::shared_ptr<const Materialization> {
                            if (id==order->probe) return replacement;
                            check(id==order->build,"unrecognized broadcast input");
                            return facts_->generations.front();
                        },[&](const auto &) { admitted=true;return true; });
                    } catch (const std::exception &error) {
                        if (std::string(error.what()).find("stale or foreign materialization")==std::string::npos) throw;
                        order->checked_stale=true;
                    }
                    check(order->checked_stale && !admitted && !order->review,"stale probe reached broadcast admission");
                    // Interrupt validation of a copy before observer admission.
                    bool cancelled=false;
                    try {
                        (void)admission.prepare_source_revision(*result,[&](uint32_t) -> std::shared_ptr<const Materialization> {
                            throw Cancelled();
                        },[&](const auto &) { admitted=true;return true; });
                    } catch (const Cancelled &) {
                        cancelled=true;
                    }
                    check(cancelled && !admitted && !order->review,"cancelled selection reached broadcast admission");
                }
                if (facts_->natural || (order && order->checked_receipt && facts_->dense_probe && facts_->reject_broadcast)) {
                    check(result->sources.size()==2 && facts_->generations.size()==2 &&
                        std::is_permutation(result->sources.begin(),result->sources.end(),facts_->generations.begin()),
                        "proposal changed the selected inputs");
                }
                pending_graph_=result->decision.snapshot;
                return result;
            }
            const auto &proposed=result->decision.snapshot->plan().stages;
            const auto consumer=std::find_if(proposed.begin(),proposed.end(),[&](const auto &value) { return value.id==stage; });
            check(consumer!=proposed.end() && (result->decision.rule==AdaptiveRule::LocalRead ? result->decision.task_groups.empty() :
                    result->decision.task_groups.size()==consumer->tasks.size()) && !result->sources.empty() && result->changed_computations.empty(),
                "ordinary source coalescing changed computation or selected-source authority");
            if (facts_->verify_position_proof && consumer->shuffle_reads.size()==2 &&
                    consumer->shuffle_reads[0].boundaries!=consumer->shuffle_reads[1].boundaries) {
                const auto physical=controller->provisional_shuffle_plan();
                check(bool(physical),"position proof must be checked before intermediate submission");
                std::map<std::vector<uint32_t>,std::vector<uint32_t>> wrong;
                std::vector<uint32_t> path;
                const std::function<void(e::SparkPlan::Ptr)> collect=[&](e::SparkPlan::Ptr node) {
                    if (const auto read=access.cast<const e::adaptive::AQEShuffleReadExec>(node)) {
                        for (const auto &group : consumer->shuffle_reads)
                            if (group.boundaries.size()!=read->partition_specs().size()+1) wrong[path]={group.id};
                        return;
                    }
                    if (access.cast<const e::adaptive::QueryStageExec>(node)) return;
                    const auto children=node->children();
                    for (size_t i=0;i<children.size();++i) { path.push_back(uint32_t(i));collect(children[i]);path.pop_back(); }
                };
                collect(physical);check(wrong.size()==4,"position fixture must have two aligned inputs in each independent branch");
                rejects([&] { controller->registry()->install_shuffle_revision(base,result->decision.snapshot,physical,wrong); });
                controller->registry()->validate_replan_base(base);
                const auto exchange=access.cast<const e::exchange::ShuffleExchangeLike>(physical);
                check(exchange && !controller->registry()->has_admitted_shuffle(exchange),
                    "rejected position proof must not publish the pending read domain");
            }
            std::set<uint32_t> actual_sources, expected_sources;
            for (const auto &source : result->sources) actual_sources.insert(source->statistics.stage_id);
            for (const auto &task : consumer->tasks) for (const auto &port : task.input_ports)
                if (port.kind==PartitionReadKind::Shuffle || port.kind==PartitionReadKind::MapRange)
                    for (auto index : port.inputs) {
                        const auto &input=task.inputs.at(index);
                        if (input.producer) expected_sources.insert(input.producer->stage_id);
                    }
            // A retained Broadcast build is already frozen by its installed
            // graph. Coalesce/local-read decisions fence the actual read/probe
            // materializations they change, not that unchanged build domain.
            check(actual_sources == expected_sources,"source revision must fence every actual Shuffle/probe producer");
            for(const auto &producer:base->plan().stages)if(std::find(result->decision.revised_stages.begin(),
                    result->decision.revised_stages.end(),producer.id)==result->decision.revised_stages.end()) {
                const auto &stages=result->decision.snapshot->plan().stages;
                auto unchanged=std::find_if(stages.begin(),stages.end(),[&](const auto &value) { return value.id==producer.id; });
                check(unchanged!=stages.end() && plan_comparison_detail::Comparison::same(producer,*unchanged),
                    "terminal coalescing changed an upstream producer contract");
            }
        }
        return result;
    }
    void finish(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base,std::shared_ptr<const ExecutionPlanSnapshot> proposed,bool installed) override {
        check(!access.cast<const e::adaptive::ResultQueryStageExec>(controller->executed_plan()),
            "source Result precedes its installed/rejected receipt");
        facts_->installed+=installed;
        const bool installing_graph = installed && pending_graph_ == proposed;
        if (installing_graph) {
            const auto candidate = controller->provisional_replan_plan();
            check(bool(candidate), "graph revision lost its actual candidate before installation");
            const bool left_hash = candidate->exists([&](const auto &node) {
                const auto join = access.cast<const e::joins::ShuffledHashJoinExec>(node);
                return join && join->build_side() == c::BuildLeft && access.cast<const c::LeftOuter>(join->join_type());
            });
            const bool left_merge = candidate->exists([&](const auto &node) {
                const auto join = access.cast<const e::joins::SortMergeJoinExec>(node);
                return join && access.cast<const c::LeftOuter>(join->join_type());
            });
            using Strategy = CoalescedDriverFacts::LeftStrategy;
            facts_->graph_left_strategies.push_back(left_hash ? Strategy::HashBuildLeft :
                left_merge ? Strategy::SortMerge : Strategy::Other);
        }
        const auto intermediate=controller->provisional_shuffle_plan();
        next_->finish(access,controller,base,proposed,installed);
        if (installed && !installing_graph && intermediate && facts_->verify_distinct_reads) {
            const auto exchange=access.cast<const e::exchange::ShuffleExchangeLike>(intermediate);
            check(bool(exchange),"installed intermediate must retain its actual Exchange");
            const auto consumer=controller->registry()->binding_for(exchange).producer_stage;
            intermediate->foreach([&](const auto &node) {
                const auto read=access.cast<const e::adaptive::AQEShuffleReadExec>(node);
                if (!read) return;
                const auto stage=access.cast<const e::adaptive::ShuffleQueryStageExec>(read->child());
                if (!stage || stage->shuffle()->output_partitioning()->num_partitions()!=4) return;
                check(controller->registry()->admits_intermediate_read(read,consumer),"own installed interval must be admitted");
                e::PartitionSpecs wrong;
                if (read->partition_specs().size()==1) wrong={std::make_shared<const e::CoalescedPartitionSpec>(0,2),
                    std::make_shared<const e::CoalescedPartitionSpec>(2,4)};
                else wrong={std::make_shared<const e::CoalescedPartitionSpec>(0,4)};
                auto swapped=make<e::adaptive::AQEShuffleReadExec>(stage,std::move(wrong));
                check(!controller->registry()->admits_intermediate_read(swapped,consumer),"another consumer layout must not authorize this read");
                check(!controller->registry()->admits_intermediate_read(read,facts_->result_stage),"foreign consumer must not authorize this read");
                ++facts_->distinct_read_checks;
            });
        }
        if (installing_graph) facts_->graph_installations.push_back(proposed);
        pending_graph_.reset();
        if(installed) {
            facts_->installations.push_back({std::move(base),proposed});
            facts_->admitted=std::move(proposed);
        }
    }
    bool validate_prepared(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr controller,
            std::shared_ptr<const ExecutionPlanSnapshot> base,std::shared_ptr<const ExecutionPlanSnapshot> proposed,
            SourceProposalReview *summary) override {
        const auto has_broadcast=[](const auto &snapshot) {
            for (const auto &stage:snapshot->plan().stages)
                for (const auto &exchange:stage.exchanges)
                    if (exchange.kind==ExchangeKind::Broadcast) return true;
            return false;
        };
        if (facts_->check_trace_disabled) check(!summary,"trace disabled but requested a source review");
        const bool review=facts_->order && facts_->order->build_first &&
            pending_graph_==proposed && !has_broadcast(base) && has_broadcast(proposed);
        if (review) {
            const auto &order=facts_->order;
            // Same traced proposal and admission in both arms. Only the test
            // decorator can withhold the optional diagnostic output.
            check(summary,"traced broadcast did not request a review");
            if (!next_->validate_prepared(access,controller,base,proposed,
                    facts_->omit_review ? nullptr : summary)) return false;
            // Rejecting the dense candidate leaves the original join eligible
            // for a second proposal once the queued probe has been published.
            if (order->checked_receipt && facts_->dense_probe && facts_->reject_broadcast) {
                const auto candidate=controller->provisional_replan_plan();
                check(candidate && order->followup_digest.empty() && base->sha256()==order->base_digest &&
                    proposed->sha256()!=order->proposed_digest && order->review==e::adaptive::BroadcastReview::Keep,
                    "invalid dense follow-up broadcast");
                check_visibility(true,true);
                order->candidate=access.identity_key(candidate);
                order->pending=true;
                order->followup_graph=proposed;
                order->followup_digest=proposed->sha256();
                ++facts_->broadcast_rejections;
                return false;
            }
            // Observe only after the production admission checks and before the
            // fixture injects rejection. Never use the observation as a receipt.
            check(!order->review && order->checked_stale &&
                access.matches_identity(order->candidate,controller->provisional_replan_plan()),
                "late probe review must run once on the original proposal");
            check_visibility(false,true);
            const auto stats=[&](const auto &root,const auto &snapshot,const auto &side) {
                const auto binding=controller->registry()->binding_for(access.borrow(root)->shuffle());
                const auto &source=snapshot->statistics;
                check(source.query_id==base->query() && source.plan_sha256==base->sha256() &&
                    source.stage_id==binding.producer_stage && snapshot->generation && !source.selected.empty(),
                    "review lost selected shuffle identity");
                std::vector<uint64_t> bytes;
                for (uint32_t bucket=0;bucket<binding.buckets;++bucket)
                    bytes.push_back(source.port_partitions.at({binding.output_port,bucket}).stored_bytes);
                const auto nonempty=std::count_if(bytes.begin(),bytes.end(),[](auto n) { return n!=0; });
                if (!facts_->omit_review) check(side.stage==binding.producer_stage && side.port==binding.output_port &&
                    side.generation==snapshot->generation && side.buckets==bytes.size() &&
                    side.nonempty==uint64_t(nonempty),"review disagrees with exact selected input");
                return MapOutputStatistics(binding.shuffle_id,std::move(bytes));
            };
            // prepare() verified both snapshots against the exact proposal.
            check(facts_->omit_review || summary->threshold==0.5,"missing production review or incorrect A15");
            const auto probe=stats(probe_,facts_->generations.back(),summary->probe);
            const auto build=stats(build_,facts_->generations.front(),summary->build);
            const auto published=access.borrow(build_)->map_stats();
            check(build.bytes_by_partition_id()==published->bytes_by_partition_id() &&
                build.shuffle_id()==published->shuffle_id(),"review changed the published build domain");
            order->reviewed_graph=proposed;
            order->base_digest=base->sha256();
            order->proposed_digest=proposed->sha256();
            order->review=e::adaptive::review_late_probe(evidence_,&probe,&build,
                controller->context()->session()->sql_conf()->non_empty_partition_ratio_for_broadcast_join());
            check_visibility(false,true);
        }
        if (facts_->reject_skew_join && std::any_of(proposed->plan().stages.begin(),proposed->plan().stages.end(),
                [](const auto &stage) { return stage.native_fragment && stage.native_fragment->format_version==27; })) {
            ++facts_->skew_rejections;
            return false;
        }
        if (facts_->reject_live_broadcast_graph && controller->provisional_replan_plan() &&
            std::any_of(base->plan().stages.begin(),base->plan().stages.end(),[](const auto &stage) {
                return std::any_of(stage.exchanges.begin(),stage.exchanges.end(),[](const auto &exchange) {
                    return exchange.kind==ExchangeKind::Broadcast;
                });
            })) {
            ++facts_->broadcast_rejections;
            return false;
        }
        if (facts_->reject_second_graph && controller->provisional_replan_plan()) {
            const auto &plan=proposed->plan();
            for (const auto &stage : plan.stages) if (std::find(plan.historical_stages.begin(),
                    plan.historical_stages.end(),stage.id)!=plan.historical_stages.end())
                for (const auto &exchange : stage.exchanges) if (exchange.kind==ExchangeKind::Broadcast) {
                    ++facts_->broadcast_rejections;
                    return false;
                }
        }
        if (facts_->reject_broadcast && has_broadcast(proposed)) {
            ++facts_->broadcast_rejections;
            return false;
        }
        if (facts_->natural && pending_graph_==proposed && !has_broadcast(base) && has_broadcast(proposed)) {
            if (!next_->validate_prepared(access,controller,base,proposed,summary)) return false;
            check(summary && facts_->natural->digest.empty(),"missing or repeated natural broadcast validation");
            observe_natural_inputs(access,controller,*facts_->natural);
            facts_->natural->digest=proposed->sha256();
            return true;
        }
        if (review) return true; // Already validated before the observation.
        return next_->validate_prepared(access,controller,std::move(base),std::move(proposed),summary);
    }
    void validate_result_plan(e::PlanningOwnerAccess &access,e::SparkPlan::Ptr plan) override {
        ++facts_->results; next_->validate_result_plan(access,plan);
    }
    void close(std::exception_ptr error) override {
        ++facts_->closed;
        facts_->final=e::CurrentAccess::get().borrow(controller_)->is_final_plan();
        facts_->error=error;
        next_->close(error);
        if (auto order=facts_->order) {
            order->closed_pending=order->pending && pending_graph_ && order->reviewed_graph.lock()==pending_graph_;
            clear_candidate(*order);
            pending_graph_.reset();
            probe_={};
            build_={};
            order->released=true;
        }
    }
private:
    // Inspect the pending inputs even when the installed join cannot be
    // matched. Callback order alone says nothing about published statistics.
    void observe_natural_inputs(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr controller,
            NaturalBroadcastObservation &observation) const {
        auto candidate=controller->provisional_replan_plan();
        check(bool(candidate),"natural broadcast validation lost its candidate");
        e::PlanningBorrow<const e::adaptive::ShuffleQueryStageExec> probe,build;
        candidate->foreach([&](const auto &node) {
            const auto input=access.cast<const e::adaptive::ShuffleQueryStageExec>(node);
            if (!input) return;
            const auto binding=controller->registry()->binding_for(input->shuffle());
            const auto producer=binding.producer_stage;
            check(producer==observation.probe_stage || producer==observation.build_stage,
                "unexpected natural broadcast producer");
            auto &side=producer==observation.probe_stage?probe:build;
            check(!side,"ambiguous natural broadcast producer");
            side=input;
            if (!input->is_materialized()) return;
            const auto stats=input->map_stats();
            const auto &sources=facts_->generations;
            const auto selected=std::find_if(sources.begin(),sources.end(),[&](const auto &source) {
                return source->statistics.stage_id==producer;
            });
            check(selected!=sources.end() && stats && stats->shuffle_id()==binding.shuffle_id &&
                stats->bytes_by_partition_id().size()==binding.buckets && binding.buckets==4,
                "natural broadcast published the wrong shuffle");
            const auto &parts=(*selected)->statistics.port_partitions;
            for (uint32_t bucket=0;bucket<binding.buckets;++bucket)
                check(parts.at({binding.output_port,bucket}).stored_bytes==stats->bytes_by_partition_id()[bucket],
                    "published bucket differs from the selected natural input");
        });
        check(probe && build,"natural broadcast needs both input stages");
        observation.probe_published=probe->is_materialized();
        observation.build_published=build->is_materialized();
        observation.bound=e::adaptive::late_probe_inputs_match(controller->executed_plan(),candidate,probe,build);
    }
    void clear_candidate(BroadcastInputOrder &order) {
        order.pending=false;
        order.candidate={};
        evidence_={};
    }
    e::adaptive::LateProbeEvidence evidence_;
    e::PlanningRoot<const e::adaptive::ShuffleQueryStageExec> probe_, build_;
    void check_visibility(bool probe,bool build) const {
        auto access=e::CurrentAccess::get();
        auto verify=[&](const auto &root,bool visible) {
            auto stage=access.borrow(root);
            if (stage->is_materialized()!=visible || (visible && !stage->map_stats()))
                throw std::runtime_error("unexpected Shuffle publication for stage "+std::to_string(stage->id())+
                    " expected="+std::to_string(visible)+" prepare="+std::to_string(facts_->order->checked_prepare));
        };
        verify(probe_,probe);
        verify(build_,build);
    }
    std::unique_ptr<NativeAdaptiveRevisionDriver> next_;
    e::PlanningRoot<const NativeAdaptiveSparkPlanExec> controller_;
    std::shared_ptr<CoalescedDriverFacts> facts_;
    std::shared_ptr<const ExecutionPlanSnapshot> pending_graph_;
};
void source_coalesced_driver(const Directory &directory,const TableDefinition &fixed,const std::string &source,
        DuckDBExecutor &oracle,const std::vector<Endpoint> &workers,e::PlanningHeapHost &heap,
        const std::vector<std::pair<fs::path,std::string>> &loss_workers={},bool exhaust=false) {
    for (int mode=0;mode<(loss_workers.empty()?7:1);++mode) {
        auto facts=std::make_shared<CoalescedDriverFacts>();
        std::optional<NativeRDDExecution> execution;
        std::shared_ptr<const ResultActionFactory> factory;
        std::weak_ptr<NativePlanningRuntime> runtime_probe;
        heap.invoke([&](e::PlanningOwnerAccess &access) {
            auto thread=util::ThreadContext::bind_root();
            auto runtime=NativePlanningRuntime::create_native_safe();runtime_probe=runtime;
            auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
            auto services=Services::create(runtime,context);
            auto connection=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
            auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
            conf->set_conf_string("spark.sql.shuffle.partitions","4");
            conf->set_conf_string("spark.sql.adaptive.enabled",mode==5?"false":"true");
            conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled",(mode==2 || mode==6)?"false":"true");
            conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst",mode==3?"true":"false");
            conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations","true");
            NativeReadSessionOptions options;
            auto replan_probe=make<ReplanBoundaryRule>();
            options.adaptive_rules=make<e::adaptive::AdaptiveRulesHolder>(
                e::adaptive::AdaptiveRulesHolder::PhysicalRules{replan_probe});
            options.planner.join_selection.join_selection.num_shuffle_partitions=4;
            options.preparations.requirements.num_shuffle_partitions=4;
            options.preparations.requirements.default_num_shuffle_partitions=4;
            auto session=NativeReadSession::create(access,connection,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
                make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),
                make_native_read_log_diagnostics(access),NativeReadCachePolicy::DisabledRegistration,options);
            auto query=test::scan_query_fixture("orders",fixed);
            test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
            auto logical=build_catalyst_query(*connection.get(),query,make_native_fixed_read_builder(access,{{"orders",fixed}}));
            const auto attrs=logical->output();
            logical=make<c::Aggregate>(c::LogicalPlan::Expressions{attrs[0]},c::Aggregate::AggregateList{
                attrs[0],make<c::Alias>(bind_native_count_star(*connection.get())->to_aggregate_expression(),"row_count")},logical);
            auto qe=session->execute_plan(logical);auto view=qe->to_rdd();
            execution=lower_native_rdd_execution(view,{p::PlanId(170+mode),0},p::SessionId(180+mode),{},access.dispatcher());
            if(mode==0 && loss_workers.empty()) {
                std::cerr << "NATIVE_AQE phase=source-recovery scenario=0\n";
                source_recovery_boundaries(access,*execution,qe,false);
                std::cerr << "NATIVE_AQE phase=source-recovery scenario=1\n";
                source_recovery_boundaries(access,*execution,qe,true);
                std::cerr << "NATIVE_AQE phase=source-recovery scenario=2\n";
                source_recovery_boundaries(access,*execution,qe,false,replan_probe,1);
                std::cerr << "NATIVE_AQE phase=source-recovery scenario=3\n";
                source_recovery_boundaries(access,*execution,qe,false,replan_probe,2);
                std::cerr << "NATIVE_AQE phase=source-recovery scenario=4\n";
                source_recovery_boundaries(access,*execution,qe,false,replan_probe,3);
                auto input=logical->children()[0];
                auto repartition=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{input->output()[1]},input,std::optional<int32_t>(4));
                auto chained=make<c::Aggregate>(c::LogicalPlan::Expressions{input->output()[0]},c::Aggregate::AggregateList{
                    input->output()[0],make<c::Alias>(bind_native_count_star(*connection.get())->to_aggregate_expression(),"row_count")},repartition);
                auto chain_query=session->execute_plan(chained);auto chain_source=chain_query->to_rdd();
                auto chain_lowered=lower_native_rdd_execution(chain_source,{p::PlanId(270),0},p::SessionId(280),{},access.dispatcher());
                for(int scenario=0;scenario<12;++scenario)source_chained_hash_boundaries(access,chain_lowered,chain_query,scenario);
                rejects([&] { (void)session->make_source_coalesced_result_action(chain_lowered,chain_query,PlanningRequestContext::capture(context,conf)); });
            }
            facts->result_stage=execution->query.result_stage;
            auto job=std::make_shared<NativeJobCompilation>(*execution->query.native_job);
            job->registered=[facts](const auto &) { ++facts->jobs; };execution->query.native_job=std::move(job);
            auto revisions=[facts](auto &access,auto controller,auto base) {
                return std::make_unique<RecordedCoalescedRevision>(access,controller,std::move(base),facts);
            };
            auto plan_services=make_native_row_adaptive_plan_services(access,qe);
            auto aqe_context=make<e::adaptive::AdaptiveExecutionContext>(session,qe);
            auto rules=plan_services->preprocessing_rules(aqe_context);
            check(rules.size()==1 && rules[0]->rule_name()=="org.apache.spark.sql.execution.adaptive.PlanAdaptiveSubqueries" &&
                plan_services->post_stage_creation(view->region(),false)==view->region(),
                "real row services must expose the source preprocessing rule and preserve native identity after validation");
            rejects([&] { (void)plan_services->post_stage_creation(view->region(),true); });
            auto native_root=access.cast<const NativeBatchPlanningRDD>(access.cast<const e::SQLPlanningRDD>(view)->sql_rdd());
            while(auto narrow=access.cast<const NativeNarrowPlanningRDD>(native_root)) native_root=narrow->parent();
            auto final_node=access.cast<const e::aggregate::HashAggregateExec>(native_root->region());
            auto hash_input=final_node ? access.cast<const e::exchange::ShuffleExchangeExec>(final_node->child()) :
                Borrow<e::exchange::ShuffleExchangeExec>{};
            check(final_node && hash_input,"row service fixture requires its actual grouped Hash Final input");
            auto broken=final_node->make_copy({hash_input->child()});
            rejects([&] { (void)plan_services->post_stage_creation(broken,false); });
            auto restored = broken->make_copy({hash_input});
            check(restored != final_node && restored->fast_equals(*final_node) &&
                plan_services->post_stage_creation(restored, false) == restored,
                "post-stage validation must preserve the restored plan instance after a rejected rewrite");
            rejects([&] { (void)plan_services->post_stage_creation(broken, false); });
            auto foreign=session->execute_plan(qe->logical());
            auto wrong_context=make<e::adaptive::AdaptiveExecutionContext>(session,foreign);
            rejects([&] { (void)plan_services->preprocessing_rules(wrong_context); });
            if(mode>=4) {
                factory=session->make_source_coalesced_result_action(*execution,qe,PlanningRequestContext::capture(context,conf));
                rejects([&] { (void)session->make_source_coalesced_result_action(*execution,foreign,PlanningRequestContext::capture(context,conf)); });
            } else factory=make_native_adaptive_result_action_factory(access,*execution,view,qe,plan_services,{},revisions,
                PlanningRequestContext::capture(context,conf));
        });
        NetworkOptions options;options.aqe_enabled=mode!=1;options.task_timeout_ms=60000;options.admission_timeout_ms=60000;
        if (exhaust) {
            options.max_attempts=2;
            options.max_consecutive_stage_attempts=2;
        }
        std::set<uint32_t> injected;
        std::vector<TaskIdentity> removed;
        SchedulingHooks hooks;
        hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &consumer) {
            if(loss_workers.empty() || consumer.stage_id!=facts->result_stage ||
                    (!exhaust && !removed.empty()) || !injected.insert(consumer.attempt_id).second)return true;
            check(facts->submitted==1 && !facts->generations.empty(),"fetch loss must follow the actual unique source Result submission");
            const auto &current=facts->generations.back();
            for(const auto &manifest:current->blocks.producers)for(const auto &file:manifest->outputs) {
                if(!file.rows || !file.bytes)continue;
                for(const auto &worker:loss_workers) {
                    const auto path=worker.first/ "tmp" / ("session-" +worker.second)/"tasks"/remote_task_key(manifest->identity)/"output"/
                        output_file_name(file.port,file.partition);
                    if(fs::is_regular_file(path)) {
                        check(fs::remove(path),"cannot remove exact selected source Shuffle payload");
                        removed.push_back(manifest->identity);return true;
                    }
                }
            }
            check(false,"source recovery found no actual selected file-backed Shuffle payload");return false;
        };
        const auto suffix=loss_workers.empty()?std::to_string(mode):(exhaust?"fetch-exhausted":"fetch-repaired");
        test::RegisteredCoordinator coordinator(directory.path/("source-coalesced-driver-"+suffix),workers,options,hooks);
        auto definition=CompiledQuery(execution->query).bind_execution(coordinator.query_id());definition.result_action_factory={};
        auto action=factory->create();
        if(exhaust) {
            rejects([&] { (void)action->execute(coordinator,std::move(definition),QueryResultDelivery::LocalFile); });
            check(removed.size()==2 && facts->generations.size()==2 && facts->jobs==1 && facts->results==1 &&
                facts->submitted==1 && facts->error && !facts->final,
                "native retry exhaustion must fail the original source Result Future without resubmission");
            action.reset();factory={};execution.reset();heap.collect();
            check(runtime_probe.expired(),"failed source recovery retained its native Runtime");continue;
        }
        auto result=action->execute(coordinator,std::move(definition),QueryResultDelivery::LocalFile);
        const auto expected="SELECT key,count(*) FROM "+source+" GROUP BY key";
        check(oracle.query("SELECT * FROM ((SELECT * FROM read_parquet("+sql_string(result.artifact.string())+") EXCEPT ALL "+expected+") UNION ALL ("+expected+
            " EXCEPT ALL SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")))").rows==0,"source coalesced result differs from oracle");
        if(!loss_workers.empty()) {
            bool fetched=false,repaired=false,reduced=false;
            check(removed.size()==1 && facts->generations.size()==2 &&
                facts->generations[1]->generation>facts->generations[0]->generation && facts->submitted==1,
                "source recovery did not authenticate a replacement generation under the same Result submission");
            check(std::find(facts->invalidated.begin(),facts->invalidated.end(),removed.front())!=facts->invalidated.end(),
                "source recovery failed to revoke the exact lost selected Attempt");
            for(const auto &attempt:coordinator.attempts()) {
                fetched|=attempt.identity.stage_id==facts->result_stage && attempt.state=="fetch_failed";
                repaired|=attempt.identity.stage_id==removed[0].stage_id && attempt.identity.task_id==removed[0].task_id &&
                    attempt.identity.attempt_id==removed[0].attempt_id+1 && attempt.state=="selected";
                reduced|=attempt.identity.stage_id==facts->result_stage && attempt.identity.attempt_id==1 && attempt.state=="selected";
            }
            check(fetched && repaired && reduced,"source recovery lacks actual FetchFailed/map retry/consumer retry evidence");
        }
        if(mode<4) check(facts->jobs==1 && facts->results==1 && facts->final && facts->proposals==size_t(mode==0 || mode==3) &&
            facts->installed==size_t(mode==0 || mode==3),"real source services lost their one-Job/one-Result admission boundary");
        else {
            size_t selected=0;
            for(const auto &attempt:coordinator.attempts())
                selected+=attempt.state=="selected" && attempt.identity.stage_id==execution->query.result_stage;
            check(facts->jobs==1 && selected==size_t(mode==4?1:4),
                "explicit Session source entry lost its admitted or disabled conservative Task domain");
        }
        action.reset();factory={};execution.reset();heap.collect();
        check(runtime_probe.expired(),"source coalescing retained native Runtime after action close");
    }
}

// Fixture-owned physical choice. Run after requirements, retaining the real
// Partial/Hash cut and sorting every complete Final input partition anew.
class SortedInnerFinal final : public c::Rule<e::SparkPlan> {
    using GCArgs=c::ExprId;
    friend struct c::NodeFactory<SortedInnerFinal>;
    static GCArgs prepare(e::PlanningOwnerAccess &,c::ExprId target) { return target; }
public:
    SortedInnerFinal(e::PlanningOwnerAccess &access,GCArgs &&target) noexcept
        : Rule(access,"test.SortedInnerFinal"),target_(std::move(target)) {}
    Ptr apply(const Ptr &plan) const override {
        return plan->transform_up([&](const Ptr &node)->std::optional<Ptr> {
            auto access=e::CurrentAccess::get();auto hash=access.cast<const e::aggregate::HashAggregateExec>(node);
            if(!hash || hash->grouping_expressions().size()!=1 || hash->aggregate_expressions().empty())return {};
            bool target=false;for(const auto &column:hash->output())target|=column->expr_id()==target_;
            const auto calls=hash->aggregate_expressions();
            if(!target || std::any_of(calls.begin(),calls.end(),[](const auto &call) { return call->mode()!=c::AggregateMode::Final; }))return {};
            c::SortOrder::Ordering order{make<c::SortOrder>(hash->grouping_expressions()[0],c::SortDirection::ascending())};
            auto sorted=hash->to_sort_aggregate()->with_new_children({make<e::SortExec>(order,false,hash->child())});
            sorted->set_logical_link(hash->logical_link());return sorted;
        });
    }
private:
    c::ExprId target_;
};
// Initial QueryExecution uses the already prepared, exact-output inner plan.
// Runtime replanning keeps materialized logical Stages and uses the registered
// post-requirements rule above, rather than reinserting the captured Shuffle.
class SortedInnerStrategy final : public e::SparkStrategy {
    using GCArgs=std::tuple<c::ExprId,cppgc::Member<const e::SparkPlan>>;
    friend struct c::NodeFactory<SortedInnerStrategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::ExprId target,e::SparkPlan::Ptr plan) { return {target,access.member(plan)}; }
public:
    SortedInnerStrategy(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : SparkStrategy(access),fields_(std::move(args)) {}
    Candidates apply(const c::LogicalPlan::Ptr &logical) const override {
        auto access=e::CurrentAccess::get();
        if(!access.cast<const c::Aggregate>(logical) || logical->exists([&](const auto &node) {
                return bool(access.cast<const e::adaptive::LogicalQueryStage>(node)); }))return {};
        bool target=false;for(const auto &column:logical->output())target|=column->expr_id()==fields_.get<0>();
        if(!target)return {};
        auto plan=access.local(fields_.get<1>());const auto expected=plan->output(),actual=logical->output();
        check(actual.size()==expected.size(),"sorted inner strategy lost its exact output");
        for(size_t i=0;i<actual.size();++i)check(actual[i]->fast_equals(*expected[i]),"sorted inner strategy changed an output occurrence");
        return {plan->clone()};
    }
    void Trace(cppgc::Visitor *visitor) const override { SparkStrategy::Trace(visitor);fields_.Trace(visitor); }
private:
    c::PlanningFields<c::ExprId,cppgc::Member<const e::SparkPlan>> fields_;
};

// Both occurrences in this fixture read the same fixed files and schema.
class SharedFixtureScan final : public c::Rule<c::LogicalPlan> {
    using GCArgs=bool;
    friend struct c::NodeFactory<SharedFixtureScan>;
    static GCArgs prepare(e::PlanningOwnerAccess &,bool move_filter=true) { return move_filter; }
public:
    SharedFixtureScan(e::PlanningOwnerAccess &access,GCArgs &&move_filter) noexcept
        : Rule(access,"test.SharedFixtureScan"),move_filter_(move_filter) {}
    Ptr apply(const Ptr &plan) const override {
        auto access=e::CurrentAccess::get();
        Borrow<c::DataSourceScanRelation> first;
        auto scanned=plan->transform_down([&](const Ptr &node)->std::optional<Ptr> {
            auto scan=access.cast<const c::DataSourceScanRelation>(node);
            if(!scan)return {};
            if(!first) { first=scan;return {}; }
            if(scan->scan()==first->scan())return {};
            check(scan->name()==first->name() && scan->scan()->read_schema().data_type()==first->scan()->read_schema().data_type() &&
                !scan->key_grouped_partitioning() && !scan->ordering(),"shared fixture scans must read the same fixed domain");
            return make<c::DataSourceScanRelation>(scan->relation(),first->scan(),scan->output());
        });
        if (!move_filter_) return scanned;
        return scanned->transform_up([&](const Ptr &node)->std::optional<Ptr> {
            auto shuffle=access.cast<const c::RepartitionByExpression>(node);
            auto filter=shuffle?access.cast<const c::Filter>(shuffle->child()):Borrow<c::Filter>{};
            if(!filter || !access.cast<const c::DataSourceScanRelation>(filter->child()))return {};
            return make<c::Filter>(filter->condition(),shuffle->with_new_children({filter->child()}));
        });
    }
private:
    bool move_filter_;
};

void source_chained_result_driver(const Directory &directory,const TableDefinition &fixed,const std::string &source,
        DuckDBExecutor &oracle,const std::vector<Endpoint> &workers,e::PlanningHeapHost &heap,
        const std::vector<std::pair<fs::path,std::string>> &loss_workers={},int loss_mode=0,bool coalesce_terminal=false,bool coalesce_intermediate=false,size_t hash_cuts=2,bool coalesce_earlier=false,bool partial_earlier=false,bool final_loss=false,bool sort_final=false,bool hash_dag=false,bool shared_graph_loss=false,bool after_sibling=false,bool different_intervals=false) {
    // Independent SQL coalescing/network AQE switches, the real Session API,
    // and Spark's SQL adaptive-disabled branch retain original Tasks when disabled.
    for(int mode=0;mode<(loss_workers.empty()?5:1);++mode) {
        // Opt-in fixture diagnostics; intervals do not overlap and include
        // destruction after the last explicit checkpoint.
        struct Timing {
            bool enabled;
            size_t cuts;
            int mode;
            bool earlier, partial, sorted;
            const char *phase = "planning_and_contracts";
            std::chrono::steady_clock::time_point started = std::chrono::steady_clock::now();
            void next(const char *following) {
                if (!enabled) return;
                const auto now = std::chrono::steady_clock::now();
                std::cerr << "AQE_CHAIN_TIMING cuts=" << cuts << " mode=" << mode
                    << " earlier=" << earlier << " partial=" << partial << " sorted=" << sorted
                    << " phase=" << phase << " seconds="
                    << std::chrono::duration<double>(now - started).count() << '\n';
                started = now;
                phase = following;
            }
            ~Timing() { next("finished"); }
        } timing{std::getenv("LEMO_AQE_CHAIN_TIMING") != nullptr, hash_cuts, mode,
                 coalesce_earlier, partial_earlier, sort_final};
        auto facts=std::make_shared<CoalescedDriverFacts>();
        facts->verify_distinct_reads=different_intervals;
        std::optional<NativeRDDExecution> execution;
        std::shared_ptr<const ResultActionFactory> factory;
        std::weak_ptr<NativePlanningRuntime> runtime_probe;
        size_t result_tasks=0;uint32_t outer_producer=0,earlier_partial_stage=0,earlier_final_stage=0;
        heap.invoke([&](e::PlanningOwnerAccess &access) {
            auto thread=util::ThreadContext::bind_root();
            auto runtime=NativePlanningRuntime::create_native_safe();runtime_probe=runtime;
            auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
            // This fixture verifies AQE boundaries, not native stack capture.
            // Supply both forms through the normal request-property contract so
            // every derived RDD keeps a useful origin without symbolizing the
            // same test executable repeatedly (especially costly on macOS).
            const auto origin = "source_chained_result_driver cuts=" + std::to_string(hash_cuts)
                + " mode=" + std::to_string(mode);
            context->set_call_site(util::CallSite{origin, std::string(__FILE__) + ": " + origin});
            auto services=Services::create(runtime,context);
            auto connection=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
            auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
            conf->set_conf_string("spark.sql.shuffle.partitions","4");
            conf->set_conf_string("spark.sql.adaptive.enabled",mode==4?"false":"true");
            conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled",mode==1?"false":"true");
            conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst","false");
            conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations","true");
            if(hash_cuts>2)conf->set_conf_string("spark.sql.optimizer.excludedRules",
                conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+",org.apache.spark.sql.catalyst.optimizer.CollapseRepartition");
            if(shared_graph_loss)conf->set_conf_string("spark.sql.optimizer.excludedRules",
                conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
                ",org.apache.spark.sql.catalyst.optimizer.PushDownPredicates,org.apache.spark.sql.catalyst.optimizer.InferFiltersFromConstraints");
            NativeReadSessionOptions options;
            options.planner.join_selection.join_selection.num_shuffle_partitions=4;
            options.preparations.requirements.num_shuffle_partitions=4;
            options.preparations.requirements.default_num_shuffle_partitions=4;
            if(shared_graph_loss) {
                options.preparations.exchange_reuse=true;
                auto rewrite=make<ReplanBoundaryRule>();rewrite->mode(4);
                options.adaptive_rules=make<e::adaptive::AdaptiveRulesHolder>(
                    e::adaptive::AdaptiveRulesHolder::PhysicalRules{rewrite},e::adaptive::AdaptiveRulesHolder::LogicalRules{},
                    different_intervals?e::adaptive::AdaptiveRulesHolder::PhysicalRules{make<DistinctSharedReadRule>()}:
                        e::adaptive::AdaptiveRulesHolder::PhysicalRules{});
            }
            sql::internal::SQLConf::ExistingScope active_conf(conf);
            auto query=test::scan_query_fixture("orders",fixed);
            test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
            auto logical=build_catalyst_query(*connection.get(),query,make_native_fixed_read_builder(access,{{"orders",fixed}}));
            auto attrs=logical->output();c::LogicalPlan::Ptr inner;std::optional<c::ExprId> inner_value;
            c::LogicalPlan::Attributes dag_right;
            c::LogicalPlan::Ptr dag_join;
            check(!sort_final || partial_earlier,"Sort Final fixture requires its nested aggregate");
            check(hash_cuts>=2 && (!partial_earlier || (hash_cuts>=4 && coalesce_earlier)),"serial fixture needs its actual qualified Hash cuts");
            const auto repartitions=hash_cuts-1-size_t(partial_earlier);
            if(hash_dag) {
                check(hash_cuts==5 && !partial_earlier && !sort_final,"DAG fixture needs its exact two-branch Hash shape");
                auto right_query=test::scan_query_fixture("orders",fixed);
                test::query_outputs(right_query,{{"key",test::query_column(right_query,1,"key")},{"value",test::query_column(right_query,1,"value")}});
                auto right=build_catalyst_query(*connection.get(),right_query,make_native_fixed_read_builder(access,{{"orders",fixed}}));
                const auto right_attrs=right->output();dag_right=right_attrs;
                if(!shared_graph_loss)right=make<c::Filter>(make<c::IsNotNull>(right_attrs[1]),right);
                for(size_t i=0;i<2;++i) {
                    const auto field=i?0:1;
                    logical=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{attrs[field]},logical,std::optional<int32_t>{},
                        std::nullopt,c::PartitionExpressionOptions{4});
                    right=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{right_attrs[field]},right,std::optional<int32_t>{},
                        std::nullopt,c::PartitionExpressionOptions{4});
                    if(shared_graph_loss && i==0)right=make<c::Filter>(make<c::IsNotNull>(right_attrs[1]),right);
                }
                auto inputs=logical->output();const auto rhs=right->output();inputs.insert(inputs.end(),rhs.begin(),rhs.end());
                auto condition=CatalystExpressionCompiler(*connection.get(),c::AttributeSeq(inputs)).bind_comparison(make<c::EqualTo>(attrs[0],right_attrs[0]));
                logical=make<c::Join>(logical,right,make<c::Inner>(),std::optional<c::Expression::Ptr>(condition),c::JoinHint{c::HintInfo{c::SHUFFLE_HASH},{}});
                dag_join=logical;
                attrs=logical->output();
            } else for(size_t i=0;i<repartitions;++i) {
                const auto field=(partial_earlier && i==0)?1:((repartitions-1-i)%2?0:1);
                logical=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{attrs[field]},logical,
                    (coalesce_earlier || (coalesce_intermediate && i==repartitions-1))?std::optional<int32_t>{}:std::optional<int32_t>(4),
                    std::nullopt,c::PartitionExpressionOptions{4});
                if(partial_earlier && i==0) {
                    auto value=make<c::Alias>(bind_native_count_star(*connection.get())->to_aggregate_expression(),"value");
                    logical=make<c::Aggregate>(c::LogicalPlan::Expressions{attrs[0]},c::Aggregate::AggregateList{attrs[0],value},logical);
                    inner=logical;inner_value=value->expr_id();attrs=logical->output();
                }
            }
            // Preserve the inner COUNT value in the final oracle: counting its
            // rows alone would not detect an incorrect numeric aggregate state.
            const auto result_function=partial_earlier?bind_native_max(*connection.get(),attrs[1]):bind_native_count_star(*connection.get());
            // The Join already preserves Hash(key). Group on value so the
            // DAG fixture still exercises a separate Result Shuffle.
            const auto grouping=attrs[hash_dag?1:0];
            logical=make<c::Aggregate>(c::LogicalPlan::Expressions{grouping},c::Aggregate::AggregateList{
                grouping,make<c::Alias>(result_function->to_aggregate_expression(),"row_count")},logical);
            auto experimental=make<sql::ExperimentalMethods>();e::PlanningBorrow<const SortedInnerFinal> sorted_rule;
            if(shared_graph_loss)lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {make<SharedFixtureScan>()});
            if(sort_final) {
                sorted_rule=make<SortedInnerFinal>(*inner_value);
                options.adaptive_rules=make<e::adaptive::AdaptiveRulesHolder>(
                    e::adaptive::AdaptiveRulesHolder::PhysicalRules{sorted_rule});
            }
            auto session=NativeReadSession::create(access,connection,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
                experimental,make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),
                make_native_read_log_diagnostics(access),NativeReadCachePolicy::DisabledRegistration,options);
            if(sort_final) {
                auto prepared=sorted_rule->apply(session->execute_plan(inner)->executed_plan());
                e::validate_native_batch_preparation_output(prepared,options.preparations);
                lemo::test::ExperimentalMethodsAccess::set_extra_strategies(experimental, {make<SortedInnerStrategy>(*inner_value,prepared)});
            }
            timing.next("initial_lowering");
            auto qe=session->execute_plan(logical);auto view=qe->to_rdd();
            execution=lower_native_rdd_execution(view,{p::PlanId(370+mode),0},p::SessionId(380+mode),{},access.dispatcher());
            if(shared_graph_loss && execution->query.stages.size()!=hash_cuts)
                throw std::runtime_error("expected five stages with a shared inner Shuffle, got "+std::to_string(execution->query.stages.size())+"\n"+qe->executed_plan()->tree_string()+"\n"+qe->optimized_plan()->tree_string());
            if (!shared_graph_loss && execution->query.stages.size()!=hash_cuts+1)
                throw std::runtime_error("source Result must use one actual producer per Hash cut: dag=" +
                    std::to_string(hash_dag) + " mode=" + std::to_string(mode) + " stages=" +
                    std::to_string(execution->query.stages.size()) + " expected=" + std::to_string(hash_cuts+1) +
                    "\n" + qe->executed_plan()->tree_string());
            timing.next("boundary_contracts");
            if(hash_cuts==2 && coalesce_intermediate && mode==0 && loss_workers.empty())
                for(int scenario=0;scenario<12;++scenario)source_intermediate_hash_boundaries(access,*execution,qe,scenario);
            if(!hash_dag && hash_cuts>2 && mode==0 && loss_workers.empty())
                for(int scenario=0;scenario<5;++scenario)source_deep_hash_boundaries(access,*execution,qe,hash_cuts,scenario);
            if(coalesce_earlier && mode==0 && loss_workers.empty())
                for(int scenario=0;scenario<(partial_earlier?8:6);++scenario)source_serial_hash_boundaries(access,*execution,qe,hash_cuts,scenario,partial_earlier,sort_final);
            if(hash_dag && mode==0 && loss_workers.empty()) {
                for(int scenario=0;scenario<6;++scenario)source_hash_dag_boundaries(access,*execution,qe,scenario);
                auto shared=shared_hash_dag_source(access,qe);
                auto shared_execution=lower_native_rdd_execution(shared,{p::PlanId(401),0},p::SessionId(402),{},access.dispatcher());
                check(shared_execution.query.stages.size()==5,"actual shared Hash cut must lower to one producer, not two equal copies");
                for(int scenario=0;scenario<6;++scenario)source_hash_dag_boundaries(access,shared_execution,qe,scenario,shared);
                conf->set_conf_string("spark.sql.exchange.reuse","false");
                for(int shape:{1,2}) {
                    auto nested=shared_hash_dag_source(access,qe,shape);
                    auto lowered=lower_native_rdd_execution(nested,{p::PlanId(410+shape),0},p::SessionId(420+shape),{},access.dispatcher());
                    check(lowered.query.stages.size()==size_t(shape==1?4:5),"nested shared graph must retain its unique lowered producer domains");
                    try { source_shared_alias_boundaries(access,lowered,qe,nested,shape==2); }
                    catch (const std::exception &error) {
                        throw std::runtime_error("shared alias shape " + std::to_string(shape) + ": " + error.what());
                    }
                }
                // Prepare genuinely independent equal cuts with the optional
                // preparation reuse disabled; then enable only the source cache.
                // Keep both branches' full outputs live. The outer aggregate
                // can prune the right payload and make the cuts inequivalent.
                auto equivalent=dag_join->transform_down([&](const c::LogicalPlan::Ptr &node)->std::optional<c::LogicalPlan::Ptr> {
                    auto filter=access.cast<const c::Filter>(node);
                    if(filter && filter->condition()->fast_equals(*make<c::IsNotNull>(dag_right[1])))return filter->child();
                    return std::nullopt;
                });
                // BatchScan canonicalization uses the actual Batch identity.
                // Share the scan while leaving both Exchange writers independent.
                lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {make<SharedFixtureScan>(false)});
                auto equivalent_query=session->execute_plan(equivalent);auto independent=equivalent_query->to_rdd();
                lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {});
                auto independent_execution=lower_native_rdd_execution(independent,{p::PlanId(431),0},p::SessionId(432),{},access.dispatcher());
                check(independent_execution.query.stages.size()==5,"equivalent source cuts must retain distinct lowering-issued producers");
                auto independent_request=PlanningRequestContext::capture(context,conf);
                check(bool(session->make_source_hash_result_action(independent_execution,equivalent_query,independent_request)),
                    "independent equivalent cuts must retain legal execution when source reuse is disabled");
                check(session->supports_source_hash_result_action(independent_execution,equivalent_query),
                    "automatic admission must accept independent cuts when source reuse is disabled");
                conf->set_conf_string("spark.sql.exchange.reuse","true");
                check(!session->supports_source_hash_result_action(independent_execution,equivalent_query),
                    "automatic admission must retain ordinary execution for unsupported independent equivalent cuts");
                bool rejected=false;
                try {
                    (void)session->make_source_hash_result_action(independent_execution,equivalent_query,
                        PlanningRequestContext::capture(context,conf));
                }
                catch(const e::UnsupportedQueryExecutionPath &error) {
                    rejected=std::string(error.what()).find("equivalent independent Hash cuts")!=std::string::npos;
                }
                if (!rejected) {
                    std::string detail="source canonical reuse must not alias separately lowered native output authorities";
                    detail+="\nSQLConf reuse="+std::to_string(session->sql_conf()->exchange_reuse_enabled());
                    equivalent_query->executed_plan()->foreach([&](const auto &node) {
                        if (auto cut=access.cast<const e::exchange::ShuffleExchangeExec>(node))
                            detail+="\n"+cut->canonicalized()->tree_string();
                    });
                    throw std::runtime_error(detail);
                }
            }
            facts->result_stage=execution->query.result_stage;
            for(const auto &stage:execution->query.stages)if(stage.id==facts->result_stage)result_tasks=stage.tasks.size();
            std::set<uint32_t> outer_producers;
            for(const auto &stage:execution->query.stages)if(stage.id==facts->result_stage)
                for(const auto &task:stage.tasks)for(const auto &input:task.inputs)if(input.producer)outer_producers.insert(input.producer->stage_id);
            check(outer_producers.size()==1,"serial fixture needs its exact final Hash producer");outer_producer=*outer_producers.begin();
            if(partial_earlier) {
                size_t earlier=0;
                for(const auto &stage:execution->query.stages)if(stage.id!=outer_producer && stage.native_fragment && stage.exchanges.size()==1 &&
                        native_output_fragment(*stage.native_fragment,stage.exchanges.front().port).partitioning.scope==
                            NativePartitionScope::PartialAggregate && !nested_count_final_writer(stage)) {
                    ++earlier;earlier_partial_stage=stage.id;
                }
                check(earlier==1,"nested aggregate fixture must expose exactly one earlier Partial consumer");
                size_t finals=0;
                for(const auto &stage:execution->query.stages)if(stage.id!=execution->query.result_stage && stage.native_fragment &&
                        (nested_count_final_writer(stage) ||
                         (sort_final && is_native_region(*stage.native_fragment) &&
                          coalescible_sort_final_region(*checked_stage_computation(stage,0)->region())))) {
                    ++finals;earlier_final_stage=stage.id;
                }
                check(finals==1,"nested aggregate fixture must expose its actual intermediate Final consumer");
            }
            timing.next("result_factory_and_rejections");
            auto job=std::make_shared<NativeJobCompilation>(*execution->query.native_job);
            job->registered=[facts](const auto &) { ++facts->jobs; };execution->query.native_job=std::move(job);
            auto request=PlanningRequestContext::capture(context,conf);
            factory=session->make_source_hash_result_action(*execution,qe,request);
            if(mode<3) {
                factory=make_native_adaptive_result_action_factory(access,*execution,view,qe,
                    make_native_row_adaptive_plan_services(access,qe),{},
                    [facts,coalesce_terminal,coalesce_intermediate,shared_graph_loss,job=execution->query.native_job](auto &local,auto controller,auto base) -> std::unique_ptr<NativeAdaptiveRevisionDriver> {
                        return std::make_unique<RecordedCoalescedRevision>(local,controller,std::move(base),facts,
                            shared_graph_loss?make_native_replanning_revision_driver_factory(job):
                            (coalesce_terminal || coalesce_intermediate)?make_native_coalesced_revision_driver_factory():make_native_conservative_revision_driver_factory());
                    },request);
            }
            auto foreign=*execution;foreign.result_plan={};
            rejects([&] { (void)session->make_source_chained_hash_result_action(foreign,qe,request); });
            rejects([&] { (void)session->make_source_hash_result_action(foreign,qe,request); });
            bool broken_identity=false;
            try { (void)session->supports_source_hash_result_action(foreign,qe); }
            catch (const std::invalid_argument &) { broken_identity=true; }
            check(broken_identity,"automatic admission must not swallow a broken lowering proof");
            auto other=session->execute_plan(logical);
            rejects([&] { (void)session->make_source_chained_hash_result_action(*execution,other,request); });
            rejects([&] { (void)session->make_source_hash_result_action(*execution,other,request); });
        });
        timing.next("coordinator_setup");
        NetworkOptions options;options.task_timeout_ms=60000;options.admission_timeout_ms=60000;options.aqe_enabled=mode!=2;
        const bool before_result=!loss_workers.empty() && loss_mode>=4 && loss_mode<=6;
        const bool exhaust=!loss_workers.empty() && (loss_mode==2 || loss_mode==5);
        const bool cancel=!loss_workers.empty() && (loss_mode==3 || loss_mode==6);
        check(!final_loss || (partial_earlier && before_result),"Final loss fixture needs its actual pre-Result nested aggregate");
        const auto loss_consumer=before_result?(final_loss?earlier_final_stage:partial_earlier?earlier_partial_stage:outer_producer):facts->result_stage;
        const size_t frontier=before_result?(final_loss?2U:partial_earlier?1U:hash_cuts-1):hash_cuts;
        if (exhaust) {
            options.max_attempts=2;
            options.max_consecutive_stage_attempts=2;
        }
        std::set<uint32_t> injected;
        std::optional<uint32_t> failed_consumer;
        std::vector<TaskIdentity> removed;
        std::mutex cancel_mutex;std::condition_variable cancel_changed;bool cancel_ready=false,cancel_stop=false;
        const auto task_for=[&](uint32_t stage,uint32_t task)->const PlanTask & {
            for(const auto &actual:(facts->admitted?facts->admitted->plan():execution->query).stages)if(actual.id==stage)
                for(const auto &candidate:actual.tasks)if(candidate.id==task)return candidate;
            throw std::runtime_error("chained loss has no actual native Task");
        };
        const auto consumes=[&](const PlanTask &task,const ResultManifest &manifest,const OutputFile &file) {
            for(const auto &input:task.inputs)if(input.producer && input.producer->stage_id==manifest.identity.stage_id && input.producer->port==file.port) {
                const auto &producer=*input.producer;
                if(!input.shuffle) {
                    if(producer.task_id==manifest.identity.task_id && producer.partition==file.partition)return true;
                } else {
                    std::vector<uint32_t> maps;
                    for(const auto &stage:(facts->admitted?facts->admitted->plan():execution->query).stages)if(stage.id==producer.stage_id)
                        for(const auto &map:stage.tasks)maps.push_back(map.id);
                    std::sort(maps.begin(),maps.end());auto map=std::lower_bound(maps.begin(),maps.end(),manifest.identity.task_id);
                    const auto slot=size_t(map-maps.begin());
                    if(map!=maps.end() && *map==manifest.identity.task_id && slot>=input.shuffle->map_begin && slot<input.shuffle->map_end &&
                        file.partition>=producer.partition && file.partition<input.shuffle->bucket_end)return true;
                }
            }
            return false;
        };
        const auto erase=[&](const ResultManifest &manifest,const OutputFile &file) {
            if(!file.rows || !file.bytes)return false;
            for(const auto &worker:loss_workers) {
                const auto path=worker.first/ "tmp" / ("session-" +worker.second)/"tasks"/remote_task_key(manifest.identity)/"output"/output_file_name(file.port,file.partition);
                if(fs::is_regular_file(path)) { check(fs::remove(path),"cannot remove exact chained Shuffle payload");removed.push_back(manifest.identity);return true; }
            }
            return false;
        };
        std::set<uint32_t> new_branches;
        std::optional<uint32_t> preserved_sibling;
        SchedulingHooks hooks;
        hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &consumer) {
            if(shared_graph_loss) {
                if(!facts->admitted || !removed.empty())return true;
                const auto &old=execution->query.stages;
                const auto was_present=[&](uint32_t id) {
                    return std::any_of(old.begin(),old.end(),[&](const auto &stage) { return stage.id==id; });
                };
                if(was_present(consumer.stage_id))return true;
                const auto parents=[](const PlanStage &stage) {
                    std::set<uint32_t> result;
                    for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
                        if(input.producer)result.insert(input.producer->stage_id);
                    return result;
                };
                const auto &stages=facts->admitted->plan().stages;
                const auto branch=std::find_if(stages.begin(),stages.end(),[&](const auto &stage) { return stage.id==consumer.stage_id; });
                check(branch!=stages.end(),"dispatched branch is absent from the installed graph");
                for(auto parent:parents(*branch)) {
                    if(!was_present(parent))continue;
                    for(const auto &stage:stages)
                        if(!was_present(stage.id) && parents(stage).count(parent))new_branches.insert(stage.id);
                    if(new_branches.size()!=2) {new_branches.clear();continue;}
                    if (after_sibling) {
                        const auto healthy=*new_branches.begin();
                        if (consumer.stage_id==healthy) return true;
                        const auto complete=std::find_if(facts->generations.begin(),facts->generations.end(),
                            [&](const auto &value) { return value->statistics.stage_id==healthy; });
                        if (complete==facts->generations.end()) return false;
                        preserved_sibling=healthy;
                    }
                    const auto &task=task_for(consumer.stage_id,consumer.task_id);
                    for(const auto &generation:facts->generations)if(generation->statistics.stage_id==parent)
                        for(const auto &manifest:generation->blocks.producers)for(const auto &file:manifest->outputs)
                            if(consumes(task,*manifest,file) && erase(*manifest,file))return true;
                    new_branches.clear();
                }
                return true;
            }
            if(loss_workers.empty() || consumer.stage_id!=loss_consumer)return true;
            if(cancel && failed_consumer && consumer.task_id==*failed_consumer && consumer.attempt_id>0) {
                {std::lock_guard<std::mutex> lock(cancel_mutex);cancel_ready=true;}cancel_changed.notify_all();return false;
            }
            if((!exhaust && !removed.empty()) || injected.count(consumer.attempt_id) ||
                (failed_consumer && consumer.task_id!=*failed_consumer))return true;
            check(facts->submitted==(before_result?0U:1U) && facts->generations.size()>=frontier,
                "chained loss must occur in its intended source Result phase");
            const auto &task=task_for(consumer.stage_id,consumer.task_id);
            if(loss_mode==7) {
                using Loss=std::pair<std::shared_ptr<const ResultManifest>,OutputFile>;
                const std::function<bool(const PlanTask &,std::vector<Loss> &,size_t)> collect=
                    [&](const PlanTask &reader,std::vector<Loss> &path,size_t level) {
                        check(level<hash_cuts,"deep loss path must follow the actual acyclic Hash chain");
                        for(auto source=facts->generations.rbegin();source!=facts->generations.rend();++source)
                            for(const auto &manifest:(*source)->blocks.producers)for(const auto &file:manifest->outputs) {
                                if(!file.rows || !file.bytes || !consumes(reader,*manifest,file))continue;
                                const auto &mapper=task_for(manifest->identity.stage_id,manifest->identity.task_id);
                                std::vector<Loss> prefix;
                                if(std::any_of(mapper.inputs.begin(),mapper.inputs.end(),[](const auto &input) { return bool(input.producer); }) &&
                                    !collect(mapper,prefix,level+1))continue;
                                prefix.push_back({manifest,file});path=std::move(prefix);return true;
                            }
                        return false;
                    };
                std::vector<Loss> path;
                if(hash_dag) {
                    std::set<uint32_t> seen;
                    const std::function<bool(const PlanTask &)> graph=[&](const PlanTask &reader) {
                        std::set<uint32_t> parents;
                        for(const auto &input:reader.inputs)if(input.producer)parents.insert(input.producer->stage_id);
                        for(auto parent:parents) {
                            if(seen.count(parent))continue;
                            bool found=false;
                            for(auto source=facts->generations.rbegin();source!=facts->generations.rend() && !found;++source) {
                                if((*source)->statistics.stage_id!=parent)continue;
                                for(const auto &manifest:(*source)->blocks.producers) {
                                    for(const auto &file:manifest->outputs)if(file.rows && file.bytes && consumes(reader,*manifest,file)) {
                                        const auto previous_seen=seen;const auto previous_size=path.size();
                                        if(!graph(task_for(parent,manifest->identity.task_id))) {
                                            seen=previous_seen;path.resize(previous_size);continue;
                                        }
                                        seen.insert(parent);path.emplace_back(manifest,file);found=true;break;
                                    }
                                    if(found)break;
                                }
                            }
                            if(!found)return false;
                        }
                        return true;
                    };
                    if(!graph(task))return true;
                } else if(!collect(task,path,0))return true;
                check(path.size()==hash_cuts,"deep cascade must select one consumed block from every actual Hash producer");
                for(const auto &loss:path)check(erase(*loss.first,loss.second),"cannot remove the selected deep cascade payload");
                injected.insert(consumer.attempt_id);failed_consumer=consumer.task_id;return true;
            }
            const auto &outer=facts->generations.back();
            for(const auto &manifest:outer->blocks.producers)for(const auto &file:manifest->outputs) {
                if(!file.rows || !file.bytes || !consumes(task,*manifest,file))continue;
                if(loss_mode==1) {
                    // Select an inner block actually consumed by this exact
                    // outer mapper, using original Task inputs/map bounds.
                    const auto &mapper=task_for(manifest->identity.stage_id,manifest->identity.task_id);
                    bool lost=false;
                    for(auto source=facts->generations.rbegin();source!=facts->generations.rend() && !lost;++source)
                        for(const auto &map:(*source)->blocks.producers) {
                            for(const auto &block:map->outputs)if(consumes(mapper,*map,block) && erase(*map,block)) { lost=true;break; }
                            if(lost)break;
                        }
                    if(!lost)continue;
                }
                if(erase(*manifest,file)) { injected.insert(consumer.attempt_id);failed_consumer=consumer.task_id;return true; }
                check(loss_mode!=1,"chained cascade removed inner data without its outer payload");
            }
            return true; // An empty reducer has no payload to remove; try the next Task.
        };
        const auto suffix=(loss_workers.empty()?std::to_string(mode):"loss-"+std::to_string(loss_mode))+(after_sibling?"-after-sibling":"")+(different_intervals?"-different-intervals":"");
        test::RegisteredCoordinator coordinator(directory.path/("source-chain-result-"+std::to_string(hash_cuts)+"-"+(hash_dag?"dag-":"")+(sort_final?"sorted-":"")+(final_loss?"final-loss-":"")+(partial_earlier?"partial-":"")+(coalesce_earlier?"earlier-":"")+std::string(coalesce_intermediate?"intermediate-":coalesce_terminal?"coalesced-":"conservative-")+suffix),workers,options,hooks);
        std::future<bool> cancellation;
        struct StopCancellation {
            std::mutex &mutex;std::condition_variable &changed;bool &stop;
            ~StopCancellation() { {std::lock_guard<std::mutex> lock(mutex);stop=true;}changed.notify_all(); }
        } stop{cancel_mutex,cancel_changed,cancel_stop};
        if(cancel)cancellation=std::async(std::launch::async,[&] {
            std::unique_lock<std::mutex> lock(cancel_mutex);cancel_changed.wait(lock,[&] { return cancel_ready || cancel_stop; });
            if(!cancel_ready)return false;lock.unlock();return coordinator.request_cancel();
        });
        auto definition=CompiledQuery(execution->query).bind_execution(coordinator.query_id());definition.result_action_factory={};
        auto action=factory->create();
        timing.next("execution");
        if(exhaust || cancel) {
            std::exception_ptr failure;bool cancelled=false;
            try { (void)action->execute(coordinator,std::move(definition),QueryResultDelivery::LocalFile); }
            catch(const Cancelled &) { cancelled=true;failure=std::current_exception(); } catch(...) { failure=std::current_exception(); }
            {std::lock_guard<std::mutex> lock(cancel_mutex);cancel_stop=true;}cancel_changed.notify_all();
            if(cancel)check(cancellation.get() && cancelled,"in-flight chained recovery must preserve actual native cancellation");
            // NativeJobExecution registers the Result Job at its first
            // accepted Stage round. Pre-Result failures cannot register it.
            const auto expected_results=before_result?0U:1U;
            if (!failure || removed.size()!=(exhaust?2U:1U) || facts->jobs!=expected_results ||
                    facts->submitted!=expected_results || facts->results!=expected_results ||
                    facts->closed!=1 || !facts->error || facts->final)
                throw std::runtime_error("chained recovery failure did not settle the original Result: mode=" +
                    std::to_string(loss_mode) + " cuts=" + std::to_string(hash_cuts) +
                    " failure=" + std::to_string(bool(failure)) + " removed=" + std::to_string(removed.size()) +
                    " jobs=" + std::to_string(facts->jobs) + " submitted=" + std::to_string(facts->submitted) +
                    " results=" + std::to_string(facts->results) + " closed=" + std::to_string(facts->closed) +
                    " error=" + std::to_string(bool(facts->error)) + " final=" + std::to_string(facts->final));
            if(coalesce_intermediate) {
                // Each independent branch and the common two-input Join
                // install their read domain before submission. The terminal
                // Result adds one installation only after that frontier.
                const size_t middle_versions=hash_dag?3U:before_result && partial_earlier?frontier:(coalesce_earlier?hash_cuts-1:1U);
                check(facts->installations.size()==middle_versions+(before_result?0U:1U),
                    "recovery failure must preserve independently installed source versions without another Result submission");
                for(size_t i=1;i<facts->installations.size();++i)
                    check(facts->installations[i].first==facts->installations[i-1].second,
                        "recovery failure must retain the exact installed snapshot chain");
            }
            if(exhaust) {
                size_t fetched=0;
                for(const auto &attempt:coordinator.attempts())fetched+=attempt.identity.stage_id==loss_consumer &&
                    failed_consumer && attempt.identity.task_id==*failed_consumer && attempt.state=="fetch_failed";
                check(fetched==2,"chained exhaustion must consume the existing two-attempt FetchFailed budget");
            }
            action.reset();factory={};execution.reset();heap.collect();
            check(runtime_probe.expired(),"failed chained recovery retained its Session Runtime");continue;
        }
        auto result=action->execute(coordinator,std::move(definition),QueryResultDelivery::LocalFile);
        timing.next("oracle_and_assertions");
        const auto expected=hash_dag?"SELECT l.value,count(*) FROM "+source+" l JOIN "+source+" r ON l.key=r.key WHERE r.value IS NOT NULL GROUP BY l.value":
            std::string("SELECT key,")+(partial_earlier?"max(value)":"count(*)")+" FROM "+
            (partial_earlier?"(SELECT key,count(*) AS value FROM "+source+" GROUP BY key)":source)+" GROUP BY key";
        check(oracle.query("SELECT * FROM ((SELECT * FROM read_parquet("+sql_string(result.artifact.string())+") EXCEPT ALL "+expected+") UNION ALL ("+expected+
            " EXCEPT ALL SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")))").rows==0,"chained Result differs from oracle");
        if(shared_graph_loss) {
            check(removed.size()==1 && new_branches.size()==2,"expected one loss on a retained Shuffle shared by two new branches");
            size_t map_retries=0;
            bool fetched=false,repaired=false;
            std::set<uint32_t> selected_branches;
            for(const auto &attempt:coordinator.attempts()) {
                const auto &id=attempt.identity;
                if(new_branches.count(id.stage_id)) {
                    fetched |= attempt.state=="fetch_failed";
                    if(attempt.state=="selected")selected_branches.insert(id.stage_id);
                }
                if(id.stage_id==removed.front().stage_id && id.attempt_id>0) {
                    ++map_retries;
                    repaired |= id.task_id==removed.front().task_id && attempt.state=="selected";
                }
            }
            check(facts->jobs==1 && fetched && repaired && map_retries==1 && selected_branches==new_branches,
                "expected one shared map retry and completed output from both installed branches");
            if (after_sibling) {
                check(preserved_sibling.has_value(),"loss must follow completed sibling publication");
                size_t publications=0, selected=0, attempts=0;
                for (const auto &value:facts->generations)
                    publications+=value->statistics.stage_id==*preserved_sibling;
                for (const auto &attempt:coordinator.attempts()) if (attempt.identity.stage_id==*preserved_sibling) {
                    check(attempt.identity.attempt_id<=1 && attempt.state!="fetch_failed",
                        "completed sibling must rebuild once without a read failure");
                    selected+=attempt.state=="selected";
                    ++attempts;
                }
                check(publications==2 && selected==1 && attempts==2,"shared generation invalidation must rebuild the completed sibling exactly once");
            }
            std::set<size_t> installed_sizes;
            std::set<std::vector<uint32_t>> installed_boundaries;
            for (auto branch : new_branches) {
                const auto &stages = facts->admitted->plan().stages;
                const auto installed = std::find_if(stages.begin(),stages.end(),[&](const auto &stage) { return stage.id == branch; });
                check(installed != stages.end() && installed->shuffle_reads.size() == 1 &&
                    installed->shuffle_reads.front().revision == 1 &&
                    (installed->tasks.size() == 1 || (different_intervals && installed->tasks.size() == 2)),
                    "both shared-input consumers must install their own coalesced read");
                installed_sizes.insert(installed->tasks.size());
                installed_boundaries.insert(installed->shuffle_reads.front().boundaries);
            }
            if (different_intervals) check(facts->distinct_read_checks>=2 && installed_sizes==std::set<size_t>{1,2} &&
                installed_boundaries==std::set<std::vector<uint32_t>>{{0,4},{0,2,4}},
                "shared consumers must retain distinct one- and two-interval layouts after recovery");
            std::cout<<"SOURCE_SHARED_GRAPH_RECOVERY map_retries="<<map_retries
                <<" selected_branches="<<selected_branches.size()<<'\n';
            return;
        }
        size_t selected=0;
        for(const auto &attempt:coordinator.attempts())selected+=attempt.identity.stage_id==facts->result_stage && attempt.state=="selected";
        const bool middle_merged=!hash_dag && coalesce_intermediate && (mode==0 || mode==3);
        const bool merged=mode==3 || ((coalesce_terminal || coalesce_intermediate) && mode==0);
        check(facts->jobs==1 && selected==(merged?1U:result_tasks) && result_tasks>1,
            "chained Result must select source terminal boundaries within one native Job");
        if(middle_merged) {
            size_t maps=0;
            for(const auto &attempt:coordinator.attempts())maps+=attempt.identity.stage_id==outer_producer && attempt.state=="selected";
            check(maps==1,"intermediate source admission must reduce only its mapper Tasks");
            if(partial_earlier) {
                size_t earlier_maps=0;
                for(const auto &attempt:coordinator.attempts())earlier_maps+=attempt.identity.stage_id==earlier_partial_stage && attempt.state=="selected";
                check(earlier_maps==1,"earlier Partial must execute its admitted mapper domain");
                size_t final_maps=0;
                for(const auto &attempt:coordinator.attempts())final_maps+=attempt.identity.stage_id==earlier_final_stage && attempt.state=="selected";
                check(final_maps==1,"intermediate Final must execute its independently admitted mapper domain");
            }
            if(mode<3) {
                check(facts->installations.size()==(coalesce_earlier?hash_cuts:2U) && facts->installations.back().second==facts->admitted,
                    "one Job must install each source decision independently");
                for(size_t i=1;i<facts->installations.size();++i)check(facts->installations[i].first==facts->installations[i-1].second,
                    "each source decision must follow the latest exact installed snapshot");
            }
        }
        // The common read-group replay admits both independent branches and
        // the aligned two-input Join, each behind its own submission fence.
        const size_t dag_middle_merges=hash_dag && coalesce_intermediate && mode==0 ? 3U : 0U;
        if(mode<3)check(facts->proposals==(size_t(merged)+dag_middle_merges+(middle_merged?(coalesce_earlier?hash_cuts-1:1U):0U)) && facts->installed==(size_t(merged)+dag_middle_merges+(middle_merged?(coalesce_earlier?hash_cuts-1:1U):0U)) && facts->results==1 && facts->submitted==1 &&
            facts->rejected==(hash_dag?(merged?3U-dag_middle_merges:mode==2?4U:1U):(merged?0U:(coalesce_intermediate && mode==2)?(coalesce_earlier?hash_cuts:2U):1U)) && facts->closed==1 && facts->generations.size()==hash_cuts+(loss_workers.empty()?0U:loss_mode==7?hash_cuts:loss_mode==1?2U:1U) && facts->final && !facts->error,
            ("chained source action must consume its receipt, submit one Result and publish actual native completion: mode=" + std::to_string(mode) +
             " loss_mode=" + std::to_string(loss_mode) + " jobs=" + std::to_string(facts->jobs) +
             " proposals=" + std::to_string(facts->proposals) + " installed=" + std::to_string(facts->installed) +
             " results=" + std::to_string(facts->results) + " submitted=" + std::to_string(facts->submitted) +
             " rejected=" + std::to_string(facts->rejected) + " closed=" + std::to_string(facts->closed) +
             " generations=" + std::to_string(facts->generations.size()) + " cuts=" + std::to_string(hash_cuts) +
             " final=" + std::to_string(facts->final) + " error=" + std::to_string(bool(facts->error))).c_str());
        if(!loss_workers.empty()) {
            check(removed.size()==(loss_mode==7?hash_cuts:loss_mode==1?2U:1U),"chained recovery did not remove the intended selected payloads");
            for(size_t index=0;index<removed.size();++index) {
                const auto &lost=removed[index];
                std::set<uint32_t> consumers;
                if(loss_mode==1 || loss_mode==7)for(size_t child=index+1;child<removed.size();++child) {
                    const auto &actual=task_for(removed[child].stage_id,removed[child].task_id);
                    for(const auto &input:actual.inputs)if(input.producer && input.producer->stage_id==lost.stage_id)consumers.insert(removed[child].stage_id);
                }
                if(consumers.empty())consumers.insert(loss_consumer);
                bool fetched=false,repaired=false;uint64_t previous=0;size_t generations=0;
                for(const auto &attempt:coordinator.attempts()) {
                    fetched|=attempt.state=="fetch_failed" && consumers.count(attempt.identity.stage_id);
                    repaired|=attempt.identity.stage_id==lost.stage_id && attempt.identity.task_id==lost.task_id &&
                        attempt.identity.attempt_id>lost.attempt_id && attempt.state=="selected";
                }
                for(const auto &generation:facts->generations)if(generation->statistics.stage_id==lost.stage_id) {
                    check(generation->generation>previous,"chained replacement generations must increase");previous=generation->generation;++generations;
                }
                check(fetched && repaired && generations==2 && std::find(facts->invalidated.begin(),facts->invalidated.end(),lost)!=facts->invalidated.end(),
                    "chained loss must pass FetchFailed, exact invalidation and native producer retry");
            }
        }
        rejects([&] { (void)action->execute(coordinator,{},QueryResultDelivery::LocalFile); });
        timing.next("cleanup");
        action.reset();factory={};execution.reset();heap.collect();
        check(runtime_probe.expired(),"chained Result action retained its Session Runtime after close");
    }
}

enum class SourceRecoveryPart { Initial, Intermediate, Nested };

void source_shuffle_recovery(const Directory &directory, SourceRecoveryPart part) {
    DuckDBExecutor oracle((directory.path/"source-recovery-oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    FileBackedShuffleFixture outputs;
    const auto first_root=directory.path/"source-recovery-worker-a",second_root=directory.path/"source-recovery-worker-b";
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",first_root),second({"127.0.0.1",0},"127.0.0.1",second_root);
    outputs.restore();first.start();second.start();
    e::PlanningHeapHost heap;
    const std::vector<std::pair<fs::path,std::string>> files{{first_root,first.incarnation()},{second_root,second.incarnation()}};
    if (part == SourceRecoveryPart::Initial) {
        source_coalesced_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files);
        source_coalesced_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,true);
    }
    if (part == SourceRecoveryPart::Nested) {
        for(int mode=0;mode<8;++mode)
            source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,mode,false,true,5,false,false,false,false,true);
        return;
    }
    const int first_mode = part == SourceRecoveryPart::Initial ? 0 : 4;
    const int end_mode = part == SourceRecoveryPart::Initial ? 4 : 7;
    for(int mode=first_mode;mode<end_mode;++mode) {
        source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,mode);
        source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,mode,true);
        source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,mode,false,true);
        source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,mode,false,true,3);
        source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,mode,false,true,3,true);
        source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,mode,false,true,4,true,true);
    }
    if (part == SourceRecoveryPart::Initial) return;
    source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,7,false,true,5);
    source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,7,false,true,5,true);
    source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,7,false,true,6,true,true);
    for(int mode=4;mode<=6;++mode)
        source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,mode,false,true,4,true,true,true);
    for(int mode=0;mode<7;++mode)
        source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,mode,false,true,4,true,true,mode>=4,true);
    source_chained_result_driver(directory,fixed,source,oracle,{first.endpoint(),second.endpoint()},heap,files,7,false,true,6,true,true,false,true);
}

// Exercise the public application configuration, without a fixture service or
// custom revision provider. The existing Coordinator invokes the actual action.
DeliveredQueryResult execute_source_action(test::RegisteredCoordinator &coordinator,const CompiledQuery &query) {
    auto copy=query;
    auto definition=std::move(copy).bind_execution(coordinator.query_id());
    auto factory=std::move(definition.result_action_factory);
    if(!factory)return coordinator.execute_result(std::move(definition),QueryResultDelivery::LocalFile);
    auto action=factory->create();check(bool(action),"source integration requires its actual Result action");
    return action->execute(coordinator,std::move(definition),QueryResultDelivery::LocalFile);
}

void source_application_entry(const Directory &directory,const TableDefinition &fixed,const std::string &source,
        DuckDBExecutor &oracle,const std::vector<Endpoint> &workers, bool spark) {
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    NativeReadPlanningApplication application(runtime,context);
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    conf->set_conf_string("spark.sql.adaptive.enabled","true");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled","true");
    conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations","true");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst","true");
    auto query = test::scan_query_fixture("orders", fixed);
    auto &block = query.native_blocks.front();
    const auto key = test::query_column(query, 1, "key");
    block.aggregation = true;
    block.groups = {key};
    block.aggregates = {{"count_star", {LogicalTypeId::BigInt}, {}}};
    const auto rows = test::aggregate_reference({LogicalTypeId::BigInt}, 1, false);
    if (spark) {
        query.dialect = NativeQueryDialect::Spark401V1;
        query.spark_ansi = false;
        const auto value = cast_expression(test::query_column(query, 1, "value"), {LogicalTypeId::Double});
        block.aggregates.push_back({"corr", {LogicalTypeId::Double}, {value, value}});
        const auto denominator = arithmetic_expression(ExpressionKind::Subtract, key, integer_expression(1));
        const auto ratio = arithmetic_expression(ExpressionKind::Divide, cast_expression(rows, {LogicalTypeId::Double}),
            cast_expression(denominator, {LogicalTypeId::Double}));
        test::query_outputs(query, {{"key", key}, {"rows", rows}, {"ratio", ratio},
            {"coefficient", test::aggregate_reference({LogicalTypeId::Double}, 2)}});
    } else {
        test::query_outputs(query, {{"key", key}, {"rows", rows}});
    }
    const auto configuration=[](e::PlanningOwnerAccess &) {
        NativeReadPlanningConfiguration value;value.source_coalesced_aqe=true;
        value.session.planner.join_selection.join_selection.num_shuffle_partitions=4;
        value.session.preparations.requirements.num_shuffle_partitions=4;
        value.session.preparations.requirements.default_num_shuffle_partitions=4;
        return value;
    };
    auto execution=application.compile(query,{{"orders",fixed}},conf,configuration,
        {p::PlanId(190),0},p::SessionId(191),[] {},scalar_storage_schema(block.output_schema));
    check(bool(execution.query.result_action_factory),"explicit application source mode did not install its actual Result action");
    const auto &stages = execution.query.stages;
    const auto terminal = std::find_if(stages.begin(), stages.end(), [&](const auto &stage) {
        return stage.id == execution.query.result_stage;
    });
    check(terminal != stages.end() && terminal->tasks.size() == 4,
        "source AQE must start with the configured four reducers before coalescing");
    if (spark) {
        check(execution.query.udf_bindings.find("logical=DIVIDE physical=main./ kernel=GuardedFloatingNull") != std::string::npos &&
            execution.query.udf_bindings.find("logical=CORR physical=main.corr_null kernel=Aggregate") != std::string::npos,
            "source AQE lost the non-ANSI division or default Spark correlation binding");
        // Mutating the caller's descriptor must not affect the deferred Result action.
        query.spark_ansi = true;
    }
    NetworkOptions options;options.task_timeout_ms=60000;options.admission_timeout_ms=60000;
    const auto name = spark ? "source-application-spark" : "source-application-entry";
    test::RegisteredCoordinator coordinator(directory.path / name, workers, options);
    auto result=execute_source_action(coordinator,execution.query);
    size_t selected=0;
    for(const auto &attempt:coordinator.attempts())
        selected+=attempt.state=="selected" && attempt.identity.stage_id==execution.query.result_stage;
    check(selected==1,"explicit application source mode did not install source coalesced Tasks");
    // Key 1 divides by zero. The NULL key has exactly one non-NULL pair
    // across the physical files, where unmarked CORR would return NaN.
    const auto expected = spark ?
        "SELECT key, count(*), count(*)::DOUBLE / NULLIF(key - 1, 0)::DOUBLE, "
        "CASE WHEN count(value) = 1 THEN NULL ELSE corr(value::DOUBLE, value::DOUBLE) END FROM " +
        source + " GROUP BY key" : "SELECT key,count(*) FROM " + source + " GROUP BY key";
    check(oracle.query("SELECT * FROM ((SELECT * FROM read_parquet("+sql_string(result.artifact.string())+") EXCEPT ALL "+expected+") UNION ALL ("+expected+
        " EXCEPT ALL SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")))").rows==0,"source application result differs from oracle");
    auto scan=test::scan_query_fixture("orders",fixed);
    rejects([&] { (void)application.compile(scan,{{"orders",fixed}},conf,configuration,{p::PlanId(192),0},p::SessionId(193),[] {}); });
}

class SourceRebalanceInput final : public c::Rule<c::LogicalPlan> {
    struct GCArgs { bool nested, round_robin; };
    friend struct c::NodeFactory<SourceRebalanceInput>;
    static GCArgs prepare(e::PlanningOwnerAccess &,bool nested,bool round_robin) { return {nested,round_robin}; }
public:
    SourceRebalanceInput(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Rule(access,"test.SourceRebalanceInput",true),nested_(args.nested),round_robin_(args.round_robin) {}
    Ptr apply(const Ptr &plan) const override {
        auto access=e::CurrentAccess::get();
        if (plan->exists([&](const Ptr &node) {
                return bool(access.cast<const e::adaptive::LogicalQueryStage>(node)) ||
                    bool(access.cast<const c::RebalancePartitions>(node));
            })) return plan;
        const c::LogicalPlan::Expressions keys{plan->output().at(0)};
        auto input=make<c::RebalancePartitions>(round_robin_?c::LogicalPlan::Expressions{}:keys,plan,
            std::optional<int32_t>{4});
        // The nested writer must retain its own repartitioning after the
        // upstream Rebalance splits reducers. Use a different routing key.
        if (nested_) return make<c::RepartitionByExpression>(
            c::LogicalPlan::Expressions{plan->output().at(1)}, input, std::optional<int32_t>{4});
        return input;
    }
private:
    bool nested_;
    bool round_robin_;
};

enum class RebalancePolicy { Disabled, DefaultTarget, TinyTarget };

void check_rebalance_reads(const ExecutionPlan &plan, const PlanStage &consumer,
        const CoalescedDriverFacts &facts, bool round_robin, bool split, const char *scenario) {
    const PlanShuffleDomains domains(plan);
    std::set<std::pair<uint32_t, uint32_t>> cells;
    uint64_t total = 0, largest = 0;
    std::vector<uint64_t> rows;
    // Measure the first published input, independent of subsequent loss and retry.
    check(!facts.generations.empty(), "missing Rebalance input");
    const auto &source = *facts.generations.front();
    for (const auto &task : consumer.tasks) {
        check(task.inputs.size() == 1 && task.inputs.front().producer && task.inputs.front().shuffle,
            "expected a single Rebalance rectangle");
        const auto &input = task.inputs.front();
        const auto &domain = domains.check(input);
        const auto &ref = *input.producer;
        const auto &range = *input.shuffle;
        check(ref.stage_id == source.statistics.stage_id && domain.maps->size() == 3 &&
            domain.buckets == 4 && range.bucket_end == ref.partition + 1,
            "Rebalance changed its original mapper or reducer domain");
        uint64_t bytes = 0, count = 0;
        for (auto index = range.map_begin; index < range.map_end; ++index) {
            const auto id = domain.maps->at(index);
            check(cells.emplace(id, ref.partition).second, "overlapping Rebalance rectangles");
            const auto &maps = source.blocks.producers;
            const auto map = std::find_if(maps.begin(), maps.end(),
                [&](const auto &item) { return item->identity.task_id == id; });
            check(map != maps.end(), "missing published Rebalance mapper");
            for (const auto &file : (*map)->outputs) {
                if (file.port != ref.port || file.partition != ref.partition || !file.rows) continue;
                count += file.rows;
                bytes += file.bytes;
            }
        }
        rows.push_back(count);
        largest = std::max(largest, bytes);
        total += bytes;
    }
    std::sort(rows.begin(), rows.end());
    const auto expected = round_robin ? std::vector<uint64_t>(12, 1) :
        split ? std::vector<uint64_t>{0,0,0,3,3,3} : std::vector<uint64_t>{0,0,0,9};
    check(cells.size() == 12 && rows == expected && largest > 0, "wrong Rebalance coverage or row distribution");
    std::cout << "REBALANCE_READ scenario=" << scenario << " tasks=" << rows.size()
              << " cells=" << cells.size() << " largest_rows=" << rows.back()
              << " total_bytes=" << total << " largest_bytes=" << largest << '\n';
}

void source_rebalance_rectangle_replay(const Directory &directory,const std::vector<Endpoint> &workers,
        bool graph_replay, RebalancePolicy policy, bool nested=false,bool lose_map=false,bool round_robin=false) {
    const bool split = policy == RebalancePolicy::TinyTarget;
    const auto scenario = round_robin ? "round-robin-writer-loss" : lose_map ? "writer-loss" :
        nested ? "writer" : graph_replay ? "graph" : split ? "tiny" :
        policy == RebalancePolicy::DefaultTarget ? "default-target" : "disabled";
    const auto root=directory.path/("source-rectangle-"+std::string(scenario));
    fs::create_directories(root);
    DuckDBExecutor oracle((root/"oracle").string());
    const auto path=root/"source.parquet";
    const auto file=sql_string(path.string());
    const auto rows = round_robin ? "(1::BIGINT,11::BIGINT),(2,22),(3,33),(4,44)" :
        "(1::BIGINT,11::BIGINT),(1,22),(1,33)";
    oracle.query(std::string("COPY (SELECT * FROM (VALUES ")+rows+") t(key,route)) TO "+file+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({path,path,path});
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto host=std::make_shared<e::PlanningHeapHost>();
    NativeReadPlanningRoots roots;
    host->invoke([&](e::PlanningOwnerAccess &access) {
        auto thread=util::ThreadContext::bind_root();
        auto experimental=make<sql::ExperimentalMethods>();
        lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {make<SourceRebalanceInput>(nested,round_robin)});
        roots.catalog=access.export_root(make_bound_native_read_catalog(access));
        roots.hints=access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));
        roots.experimental=access.export_root(experimental);
        roots.diagnostics=access.export_root(make_native_read_log_diagnostics(access));
    });
    NativeReadPlanningApplication application(runtime,context,host,std::move(roots));
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    conf->set_conf_string("spark.sql.adaptive.enabled","true");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled","false");
    if (policy != RebalancePolicy::DefaultTarget)
        conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes","1");
    conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations","true");
    conf->set_conf_string("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled",
        policy == RebalancePolicy::Disabled ? "false" : "true");
    auto query=test::scan_query_fixture("source_rectangles",fixed);
    auto facts=std::make_shared<CoalescedDriverFacts>();
    auto execution=application.compile(query,{{"source_rectangles",fixed}},conf,[&](e::PlanningOwnerAccess &) {
        NativeReadPlanningConfiguration value;
        value.source_coalesced_aqe=true;
        value.session.preparations.optimize_out_repartition=false;
        if (graph_replay) value.session.adaptive_rules=make<e::adaptive::AdaptiveRulesHolder>(
            e::adaptive::AdaptiveRulesHolder::PhysicalRules{make<e::adaptive::OptimizeSkewInRebalancePartitions>()});
        value.decorate_source_revision=[facts](NativeAdaptiveRevisionDriverFactory next) {
            return [facts,next=std::move(next)](e::PlanningOwnerAccess &access,auto controller,auto base) {
                facts->result_stage=base->plan().result_stage;
                return std::make_unique<RecordedCoalescedRevision>(access,controller,std::move(base),facts,next);
            };
        };
        return value;
    },{p::PlanId(780),0},p::SessionId(781),[] {},scalar_storage_schema(query.native_blocks.front().output_schema));
    std::optional<TaskIdentity> removed;
    std::optional<TaskIdentity> affected;
    SchedulingHooks hooks;
    hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &identity) {
        if (!lose_map || removed || !facts->admitted) return true;
        const auto &plan=facts->admitted->plan();
        const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &value) {
            return value.id==identity.stage_id && value.exchanges.size()==1 && !value.tasks.empty() &&
                value.tasks.front().input_ports.front().kind==PartitionReadKind::MapRange;
        });
        if (stage==plan.stages.end()) return true;
        const auto &input=stage->tasks.at(identity.task_id).inputs.front();
        const auto &ref=*input.producer;
        const PlanShuffleDomains domains(plan);
        const auto &domain=domains.check(input);
        const auto &range=*input.shuffle;
        for (const auto &generation : facts->generations) {
            if (generation->statistics.stage_id!=ref.stage_id) continue;
            for (const auto &map : generation->blocks.producers) {
                if (!std::binary_search(domain.maps->begin()+range.map_begin,domain.maps->begin()+range.map_end,
                        map->identity.task_id)) continue;
                for (const auto &file : map->outputs) {
                    if (file.port!=ref.port || file.partition<ref.partition || file.partition>=range.bucket_end ||
                            !file.rows || !file.bytes) continue;
                    for (const auto *worker : {"graph-worker-a","graph-worker-b"})
                        for (const auto &session : fs::directory_iterator(directory.path / worker / "tmp")) {
                            const auto block=session.path()/"tasks"/remote_task_key(map->identity)/"output"/
                                output_file_name(file.port,file.partition);
                            if (!fs::is_regular_file(block)) continue;
                            check(fs::remove(block),"cannot remove a selected upstream rectangle block");
                            removed=map->identity;
                            affected=identity;
                            return true;
                        }
                }
            }
        }
        return true;
    };
    test::RegisteredCoordinator coordinator(root/"coordinator",workers,{},hooks);
    const auto result=execute_source_action(coordinator,execution.query);
    check(facts->graph_installations.size()==size_t(graph_replay) && facts->submitted==1 &&
            bool(facts->admitted)==split,
        "source Rebalance rectangles must install once before Result submission");
    const auto &installed = graph_replay ? facts->graph_installations.front()->plan() :
        split ? facts->admitted->plan() : static_cast<const ExecutionPlan &>(execution.query);
    const auto terminal=std::find_if(installed.stages.begin(),installed.stages.end(),[&](const auto &stage) {
        return stage.id==installed.result_stage;
    });
    const auto consumer=nested?std::find_if(installed.stages.begin(),installed.stages.end(),[](const auto &stage) {
        return stage.exchanges.size()==1 && !stage.tasks.empty() && stage.tasks.front().input_ports.size()==1 &&
            stage.tasks.front().input_ports.front().kind==PartitionReadKind::MapRange;
    }):terminal;
    if (round_robin) {
        const auto reads=consumer!=installed.stages.end() && !consumer->tasks.empty() ?
            consumer->tasks.front().input_ports.front().exchange : 0;
        check(std::any_of(installed.stages.begin(),installed.stages.end(),[&](const auto &stage) {
            return std::any_of(stage.exchanges.begin(),stage.exchanges.end(),[&](const auto &edge) {
                return edge.id==reads && edge.kind==ExchangeKind::RoundRobin;
            });
        }),"new Hash writer must consume the original RoundRobin Exchange");
    }
    const auto expected_read = split ? PartitionReadKind::MapRange : PartitionReadKind::Shuffle;
    const size_t expected_tasks = round_robin ? 12 : split ? 6 : 4;
    if (consumer == installed.stages.end() || consumer->tasks.size() != expected_tasks ||
            !std::all_of(consumer->tasks.begin(), consumer->tasks.end(), [&](const auto &task) {
                return task.input_ports.size() == 1 && task.input_ports.front().kind == expected_read;
            })) {
        throw std::runtime_error("source Rebalance did not preserve the selected input domain: nested=" +
            std::to_string(nested) + " split=" + std::to_string(split) + " round_robin=" +
            std::to_string(round_robin) + " graph_replay=" + std::to_string(graph_replay) +
            " tasks=" + (consumer == installed.stages.end() ? "missing" : std::to_string(consumer->tasks.size())) +
            " expected=" + std::to_string(expected_tasks) + [&] {
                std::string shape;
                for (const auto &stage : installed.stages) {
                    shape += " stage=" + std::to_string(stage.id) + "/" + std::to_string(stage.tasks.size()) + " reads=";
                    if (!stage.tasks.empty()) for (const auto &input : stage.tasks.front().input_ports)
                        shape += std::to_string(unsigned(input.kind)) + "/" + std::to_string(input.exchange) + ",";
                }
                return shape;
            }());
    }
    check_rebalance_reads(installed, *consumer, *facts, round_robin, split, scenario);
    if (nested) check(terminal!=installed.stages.end() && terminal->tasks.size()==4 &&
            std::all_of(terminal->tasks.begin(),terminal->tasks.end(),[&](const auto &task) {
                return task.inputs.size()==1 && task.inputs.front().producer && task.inputs.front().shuffle &&
                    task.inputs.front().producer->stage_id==consumer->id &&
                    task.inputs.front().shuffle->map_begin==0 &&
                    task.inputs.front().shuffle->map_end==consumer->tasks.size();
            }),"downstream Result did not rebind the full fresh mapper domain");
    if (lose_map) {
        check(removed && affected &&
            std::find(facts->invalidated.begin(),facts->invalidated.end(),*removed)!=facts->invalidated.end(),
            "nested rectangle loss did not invalidate its exact selected mapper");
        size_t recomputed=0;
        bool fetch_failed=false,retried=false;
        for (const auto &attempt : coordinator.attempts()) {
            if (attempt.identity.stage_id==removed->stage_id && attempt.identity.attempt_id>0 &&
                    attempt.state=="selected") {
                check(attempt.identity.task_id==removed->task_id,"nested rectangle recovery recomputed another mapper");
                ++recomputed;
            }
            if (attempt.identity.stage_id==affected->stage_id && attempt.identity.task_id==affected->task_id) {
                fetch_failed |= attempt.state=="fetch_failed";
                retried |= attempt.identity.attempt_id>affected->attempt_id && attempt.state=="selected";
            }
        }
        check(recomputed==1 && fetch_failed && retried,"nested rectangle recovery did not reuse the installed writer domain");
    }
    const auto actual="SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")";
    const auto expected="SELECT * FROM read_parquet(["+file+","+file+","+file+"])";
    check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+
        ") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
        "source rectangle replay changed the result bag");
}
// Extend the actual prepared input. Rebuilding a raw relation here would bypass
// FinishAnalysis and native scan preparation, which precede extra rules.
class PreparedChainedApplicationInput final : public c::Rule<c::LogicalPlan> {
    using Connection=c::QualifiedNative<NativePlanningConnection>;
    using GCArgs=std::tuple<Connection,bool>;
    friend struct c::NodeFactory<PreparedChainedApplicationInput>;
    static GCArgs prepare(e::PlanningOwnerAccess &,NativePlanningConnection connection,bool empty) {
        return {c::qualify_native(std::move(connection)),empty};
    }
public:
    PreparedChainedApplicationInput(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Rule(access,"test.PreparedChainedApplicationInput"),fields_(std::move(args)) {}
    Ptr apply(const Ptr &plan) const override {
        auto access=e::CurrentAccess::get();
        if(plan->exists([&](const Ptr &node) { return bool(access.cast<const e::adaptive::LogicalQueryStage>(node)); }))return plan;
        return plan->transform_down([&](const Ptr &node)->std::optional<Ptr> {
            auto aggregate=access.cast<const c::Aggregate>(node);
            if(!aggregate || aggregate->child()->exists([&](const Ptr &child) {
                return bool(access.cast<const c::RepartitionByExpression>(child));
            }))return std::nullopt;
            const auto attrs=aggregate->child()->output();
            check(attrs.size()==2,"prepared chained fixture must retain key and value");
            Ptr child=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{attrs[1]},aggregate->child(),std::optional<int32_t>(4));
            if(fields_.get<1>()) {
                auto predicate=CatalystExpressionCompiler(*fields_.get<0>().get().get(),c::AttributeSeq(attrs)).bind_comparison(
                    make<c::EqualTo>(attrs[0],make<c::Literal>(d::Value::BIGINT(987654321))));
                child=make<c::Filter>(predicate,child);
            }
            return aggregate->with_new_children({child});
        });
    }
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor);fields_.Trace(visitor); }
private:
    c::PlanningFields<Connection,bool> fields_;
};
// One real shared cut, consumed twice inside the same native Stage. The
// logical fixture changes only the input bag; expected results are independent.
class SharedOccurrenceInput final : public c::Rule<c::LogicalPlan> {
    using GCArgs=std::tuple<bool>;friend struct c::NodeFactory<SharedOccurrenceInput>;
    static GCArgs prepare(e::PlanningOwnerAccess &,bool repartition=false) { return {repartition}; }
public:
    SharedOccurrenceInput(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Rule(access,"test.SharedOccurrenceInput",true),repartition_(std::get<0>(args)) {}
    Ptr apply(const Ptr &plan) const override {
        auto access=e::CurrentAccess::get();
        if (plan->exists([&](const Ptr &node) { return access.cast<const c::Union>(node) ||
                access.cast<const e::adaptive::LogicalQueryStage>(node); })) return plan;
        return plan->transform_down([&](const Ptr &node)->std::optional<Ptr> {
            const auto aggregate=access.cast<const c::Aggregate>(node);
            if (!aggregate) return {};
            const auto attrs=aggregate->child()->output();
            auto shared=aggregate->child();
            if (repartition_) shared=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{attrs[0]},shared,std::optional<int32_t>{});
            std::vector<e::PlanningBorrow<const c::NamedExpression>> aliases;
            for (const auto &attr : attrs) aliases.push_back(make<c::Alias>(attr,attr->name()));
            auto right=make<c::Project>(std::move(aliases),shared);
            return aggregate->with_new_children({make<c::Union>(c::LogicalPlan::Children{shared,right})});
        });
    }
private:
    bool repartition_;
};
class OccurrenceIntervals final : public c::Rule<e::SparkPlan> {
    using GCArgs=std::tuple<>;friend struct c::NodeFactory<OccurrenceIntervals>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    OccurrenceIntervals(e::PlanningOwnerAccess &access,GCArgs &&) noexcept : Rule(access,"test.OccurrenceIntervals",true) {}
    Ptr apply(const Ptr &plan) const override {
        auto access=e::CurrentAccess::get();
        size_t count=0;
        plan->foreach([&](const Ptr &node) { count+=bool(access.cast<const e::adaptive::AQEShuffleReadExec>(node)); });
        if (count!=4 || !plan->exists([&](const Ptr &node) { return bool(access.cast<const e::UnionExec>(node)); })) return plan;
        size_t ordinal=0;
        return plan->transform_down([&](const Ptr &node)->std::optional<Ptr> {
            const auto read=access.cast<const e::adaptive::AQEShuffleReadExec>(node);
            if (!read) return {};
            const auto stage=access.cast<const e::adaptive::ShuffleQueryStageExec>(read->child());
            check(stage && stage->shuffle()->output_partitioning()->num_partitions()==4,
                "occurrence fixture must read its actual four-bucket Stage");
            const auto stats=stage->map_stats();check(stats && stats->bytes_by_partition_id().size()==4,"occurrence fixture needs current MapStats");
            e::PartitionSpecs specs;
            const std::vector<int32_t> boundaries=ordinal++/2==0?std::vector<int32_t>{0,4}:std::vector<int32_t>{0,2,4};
            for (size_t i=1;i<boundaries.size();++i) {
                uint64_t bytes=0;for (int32_t j=boundaries[i-1];j<boundaries[i];++j) bytes+=stats->bytes_by_partition_id()[j];
                specs.push_back(std::make_shared<const e::CoalescedPartitionSpec>(boundaries[i-1],boundaries[i],bytes));
            }
            return make<e::adaptive::AQEShuffleReadExec>(stage,std::move(specs));
        });
    }
};
void source_occurrence_application(const Directory &directory,const TableDefinition &fixed,const std::string &source,
        DuckDBExecutor &oracle,const std::vector<Endpoint> &workers,
        const std::vector<std::pair<fs::path,std::string>> &files,int selected_mode) {
    for (int mode : {selected_mode}) {
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto host=std::make_shared<e::PlanningHeapHost>();NativeReadPlanningRoots roots;
        host->invoke([&](e::PlanningOwnerAccess &access) {
            auto thread=util::ThreadContext::bind_root();auto experimental=make<sql::ExperimentalMethods>();
            test::ExperimentalMethodsAccess::set_extra_optimizations(experimental,{make<SharedOccurrenceInput>()});
            roots.catalog=access.export_root(make_bound_native_read_catalog(access));roots.hints=access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));
            roots.experimental=access.export_root(experimental);roots.diagnostics=access.export_root(make_native_read_log_diagnostics(access));
        });
        NativeReadPlanningApplication application(runtime,context,host,std::move(roots));
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        conf->set_conf_string("spark.sql.shuffle.partitions","4");conf->set_conf_string("spark.sql.adaptive.enabled","true");
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled",mode==2?"false":"true");
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst","false");
        auto query=test::scan_query_fixture("orders",fixed);auto &block=query.native_blocks.front();
        TableDefinition relation({},fixed.schema);relation.snapshot=fixed.snapshot;
        query.relational->relations.push_back({2,"orders_right","orders_right",relation});
        block.inputs.push_back({2,0,"orders_right",fixed.schema});
        block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        block.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",
            test::query_column(query,1,"key"),test::query_column(query,2,"key"))});block.join_root=3;
        const auto key=test::query_column(query,1,"key");block.aggregation=true;block.groups={key};block.aggregates={{"count_star",{LogicalTypeId::BigInt},{}}};
        test::query_outputs(query,{{"key",key},{"rows",test::aggregate_reference({LogicalTypeId::BigInt},1,false)}});
        auto facts=std::make_shared<CoalescedDriverFacts>();facts->verify_distinct_reads=true;facts->verify_position_proof=true;
        auto execution=application.compile(query,{{"orders",fixed},{"orders_right",fixed}},conf,[&](e::PlanningOwnerAccess &) {
            NativeReadPlanningConfiguration value;value.source_single_hash_aqe=true;
            value.session.preparations.optimize_out_repartition=false;
            value.session.preparations.exchange_reuse=true;
            value.session.planner.join_selection.join_selection.testing=true;
            value.session.planner.join_selection.join_selection.force_apply_shuffled_hash_join="true";
            value.session.planner.join_selection.join_selection.auto_broadcast_join_threshold=-1;
            value.session.planner.join_selection.join_selection.num_shuffle_partitions=4;
            value.session.preparations.requirements.num_shuffle_partitions=4;
            value.session.preparations.requirements.default_num_shuffle_partitions=4;
            if (mode!=2) value.session.adaptive_rules=make<e::adaptive::AdaptiveRulesHolder>(
                e::adaptive::AdaptiveRulesHolder::PhysicalRules{},e::adaptive::AdaptiveRulesHolder::LogicalRules{},
                e::adaptive::AdaptiveRulesHolder::PhysicalRules{make<OccurrenceIntervals>()});
            value.decorate_source_revision=[facts,mode](NativeAdaptiveRevisionDriverFactory next) {
                if (mode==3) next=make_native_coalesced_revision_driver_factory();
                return [facts,next=std::move(next)](auto &access,auto controller,auto base) {
                    facts->result_stage=base->plan().result_stage;
                    return std::make_unique<RecordedCoalescedRevision>(access,controller,std::move(base),facts,next);
                };
            };
            return value;
        },{p::PlanId(890+mode),0},p::SessionId(900+mode),[] {},scalar_storage_schema(block.output_schema));
        std::optional<TaskIdentity> removed;std::optional<uint32_t> consumer;
        SchedulingHooks hooks;
        hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &task) {
            if (mode!=1 || removed || !facts->admitted) return true;
            for (const auto &stage : facts->admitted->plan().stages) {
                if (stage.id!=task.stage_id || stage.shuffle_reads.size()!=2 ||
                        !std::all_of(stage.shuffle_reads.begin(),stage.shuffle_reads.end(),[](const auto &group) { return group.revision==1; })) continue;
                consumer=stage.id;
                const auto producer_exchange=stage.shuffle_reads.front().inputs.front().exchange;
                for (const auto &materialization : facts->generations) for (const auto &manifest : materialization->blocks.producers)
                    for (const auto &output : manifest->outputs) {
                        if (!output.rows || !output.bytes) continue;
                        bool consumed=false;
                        for (const auto &port : facts->admitted->find_task(stage.id,task.task_id)->input_ports) if (port.exchange==producer_exchange)
                            for (auto index : port.inputs) {
                                const auto &input=facts->admitted->find_task(stage.id,task.task_id)->inputs.at(index);
                                consumed |= input.producer && input.shuffle && input.producer->stage_id==manifest->identity.stage_id &&
                                    input.producer->partition<=output.partition && output.partition<input.shuffle->bucket_end;
                            }
                        if (!consumed) continue;
                        for (const auto &worker : files) {
                            const auto path=worker.first/ "tmp" / ("session-" +worker.second)/"tasks"/remote_task_key(manifest->identity)/"output"/output_file_name(output.port,output.partition);
                            if (fs::is_regular_file(path) && fs::remove(path)) { removed=manifest->identity;return true; }
                        }
                    }
            }
            return true;
        };
        NetworkOptions options;options.task_timeout_ms=60000;options.admission_timeout_ms=60000;
        test::RegisteredCoordinator coordinator(directory.path/("occurrence-layouts-"+std::to_string(mode)),workers,options,hooks);
        auto result=execute_source_action(coordinator,execution.query);
        const auto expected="SELECT l.key,2*count(*) AS rows FROM "+source+" l JOIN "+source+" r ON l.key=r.key GROUP BY l.key";
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")";
        check(oracle.query("WITH a AS ("+actual+"), e AS ("+expected+") (SELECT * FROM a EXCEPT ALL SELECT * FROM e) UNION ALL (SELECT * FROM e EXCEPT ALL SELECT * FROM a)").rows==0,
            "same-consumer occurrence layouts changed the independent result bag");
        size_t installed=0;
        for (const auto &pair : facts->installations) for (const auto &stage : pair.second->plan().stages)
            if (stage.shuffle_reads.size()==2 && stage.shuffle_reads[0].revision && stage.shuffle_reads[1].revision) {
                check(stage.tasks.size()==3 && stage.shuffle_reads[0].inputs.front().exchange==stage.shuffle_reads[1].inputs.front().exchange,
                    "occurrence layouts must retain one real shared cut and three distinct reader Tasks");
                std::set<std::vector<uint32_t>> layouts{stage.shuffle_reads[0].boundaries,stage.shuffle_reads[1].boundaries};
                check(layouts==std::set<std::vector<uint32_t>>{{0,4},{0,2,4}},"one occurrence acquired another occurrence's interval");++installed;
            }
        check(mode>=2?installed==0:installed>0,"occurrence fixture did not observe the intended source installation switch");
        if (mode==1) {
            check(removed && consumer && facts->distinct_read_checks>=2,"same-consumer loss must exercise installed position authentication");
            size_t repairs=0;
            for (const auto &attempt : coordinator.attempts()) if (attempt.identity.stage_id==removed->stage_id && attempt.identity.attempt_id) {
                check(attempt.identity.task_id==removed->task_id && attempt.identity.attempt_id==1,"occurrence loss repaired an unrelated source map");++repairs;
            }
            check(repairs==1,"shared occurrence loss must repair its one missing map exactly once");
        }
    }
}
// A preparation extension that creates fresh physical objects. Its effects
// must be lowered before the source registry is constructed, exactly once.
class InitialPhysicalCopy final : public c::Rule<e::SparkPlan> {
    using GCArgs=std::tuple<>;friend struct c::NodeFactory<InitialPhysicalCopy>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    InitialPhysicalCopy(e::PlanningOwnerAccess &access,GCArgs &&) noexcept : Rule(access,"test.InitialPhysicalCopy",true) {}
    Ptr apply(const Ptr &plan) const override {
        auto access=e::CurrentAccess::get();
        // Runtime re-planning already contains fixed QueryStage boundaries.
        if (plan->exists([&](const Ptr &node) { return bool(access.cast<const e::adaptive::QueryStageExec>(node)); })) return plan;
        ++calls_;
        std::map<const e::SparkPlan *,Ptr> copies;
        const std::function<Ptr(const Ptr &)> copy=[&](const Ptr &node)->Ptr {
            if (const auto previous=copies.find(&*node);previous!=copies.end()) return previous->second;
            e::SparkPlan::Children children;
            for (auto child : node->children()) children.push_back(copy(child));
            auto result=node->make_copy(std::move(children));
            copies.emplace(&*node,result);return result;
        };
        return copy(plan);
    }
    size_t calls() const { return calls_; }
private:
    mutable size_t calls_=0;
};
// Ordinary by-column repartition shared through Union, without a Join-specific
// reuse qualification or a test-injected AQE read layout.
void source_repartition_application(const Directory &directory,const TableDefinition &fixed,const std::string &source,
        DuckDBExecutor &oracle,const std::vector<Endpoint> &workers,
        const std::vector<std::pair<fs::path,std::string>> &files,int mode) {
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto host=std::make_shared<e::PlanningHeapHost>();NativeReadPlanningRoots roots;
    host->invoke([&](e::PlanningOwnerAccess &access) {
        auto thread=util::ThreadContext::bind_root();auto experimental=make<sql::ExperimentalMethods>();
        test::ExperimentalMethodsAccess::set_extra_optimizations(experimental,{make<SharedOccurrenceInput>(true)});
        roots.catalog=access.export_root(make_bound_native_read_catalog(access));
        roots.hints=access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));
        roots.experimental=access.export_root(experimental);roots.diagnostics=access.export_root(make_native_read_log_diagnostics(access));
    });
    NativeReadPlanningApplication application(runtime,context,host,std::move(roots));
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    conf->set_conf_string("spark.sql.adaptive.enabled","true");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled",mode==2?"false":"true");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst","false");
    conf->set_conf_string("spark.sql.exchange.reuse",mode==3?"false":"true");
    if (mode==5 || mode==8) for (const auto *key : {"spark.sql.execution.removeRedundantProjects",
            "spark.sql.execution.removeRedundantSorts","spark.sql.execution.replaceHashWithSortAgg",
            "spark.sql.orderingAwareLimitOffset"}) conf->set_conf_string(key,mode==5?"false":"true");
    auto probe=std::make_shared<e::PlanningRoot<const InitialPhysicalCopy>>();
    auto query=test::scan_query_fixture("orders",fixed);auto &block=query.native_blocks.front();
    const auto key=test::query_column(query,1,"key");block.aggregation=true;block.groups={key};
    block.aggregates={{"count_star",{LogicalTypeId::BigInt},{}}};
    test::query_outputs(query,{{"key",key},{"rows",test::aggregate_reference({LogicalTypeId::BigInt},1,false)}});
    auto facts=std::make_shared<CoalescedDriverFacts>();
    auto execution=application.compile(query,{{"orders",fixed}},conf,[&](e::PlanningOwnerAccess &access) {
        NativeReadPlanningConfiguration value;value.source_single_hash_aqe=true;
        value.session.planner.join_selection.join_selection.num_shuffle_partitions=4;
        value.session.preparations.remove_redundant_projects=mode!=4 && mode!=8;
        if (mode==4 || mode==5 || mode==8) {
            value.session.preparations.remove_redundant_sorts=mode==5;
            value.session.preparations.replace_hash_with_sort_aggregate=mode==5;
            value.session.preparations.ordering_aware_limit_offset=mode==5;
        }
        if (mode==6 || mode==7) {
            auto rule=make<InitialPhysicalCopy>();*probe=access.export_root(rule);
            value.session.adaptive_rules=make<e::adaptive::AdaptiveRulesHolder>(
                mode==6?e::adaptive::AdaptiveRulesHolder::PhysicalRules{rule}:e::adaptive::AdaptiveRulesHolder::PhysicalRules{},
                e::adaptive::AdaptiveRulesHolder::LogicalRules{},e::adaptive::AdaptiveRulesHolder::PhysicalRules{},
                mode==7?e::adaptive::AdaptiveRulesHolder::PhysicalRules{rule}:e::adaptive::AdaptiveRulesHolder::PhysicalRules{});
        }
        value.session.preparations.optimize_out_repartition=false;
        value.session.preparations.exchange_reuse=mode!=3;
        value.session.preparations.requirements.num_shuffle_partitions=4;
        value.session.preparations.requirements.default_num_shuffle_partitions=4;
        value.decorate_source_revision=[facts,probe,mode](NativeAdaptiveRevisionDriverFactory next) {
            return [facts,probe,mode,next=std::move(next)](auto &access,auto controller,auto base) {
                if (*probe) check(access.borrow(*probe)->calls()==1,
                    "initial physical extension must run once before lowered source startup");
                const auto profile=controller->context()->session()->native_batch_preparation_options();
                check(profile && profile->remove_redundant_projects==(mode!=4 && mode!=5),
                    "native and source preparation must share the resolved query configuration");
                if (mode==4 || mode==5 || mode==8)
                    check(profile->remove_redundant_sorts==(mode==8) &&
                        profile->replace_hash_with_sort_aggregate==(mode==8) &&
                        profile->ordering_aware_limit_offset==(mode==8),
                        "initial and runtime preparation lost the optional-rule configuration snapshot");
                facts->result_stage=base->plan().result_stage;
                return std::make_unique<RecordedCoalescedRevision>(access,controller,std::move(base),facts,next);
            };
        };
        return value;
    },{p::PlanId(950+mode),0},p::SessionId(960+mode),[] {},scalar_storage_schema(block.output_schema));
    if (*probe) host->invoke([&](e::PlanningOwnerAccess &access) {
        check(access.borrow(*probe)->calls()==1,"initial physical extension was not lowered before compilation completed");
    });
    check(execution.query.stages.size()==size_t(mode==3?4:3),
        "by-column reuse switch must retain the intended actual producer domains");
    std::optional<TaskIdentity> removed;
    SchedulingHooks hooks;
    hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &task) {
        if (mode!=1 || removed || !facts->admitted || task.stage_id==facts->admitted->plan().result_stage) return true;
        const auto consumer=facts->admitted->find_task(task.stage_id,task.task_id);
        if (!consumer) return true;
        for (const auto &input : consumer->inputs) if (input.producer && input.shuffle)
            for (const auto &materialization : facts->generations) for (const auto &manifest : materialization->blocks.producers) {
                if (manifest->identity.stage_id!=input.producer->stage_id || manifest->identity.task_id!=input.producer->task_id) continue;
                for (const auto &output : manifest->outputs) {
                    if (!output.rows || !output.bytes || output.partition<input.producer->partition || output.partition>=input.shuffle->bucket_end) continue;
                    for (const auto &worker : files) {
                        const auto path=worker.first/ "tmp" / ("session-" +worker.second)/"tasks"/remote_task_key(manifest->identity)/"output"/output_file_name(output.port,output.partition);
                        if (fs::is_regular_file(path) && fs::remove(path)) { removed=manifest->identity;return true; }
                    }
                }
            }
        return true;
    };
    NetworkOptions options;options.task_timeout_ms=60000;options.admission_timeout_ms=60000;
    auto coordinator=std::make_unique<test::RegisteredCoordinator>(directory.path/("repartition-shared-"+std::to_string(mode)),workers,options,hooks);
    auto result=execute_source_action(*coordinator,execution.query);
    const auto expected="SELECT key,2*count(*) AS rows FROM "+source+" GROUP BY key";
    const auto actual="SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")";
    check(oracle.query("WITH a AS ("+actual+"), e AS ("+expected+") (SELECT * FROM a EXCEPT ALL SELECT * FROM e) UNION ALL (SELECT * FROM e EXCEPT ALL SELECT * FROM a)").rows==0,
        "shared by-column repartition changed the independent result bag");
    check(facts->final && facts->results==1 && !facts->generations.empty(),
        "by-column repartition must complete the actual source controller");
    size_t reductions=0;
    for (const auto &pair : facts->installations) for (const auto &after : pair.second->plan().stages)
        for (const auto &before : pair.first->plan().stages) if (before.id==after.id && after.tasks.size()<before.tasks.size()) ++reductions;
    check(mode==2?reductions==0:reductions>0,
        "by-column repartition must honor the default coalesce switch");
    if (mode==1) {
        check(bool(removed),"shared repartition loss must remove a selected input before its consumer executes");
        size_t repairs=0;
        for (const auto &attempt : coordinator->attempts()) if (attempt.identity.stage_id==removed->stage_id && attempt.identity.attempt_id) {
            check(attempt.identity.task_id==removed->task_id && attempt.identity.attempt_id==1,
                "shared repartition loss repaired an unrelated map");++repairs;
        }
        check(repairs==1,"shared repartition loss must repair the one missing map exactly once");
    }
    if (*probe) {
        coordinator.reset();*facts=CoalescedDriverFacts{};
        test::RegisteredCoordinator second(directory.path/("repartition-repeat-"+std::to_string(mode)),workers,options);
        auto repeated=execute_source_action(second,execution.query);
        const auto repeated_actual="SELECT * FROM read_parquet("+sql_string(repeated.artifact.string())+")";
        check(oracle.query("WITH a AS ("+repeated_actual+"), e AS ("+expected+") (SELECT * FROM a EXCEPT ALL SELECT * FROM e) UNION ALL (SELECT * FROM e EXCEPT ALL SELECT * FROM a)").rows==0,
            "repeated source action changed its independently checked input bag");
        host->invoke([&](e::PlanningOwnerAccess &access) {
            check(access.borrow(*probe)->calls()==1,"repeated source startup re-ran pre-lowering physical preparation");
        });
        check(facts->results==1 && facts->final,"repeated source action must complete its own Result");
    }
}
void source_chained_application_entry(const Directory &directory,const TableDefinition &fixed,const std::string &source,
        DuckDBExecutor &oracle,const std::vector<Endpoint> &workers,bool graph_only=false,bool graph_loss=false,bool automatic=false) {
    check(!NativeReadPlanningConfiguration{}.source_coalesced_aqe,"application source mode must remain opt-in");
    for(int mode=graph_only?5:0;mode<(graph_loss?6:graph_only?7:5);++mode) {
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto host=std::make_shared<e::PlanningHeapHost>();NativeReadPlanningRoots roots;
        auto query=test::scan_query_fixture("orders",fixed);
        auto &block=query.native_blocks.front();const auto key=test::query_column(query,1,"key");
        block.aggregation=true;block.groups={key};block.aggregates={{"count_star",{LogicalTypeId::BigInt},{}}};
        // Keep value live through scan preparation for the first Hash cut,
        // and independently verify its aggregate alongside the original count.
        block.aggregates.push_back({"min",{LogicalTypeId::BigInt},{test::query_column(query,1,"value")}});
        test::query_outputs(query,{{"key",key},{"rows",test::aggregate_reference({LogicalTypeId::BigInt},1,false)},
            {"minimum",test::aggregate_reference({LogicalTypeId::BigInt},2,true)}});
        host->invoke([&](e::PlanningOwnerAccess &access) {
            auto thread=util::ThreadContext::bind_root();
            auto connection=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
            auto experimental=make<sql::ExperimentalMethods>();
            lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {make<PreparedChainedApplicationInput>(connection,mode==6)});
            roots.catalog=access.export_root(make_bound_native_read_catalog(access));
            roots.hints=access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));
            roots.experimental=access.export_root(experimental);roots.diagnostics=access.export_root(make_native_read_log_diagnostics(access));
        });
        NativeReadPlanningApplication application(runtime,context,host,std::move(roots));
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        conf->set_conf_string("spark.sql.shuffle.partitions","4");
        conf->set_conf_string("spark.sql.adaptive.enabled",mode==2?"false":"true");
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled",(mode==3 || mode>=5)?"false":"true");
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst","false");
        conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations","true");
        auto execution=application.compile(query,{{"orders",fixed}},conf,[&](e::PlanningOwnerAccess &) {
            NativeReadPlanningConfiguration value;value.source_coalesced_aqe=!automatic && mode!=1;
            value.source_single_hash_aqe=automatic && mode!=1;
            if(mode>=5) {
                auto rewrite=make<ReplanBoundaryRule>();rewrite->mode(4);
                value.session.adaptive_rules=make<e::adaptive::AdaptiveRulesHolder>(
                    e::adaptive::AdaptiveRulesHolder::PhysicalRules{rewrite});
            }
            value.session.planner.join_selection.join_selection.num_shuffle_partitions=4;
            value.session.preparations.requirements.num_shuffle_partitions=4;
            value.session.preparations.requirements.default_num_shuffle_partitions=4;
            return value;
        },{p::PlanId(390+mode),0},p::SessionId(400+mode),[] {},scalar_storage_schema(block.output_schema));
        check(execution.query.stages.size()==3 && execution.query.result_action_factory,
            "application must lower the actual two-Hash input and install its Result action");
        NetworkOptions options;options.task_timeout_ms=60000;options.admission_timeout_ms=60000;options.aqe_enabled=mode!=4;
        // Mode 1 isolates the application source switch. Suppress the
        // independent Coordinator-only coalescer in that control.
        if (mode == 1) options.aqe_rules.coalesce = false;
        std::set<uint32_t> original_ids;
        for(const auto &stage:execution.query.stages)original_ids.insert(stage.id);
        std::optional<TaskIdentity> removed;
        std::optional<uint32_t> replacement_stage;
        SchedulingHooks hooks;
        hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &consumer) {
            if(!graph_loss || removed || original_ids.count(consumer.stage_id))return true;
            // A fresh EP Stage cannot dispatch until the graph is installed.
            for(const auto &stage:execution.query.stages)for(const auto &task:stage.tasks)
                for(const auto &input:task.inputs)if(input.producer && stage.id!=execution.query.result_stage) {
                    const auto producer=input.producer->stage_id;
                    for(const auto &map:execution.query.stages)if(map.id==producer)for(const auto &partition:map.tasks)
                        for(const auto *worker:{"graph-worker-a","graph-worker-b"})
                            for(const auto &session:fs::directory_iterator(directory.path / worker / "tmp")) {
                                TaskIdentity identity{consumer.query_id,producer,partition.id,0};
                                const auto output=session.path()/"tasks"/remote_task_key(identity)/"output";
                                const auto manifest=output/"manifest.txt";
                                if(!fs::is_regular_file(manifest))continue;
                                const auto selected=read_result_manifest(manifest);
                                check(selected.identity==identity,"unexpected retained Shuffle identity");
                                for(const auto &file:selected.outputs)if(file.rows && file.bytes) {
                                    check(fs::remove(output/output_file_name(file.port,file.partition)),
                                        "cannot remove retained Shuffle payload");
                                    removed=identity;replacement_stage=consumer.stage_id;
                                    return true;
                                }
                            }
                }
            throw std::runtime_error("no retained Shuffle payload at new Stage dispatch");
        };
        test::RegisteredCoordinator coordinator(directory.path/("source-chain-application-"+std::to_string(mode)+(automatic?"-automatic":"-explicit")),workers,options,hooks);
        auto result=execute_source_action(coordinator,execution.query);
        if(graph_loss) {
            check(removed && replacement_stage,"new graph did not dispatch before fault injection");
            size_t map_retries=0;
            bool fetched=false,repaired=false;
            for(const auto &attempt:coordinator.attempts()) {
                const auto &id=attempt.identity;
                fetched |= id.stage_id==*replacement_stage && attempt.state=="fetch_failed";
                if(id.stage_id!=removed->stage_id || !id.attempt_id)continue;
                ++map_retries;
                repaired |= id.task_id==removed->task_id && attempt.state=="selected";
            }
            check(fetched && repaired && map_retries==1,"expected FetchFailed and exactly one missing-map retry");
            for(const auto &attempt:coordinator.attempts())
                check(!original_ids.count(attempt.identity.stage_id) || attempt.identity.stage_id==removed->stage_id ||
                    attempt.identity.stage_id==execution.query.result_stage,"retired suffix dispatched during recovery");
            std::cout<<"SOURCE_GRAPH_RECOVERY retained_stage="<<removed->stage_id<<" retried_task="<<removed->task_id
                <<" map_retries="<<map_retries<<" replacement_stage="<<*replacement_stage<<'\n';
        }
        if(mode>=5) {
            std::map<uint32_t,size_t> selected;
            for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected")++selected[attempt.identity.stage_id];
            const auto reducers=selected.count(execution.query.result_stage)?selected.at(execution.query.result_stage):0;
            check(selected.size()==(mode==5?3U:2U) && reducers==(mode==5?2U:0U),
                "source graph must install a fresh Hash suffix and a two-partition Result");
            size_t retired=0,added=0;
            for(const auto &stage:execution.query.stages)retired+=stage.id!=execution.query.result_stage && !selected.count(stage.id);
            for(const auto &entry:selected)added+=std::none_of(execution.query.stages.begin(),execution.query.stages.end(),
                [&](const auto &stage) { return stage.id==entry.first; });
            check(retired==1 && added==1,"source graph must retire the unstarted old cut and execute exactly one new cut");
        }
        for(const auto &stage:execution.query.stages) {
            size_t selected=0;
            for(const auto &attempt:coordinator.attempts())selected+=attempt.state=="selected" && attempt.identity.stage_id==stage.id;
            const auto expected_tasks=stage.id==execution.query.result_stage && mode==0?1U:stage.tasks.size();
            if (mode<5 && selected!=expected_tasks)
                throw std::runtime_error("application must coalesce only the enabled terminal consumer and retain producer Tasks: mode=" +
                    std::to_string(mode) + " stage=" + std::to_string(stage.id) +
                    " selected=" + std::to_string(selected) + " expected=" + std::to_string(expected_tasks));
        }
        const auto expected="SELECT key,count(*),min(value) FROM "+source+
            (mode==6?" WHERE key=987654321":"")+" GROUP BY key";
        if(result.sealed_empty)check(result.artifact.empty() && result.remote_files.empty() && oracle.query(expected).rows==0,
            "sealed empty source graph differs from the independent expected bag");
        else check(oracle.query("SELECT * FROM ((SELECT * FROM read_parquet("+sql_string(result.artifact.string())+") EXCEPT ALL "+expected+") UNION ALL ("+expected+
            " EXCEPT ALL SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")))").rows==0,"two-Hash application result differs from oracle");
    }
}

void source_empty_graph_application(const Directory &directory,const TableDefinition &fixed,const std::string &source,const std::vector<Endpoint> &workers) {
    for(int mode=0;mode<4;++mode) {
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        NativeReadPlanningApplication application(runtime,context);
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        conf->set_conf_string("spark.sql.shuffle.partitions","4");
        conf->set_conf_string("spark.sql.adaptive.enabled",mode==1?"false":"true");
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled",mode==2?"false":"true");
        auto query=test::scan_query_fixture("orders",fixed);
        const auto key=test::query_column(query,1,"key");auto &block=query.native_blocks.front();
        block.filter=comparison_expression("=",key,integer_expression(987654321));
        block.aggregation=true;block.groups={key};block.aggregates={{"count_star",{LogicalTypeId::BigInt},{}}};
        test::query_outputs(query,{{"key",key},{"rows",test::aggregate_reference({LogicalTypeId::BigInt},1,false)}});
        auto execution=application.compile(query,{{"orders",fixed}},conf,[](e::PlanningOwnerAccess &) {
            NativeReadPlanningConfiguration value;value.source_coalesced_aqe=true;
            value.session.planner.join_selection.join_selection.num_shuffle_partitions=4;
            value.session.preparations.requirements.num_shuffle_partitions=4;
            value.session.preparations.requirements.default_num_shuffle_partitions=4;return value;
        },{p::PlanId(590+mode),0},p::SessionId(600+mode),[] {},scalar_storage_schema(block.output_schema));
        check(execution.query.stages.size()==2,"empty runtime fixture must start with a real Hash plan");
        NetworkOptions options;options.aqe_enabled=mode!=3;
        test::RegisteredCoordinator coordinator(directory.path/("source-empty-graph-"+std::to_string(mode)),workers,options);
        auto result=execute_source_action(coordinator,execution.query);
        DuckDBExecutor oracle((directory.path/("empty-graph-oracle-"+std::to_string(mode))).string());
        const auto expected="SELECT key,count(*) FROM "+source+" WHERE key=987654321 GROUP BY key";
        check(oracle.query(expected).rows==0,"runtime empty fixture must have an independently empty expected bag");
        if(result.sealed_empty)check(result.artifact.empty() && result.remote_files.empty(),"sealed empty is not a file result");
        else check(oracle.query("SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")").rows==0,
            "runtime empty propagation changed the result bag");
        size_t maps=0,reducers=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            if(attempt.identity.stage_id==execution.query.result_stage)++reducers;else ++maps;
        }
        check(maps==3 && reducers==((mode==1 || mode==3)?4U:0U),
            "runtime empty propagation must retain real maps and replace only the unstarted Result computation");
    }
}

class BroadcastReplanProbe final : public c::Rule<e::SparkPlan> {
    struct GCArgs { std::string name; bool rewrite_final; bool build_left; };
    friend struct c::NodeFactory<BroadcastReplanProbe>;
    static GCArgs prepare(e::PlanningOwnerAccess &,bool rewrite_final=false,bool build_left=false) {
        return {"test.BroadcastReplanProbe",rewrite_final,build_left};
    }
public:
    BroadcastReplanProbe(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Rule(access,std::move(args.name)),rewrite_final_(args.rewrite_final),build_left_(args.build_left) {}
    Ptr apply(const Ptr &plan) const override {
        auto access=e::CurrentAccess::get();
        plan->foreach([&](const Ptr &node) {
            if(const auto join=access.cast<const e::joins::BroadcastHashJoinExec>(node)) {
                check(join->build_side()==(build_left_ ? c::BuildLeft : c::BuildRight),
                    "adaptive candidate chose the wrong build side");
                ++broadcast_candidates_;
            }
        });
        if (!rewrite_final_) return plan;
        return plan->transform_up([&](const Ptr &node) -> std::optional<Ptr> {
            const auto hash=access.cast<const e::aggregate::HashAggregateExec>(node);
            if (!hash || hash->grouping_expressions().size()!=1 || hash->aggregate_expressions().empty() ||
                hash->aggregate_expressions().front()->mode()!=c::AggregateMode::Final) return {};
            const auto upstream=access.cast<const e::adaptive::ShuffleQueryStageExec>(hash->child());
            if (!upstream || !upstream->is_materialized() || !upstream->plan()->exists([&](const Ptr &value) {
                    return bool(access.cast<const e::joins::BroadcastHashJoinExec>(value));
                })) return {};
            ++downstream_candidates_;
            c::SortOrder::Ordering order{make<c::SortOrder>(hash->grouping_expressions().front(),c::SortDirection::ascending())};
            auto sorted=hash->to_sort_aggregate()->with_new_children({make<e::SortExec>(order,false,hash->child())});
            sorted->set_logical_link(hash->logical_link());
            return sorted;
        });
    }
    size_t broadcast_candidates() const { return broadcast_candidates_; }
    size_t downstream_candidates() const { return downstream_candidates_; }
private:
    bool rewrite_final_;
    bool build_left_;
    mutable size_t broadcast_candidates_=0;
    mutable size_t downstream_candidates_=0;
};

enum class ExplicitFixtureJoin { Cross, LeftSemi, LeftAnti, HashLeft, HashRight };

// The bound query uses Inner for these fixtures. Install an explicit
// Catalyst join type or strategy hint through the Session's normal optimizer hook.
class ExplicitJoinFixture final : public c::Rule<c::LogicalPlan> {
    friend struct c::NodeFactory<ExplicitJoinFixture>;
    struct GCArgs { std::string name; ExplicitFixtureJoin kind; };
    static GCArgs prepare(e::PlanningOwnerAccess &,ExplicitFixtureJoin kind) {
        return {"test.ExplicitJoinFixture",kind};
    }
public:
    ExplicitJoinFixture(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Rule(access,std::move(args.name),true),kind_(args.kind) {}
    Ptr apply(const Ptr &plan) const override {
        return plan->transform_up([&](const Ptr &node) -> std::optional<Ptr> {
            auto access=e::CurrentAccess::get();
            const auto join=access.cast<const c::Join>(node);
            if (!join || !join->condition() || !access.cast<const c::Inner>(join->join_type())) return {};
            c::JoinType::Ptr type;
            switch (kind_) {
                case ExplicitFixtureJoin::HashLeft:
                case ExplicitFixtureJoin::HashRight: {
                    c::JoinHint hint;
                    auto &side=kind_==ExplicitFixtureJoin::HashLeft?hint.left_hint:hint.right_hint;
                    side=c::HintInfo{c::SHUFFLE_HASH};
                    if (join->hint()==hint) return {};
                    check(join->hint().is_empty(),"unexpected existing strategy in build-side fixture");
                    return make<c::Join>(join->left(),join->right(),join->join_type(),join->condition(),hint);
                }
                case ExplicitFixtureJoin::Cross: type=make<c::Cross>(); break;
                case ExplicitFixtureJoin::LeftSemi: type=make<c::LeftSemi>(); break;
                case ExplicitFixtureJoin::LeftAnti: type=make<c::LeftAnti>(); break;
            }
            return make<c::Join>(join->left(),join->right(),type,join->condition(),join->hint());
        });
    }
private:
    ExplicitFixtureJoin kind_;
};

std::unique_ptr<NativeReadPlanningApplication> join_fixture_application(
        const std::shared_ptr<NativePlanningRuntime> &runtime,const std::shared_ptr<NativeSparkContext> &context,
        std::optional<ExplicitFixtureJoin> kind={}) {
    if (!kind) return std::make_unique<NativeReadPlanningApplication>(runtime,context);
    auto host=std::make_shared<e::PlanningHeapHost>();
    NativeReadPlanningRoots roots;
    host->invoke([&](e::PlanningOwnerAccess &access) {
        auto thread=util::ThreadContext::bind_root();
        auto experimental=make<sql::ExperimentalMethods>();
        lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {make<ExplicitJoinFixture>(*kind)});
        roots.catalog=access.export_root(make_bound_native_read_catalog(access));
        roots.hints=access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));
        roots.experimental=access.export_root(experimental);
        roots.diagnostics=access.export_root(make_native_read_log_diagnostics(access));
    });
    return std::make_unique<NativeReadPlanningApplication>(runtime,context,host,std::move(roots));
}

enum class BroadcastReplanSelection { All, ProjectedProbe, Demotion, ProbeFirst, BuildFirst, Natural, AdmissionCost, MatchedCost, ScaleCost, MultiplicityCost, ConcentrationCost, BlockLayoutCost, RejectBuild, CancelBuild, ProbeLoss };

// One representative per bucket, including key 1. The concentration
// comparison uses the same four keys for its fully matching build.
const std::string dense_probe_keys =
    "SELECT min(range) AS k FROM range(1,512) WHERE range<>2 GROUP BY hash(range)%4";

// Each map emits two nonempty buckets. Rotate the three-row bucket
// for the balanced case and the singleton for the concentrated case.
std::vector<fs::path> write_split_build(DuckDBExecutor &oracle,const fs::path &root,bool concentrated) {
    std::vector<fs::path> files;
    for (size_t map=0;map<3;++map) {
        const auto triple=concentrated?1:map+1;
        const auto single=concentrated?map+2:4;
        files.push_back(root/("map-"+std::to_string(map)+".parquet"));
        oracle.query("COPY (WITH keys AS (SELECT k,row_number() OVER (ORDER BY k) AS pos FROM ("+
            dense_probe_keys+") t) SELECT k AS key,10::BIGINT AS value FROM keys JOIN range(4) r(i)"
            " ON pos=CASE WHEN i<3 THEN "+std::to_string(triple)+" ELSE "+std::to_string(single)+
            " END ORDER BY i) TO "+sql_string(files.back().string())+" (FORMAT PARQUET)");
    }
    return files;
}

void check_split_build(const CoalescedDriverFacts &facts,uint32_t build) {
    std::set<uint32_t> maps;
    for (const auto &source:facts.generations) {
        if (source->statistics.stage_id!=build) continue;
        for (const auto &manifest:source->blocks.producers) {
            check(maps.insert(manifest->identity.task_id).second,"duplicate build map");
            std::set<uint32_t> buckets;
            std::vector<uint64_t> rows;
            for (const auto &file:manifest->outputs) {
                if (!file.rows && !file.bytes) continue;
                check(file.rows && file.bytes && file.partition<4 && buckets.insert(file.partition).second,
                    "invalid nonempty build block");
                rows.push_back(file.rows);
            }
            std::sort(rows.begin(),rows.end());
            check(rows==std::vector<uint64_t>{1,3},"expected one singleton and one three-row build block per map");
        }
    }
    check(maps.size()==3,"expected three selected build maps");
}

// Keep frequencies and projected values identical across probe layouts.
void write_matched_probe(DuckDBExecutor &oracle,const fs::path &file,bool dense,size_t rows) {
    check(rows>0 && rows%4==0,"matched probe needs four equal groups");
    const std::string keys=dense
        ? dense_probe_keys
        : "SELECT k FROM candidates WHERE hash(k)%4=hash(1::BIGINT)%4 ORDER BY k LIMIT 4";
    oracle.query("COPY (WITH candidates AS (SELECT range AS k FROM range(1,512) WHERE range<>2),"
        " keys AS ("+keys+"), slots AS (SELECT k,row_number() OVER (ORDER BY k)-1 AS slot FROM keys)"
        " SELECT k AS key,range AS value FROM range("+std::to_string(rows)+") JOIN slots ON range%4=slot ORDER BY range) TO "+
        sql_string(file.string())+" (FORMAT PARQUET)");
    const auto scan="read_parquet("+sql_string(file.string())+")";
    check(oracle.query("SELECT key FROM "+scan+" GROUP BY key HAVING count(*)="+std::to_string(rows/4)).rows==4 &&
        oracle.query("SELECT value FROM "+scan+" WHERE key=1").rows==rows/4,
        "matched probe requires four equally frequent keys including key 1");
}

// Attribute selected probe blocks to the actual Result reads. A mapper-local
// read can split one bucket across tasks. Stored bytes are not wire traffic.
void log_scale_probe_reads(const ExecutionPlan &plan,const CoalescedDriverFacts &facts,
        uint32_t probe,const std::string &query,size_t rows) {
    PlanShuffleDomains domains(plan);
    std::set<std::pair<uint32_t,uint32_t>> seen;
    uint64_t total=0;
    for (const auto &stage:plan.stages) if (stage.id==plan.result_stage) {
        for (const auto &task:stage.tasks) {
            std::vector<uint64_t> bytes(4);
            for (const auto &input:task.inputs) {
                if (!input.producer || input.producer->stage_id!=probe) continue;
                const auto &ref=*input.producer;
                for (const auto &source:facts.generations) {
                    if (source->statistics.stage_id!=probe) continue;
                    for (const auto &manifest:source->blocks.producers) {
                        const auto map=manifest->identity.task_id;
                        if (input.shuffle) {
                            const auto &maps=*domains.check(input).maps;
                            const auto &range=*input.shuffle;
                            if (!std::binary_search(maps.begin()+range.map_begin,maps.begin()+range.map_end,map)) continue;
                        } else if (map!=ref.task_id) continue;
                        const auto end=input.shuffle?input.shuffle->bucket_end:ref.partition+1;
                        for (const auto &file:manifest->outputs) {
                            if (file.port!=ref.port || file.partition<ref.partition || file.partition>=end) continue;
                            check(seen.emplace(map,file.partition).second,"duplicate scale probe block");
                            bytes.at(file.partition)+=file.bytes;
                            total+=file.rows;
                        }
                    }
                }
            }
            std::ostringstream out;
            out << "AQE_PROBE_READ query=" << query << " task=" << task.id << " bytes=";
            for (size_t b=0;b<bytes.size();++b) out << (b?",":"") << bytes[b];
            std::cerr << out.str() << '\n';
        }
    }
    check(total==rows,"scale Result did not cover the probe rows");
}

std::map<fs::path,uintmax_t> worker_log_offsets(const fs::path &root) {
    std::map<fs::path,uintmax_t> offsets;
    for (const auto *worker:{"graph-worker-a","graph-worker-b"}) {
        const auto path=root/worker/"logs"/"worker.log";
        offsets[path]=fs::exists(path)?fs::file_size(path):0;
    }
    return offsets;
}

void log_worker_timings(std::ostringstream &sample_log,const std::map<fs::path,uintmax_t> &offsets,
        const std::string &query,size_t expected) {
    // Master stage_state is already in the test log.
    size_t durations=0;
    for (const auto &[path,offset]:offsets) {
        std::ifstream log(path);
        log.seekg(offset);
        check(bool(log),"missing Worker diagnostics");
        std::string line;
        while (std::getline(log,line)) {
            if (line.find(R"("duration_ns":)")==std::string::npos ||
                line.find(R"("query_id":")"+query+"\"")==std::string::npos) continue;
            if (line.find(R"("event":"attempt_diagnostic")")==std::string::npos ||
                line.find(R"("state":"succeeded")")==std::string::npos) continue;
            ++durations;
            sample_log << "AQE_DURATION " << line << '\n';
        }
    }
    check(durations==expected,"incomplete Worker timings");
}

void source_broadcast_join_replan(const Directory &directory,const TableDefinition &fixed,
        const std::string &source,const std::vector<Endpoint> &workers,BroadcastReplanSelection selection=BroadcastReplanSelection::All,
        size_t probe_rows=4096,bool descending=false,size_t copies=5) {
    DuckDBExecutor oracle((directory.path/"broadcast-join-oracle").string());
    const auto probe_file=directory.path/"broadcast-join-probe.parquet";
    const bool multiplicity=selection==BroadcastReplanSelection::MultiplicityCost;
    const bool block_layout=selection==BroadcastReplanSelection::BlockLayoutCost;
    const bool concentration=block_layout || selection==BroadcastReplanSelection::ConcentrationCost;
    const bool scale=concentration || multiplicity || selection==BroadcastReplanSelection::ScaleCost;
    const bool matched=scale || selection==BroadcastReplanSelection::MatchedCost;
    if (matched) write_matched_probe(oracle,probe_file,true,probe_rows);
    else oracle.query("COPY (SELECT range%127 AS key,range AS value FROM range(4096)) TO "+
        sql_string(probe_file.string())+" (FORMAT PARQUET)");
    const auto probe=discover_parquet_table({probe_file});
    const auto miss_file=directory.path/"broadcast-join-miss.parquet";
    oracle.query("COPY (SELECT 100+range%127 AS key,range AS value FROM range(4096)) TO "+
        sql_string(miss_file.string())+" (FORMAT PARQUET)");
    const auto miss=discover_parquet_table({miss_file});
    const auto local_probe=discover_parquet_table({probe_file,probe_file});
    constexpr int rule_off = 19, rule_on = 20, probe_first = 21, build_first = 22, reject_build = 23, cancel_build = 24, probe_loss = 25;
    const auto sparse_file=directory.path/"ordered-probe.parquet";
    const bool natural=selection==BroadcastReplanSelection::Natural;
    const bool compare_admission=matched || selection==BroadcastReplanSelection::AdmissionCost;
    const bool tracked=natural || compare_admission || selection==BroadcastReplanSelection::ProbeFirst ||
        selection==BroadcastReplanSelection::BuildFirst || selection==BroadcastReplanSelection::RejectBuild ||
        selection==BroadcastReplanSelection::CancelBuild || selection==BroadcastReplanSelection::ProbeLoss;
    if (matched && !concentration) write_matched_probe(oracle,sparse_file,false,probe_rows);
    else if (tracked && !concentration)
        oracle.query("COPY (SELECT 100::BIGINT AS key,range AS value FROM range(4096)) TO "+
            sql_string(sparse_file.string())+" (FORMAT PARQUET)");
    std::optional<TableDefinition> sparse_probe;
    if (tracked && !concentration) sparse_probe=discover_parquet_table({sparse_file});
    // Pair zero warms both paths. Reverse the order on alternate measured
    // pairs. For two densities reverse their order every two pairs,
    // balancing density order independently of the admission order.
    const size_t trials_per_pair=matched && !concentration?4:2;
    std::vector<int> admission_modes;
    if (compare_admission) {
        const size_t measured_pairs=scale?4:16;
        for (size_t pair=0;pair<=measured_pairs;++pair) {
            for (size_t trial=0;trial<trials_per_pair;++trial)
                admission_modes.push_back(trial%2==pair%2?build_first:reject_build);
        }
    }
    const auto modes=compare_admission ? std::move(admission_modes) :
        selection==BroadcastReplanSelection::ProjectedProbe ? std::vector<int>{8,9} :
        selection==BroadcastReplanSelection::Demotion ? std::vector<int>{10,11,rule_off,rule_on} :
        selection==BroadcastReplanSelection::ProbeFirst ? std::vector<int>{probe_first} :
        selection==BroadcastReplanSelection::BuildFirst ? std::vector<int>{build_first} :
        selection==BroadcastReplanSelection::RejectBuild ? std::vector<int>{reject_build} :
        selection==BroadcastReplanSelection::CancelBuild ? std::vector<int>{cancel_build} :
        selection==BroadcastReplanSelection::ProbeLoss ? std::vector<int>{probe_loss} :
        std::vector<int>{0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,rule_off,rule_on};
    // Cross over the control and observed arms on the same files and workers.
    // Each query owns its plan, coordinator, and job directory.
    enum class ProbeCase { Sparse, Dense, Excluded };
    struct Sample { ProbeCase input; bool omit; };
    std::vector<Sample> samples;
    if (natural) {
        for (int round=0;round<12;++round) {
            samples.push_back({ProbeCase::Sparse,false});
            samples.push_back({ProbeCase::Dense,false});
        }
    } else if (selection==BroadcastReplanSelection::BuildFirst) {
        for (const auto input : {ProbeCase::Sparse,ProbeCase::Dense,ProbeCase::Excluded})
            for (bool omit : {true,false,false,true,false,true,true,false})
                samples.push_back({input,omit});
    }
    std::vector<std::weak_ptr<const ExecutionPlanSnapshot>> tracked_graphs;
    const auto check_released=[&] {
        for (const auto &graph:tracked_graphs)
            check(graph.expired(),"broadcast proposal survived query owner teardown");
        tracked_graphs.clear();
    };
    for (size_t index=0;index<(samples.empty()?modes.size():samples.size());++index) {
        check_released();
        const int mode=samples.empty()?modes[index]:build_first;
        const Sample sample=samples.empty()?Sample{ProbeCase::Sparse,false}:samples[index];
        const auto pair=index/trials_per_pair;
        const bool dense_first=(pair/2)%2==1;
        const bool dense=concentration || (matched ? ((index%4<2)==dense_first) : sample.input==ProbeCase::Dense);
        const bool excluded=sample.input==ProbeCase::Excluded;
        const bool reject_twice=matched && dense && mode==reject_build;
        const auto &tracked_file=dense?probe_file:sparse_file;
        const bool demote=mode==10 || mode==11, prefer_hash=mode==11;
        const bool second=mode>=4 && mode<=7,adaptive=mode!=0;
        bool installed=tracked ? (mode==build_first || mode==probe_loss) : !demote && mode!=rule_off && (mode==1 || mode>=3);
        const bool live_broadcast=second && mode>=6;
        // A left outer join makes the right side the sole legal broadcast build.
        const bool rule_case = mode == rule_off || mode == rule_on;
        const bool outer = mode==13 || mode==14 || rule_case || tracked;
        const bool semi=mode==15, anti=mode==16;
        const bool cross=mode==17 || mode==18;
        const bool build_left = mode==12 || mode==14 || mode==18;
        const bool local=mode==8 || mode==9 || build_left || (outer && !rule_case && !tracked) || semi || anti || cross;
        const bool lose_probe = mode==9 || build_left || (outer && !rule_case && !tracked) || semi || anti || cross;
        const auto &input=tracked?(dense?probe:*sparse_probe):local?local_probe:second && !live_broadcast?miss:probe;
        auto facts=std::make_shared<CoalescedDriverFacts>();
        facts->check_trace_disabled=mode==rule_on;
        facts->omit_review=sample.omit;
        facts->dense_probe=dense;
        facts->reject_broadcast=mode==2 || mode==reject_build;
        facts->reject_second_graph=mode==5;
        facts->reject_live_broadcast_graph=mode==7;
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        std::optional<ExplicitFixtureJoin> explicit_join;
        if (semi) explicit_join=ExplicitFixtureJoin::LeftSemi;
        if (anti) explicit_join=ExplicitFixtureJoin::LeftAnti;
        if (cross) explicit_join=ExplicitFixtureJoin::Cross;
        auto application=join_fixture_application(runtime,context,explicit_join);
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        conf->set_conf_string("spark.sql.shuffle.partitions","4");
        conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold","-1");
        // The balanced concentration build has twelve nonempty blocks.
        // Keep both distributions eligible under the same fixture limit.
        conf->set_conf_string("spark.sql.adaptive.autoBroadcastJoinThreshold",concentration?"8192":"4096");
        conf->set_conf_string("spark.sql.adaptive.enabled",adaptive?"true":"false");
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled","false");
        conf->set_conf_string("spark.sql.adaptive.localShuffleReader.enabled",local?"true":"false");
        if (local) conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations","true");
        if (tracked) {
            conf->set_conf_string("spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin","0.5");
            conf->set_conf_string("spark.sql.adaptive.skewJoin.enabled","false");
        }
        if (excluded) conf->set_conf_string("spark.sql.adaptive.optimizer.excludedRules",
            e::adaptive::DynamicJoinSelection::rule_identifier);
        if (demote) {
            conf->set_conf_string("spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin","0.75");
            conf->set_conf_string("spark.sql.adaptive.skewJoin.enabled","false");
            if (prefer_hash) {
                conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes","4096");
                conf->set_conf_string("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold","4096");
            }
        }
        auto query=test::scan_query_fixture("probe",input);
        TableDefinition relation({},fixed.schema);relation.snapshot=fixed.snapshot;
        query.relational->relations.push_back({2,"build","build",relation});
        auto &block=query.native_blocks.front();
        block.inputs.push_back({2,0,"build",fixed.schema});
        block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        const auto join_type = outer ? (build_left ? NativeJoinKind::Right : NativeJoinKind::Left) : NativeJoinKind::Inner;
        block.joins.push_back({0,build_left ? 2u : 1u,build_left ? 1u : 2u,join_type,comparison_expression("=",
            test::query_column(query,1,"key"),test::query_column(query,2,"key"))});
        block.join_root=3;
        const auto probe_value=test::query_column(query,1,"value");
        if (second) {
            block.aggregation=true;
            block.groups={probe_value};
            block.aggregates={{"count_star",{LogicalTypeId::BigInt},{}}};
            test::query_outputs(query,{{"probe_value",probe_value},
                {"rows",test::aggregate_reference({LogicalTypeId::BigInt},1,false)}});
        } else if (semi || anti) {
            test::query_outputs(query,{{"probe_value",probe_value}});
        } else {
            auto build_value = test::query_column(query,2,"value");
            if (outer) {
                auto nullable = *build_value;
                nullable.nullable = true;
                build_value = std::make_shared<const BoundExpression>(std::move(nullable));
            }
            test::query_outputs(query,{{"probe_value",probe_value},{"build_value",build_value}});
        }
        e::PlanningDispatcher owner;
        if (rule_case) {
            NativePlanningOptions options;
            options.auto_broadcast = false;
            options.adaptive_broadcast = mode == rule_on;
            conf = native_preparation_detail::prepare_standard_read(4, options, true, false, false).conf;
            configure(conf);
            conf->set_conf_string("spark.sql.adaptive.localShuffleReader.enabled", "false");
        }
        e::PlanningRoot<const BroadcastReplanProbe> observed;
        auto execution=application->compile(query,{{"probe",input},{"build",fixed}},conf,[&](e::PlanningOwnerAccess &access) {
            NativeReadPlanningConfiguration value;
            value.source_coalesced_aqe=true;
            value.decorate_source_revision=[facts](NativeAdaptiveRevisionDriverFactory next) {
                return [facts,next=std::move(next)](auto &local,auto controller,auto base) {
                    facts->result_stage=base->plan().result_stage;
                    return std::make_unique<RecordedCoalescedRevision>(local,controller,std::move(base),facts,next);
                };
            };
            auto probe_rule=make<BroadcastReplanProbe>(live_broadcast,build_left);
            owner=access.dispatcher();
            observed=access.export_root(probe_rule);
            value.session.adaptive_rules=make<e::adaptive::AdaptiveRulesHolder>(
                e::adaptive::AdaptiveRulesHolder::PhysicalRules{},e::adaptive::AdaptiveRulesHolder::LogicalRules{},
                e::adaptive::AdaptiveRulesHolder::PhysicalRules{},e::adaptive::AdaptiveRulesHolder::PhysicalRules{probe_rule});
            value.session.planner.join_selection.join_selection.num_shuffle_partitions=4;
            value.session.preparations.requirements.num_shuffle_partitions=4;
            value.session.preparations.requirements.default_num_shuffle_partitions=4;
            return value;
        },{p::PlanId(610+(compare_admission?build_first:mode)),0},
            p::SessionId(620+(compare_admission?build_first:mode)),[] {},scalar_storage_schema(block.output_schema));
        size_t hashes=0;
        for(const auto &stage:execution.query.stages)for(const auto &exchange:stage.exchanges)
            hashes+=exchange.kind==ExchangeKind::Hash;
        check(hashes==(second?3U:2U) && execution.query.stages.size()==hashes+1,
            "initial no-hint Join lost its expected Hash producers");
        uint32_t probe_stage=0,build_stage=0;
        if (tracked) {
            std::set<uint32_t> left,right;
            for (const auto &stage:execution.query.stages) {
                for (const auto &task:stage.tasks) for (const auto &scan:task.inputs) {
                    if (scan.uri.empty()) continue;
                    (fs::path(scan.uri).filename()==tracked_file.filename() ? left : right).insert(stage.id);
                }
            }
            check(left.size()==1 && right.size()==1 && left!=right,"tracked join requires two distinct scan stages");
            probe_stage=*left.begin();
            build_stage=*right.begin();
            if (natural) facts->natural=NaturalBroadcastObservation{probe_stage,build_stage,{}};
            else facts->order=std::make_shared<BroadcastInputOrder>(probe_stage,build_stage,mode!=probe_first);
        }
        std::optional<TaskIdentity> removed;
        SchedulingHooks hooks;
        hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &consumer) {
            if (facts->order && !facts->order->ready(consumer.stage_id)) return false;
            if((mode!=3 && !lose_probe && mode!=probe_loss) || removed || consumer.stage_id!=execution.query.result_stage) return true;
            check(bool(facts->admitted),"Broadcast loss fixture requires the installed candidate");
            if (lose_probe) {
                const auto &plan=facts->admitted->plan();
                const auto result=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &stage) {
                    return stage.id==consumer.stage_id;
                });
                check(result!=plan.stages.end(),"probe loss has no installed Result");
                const auto task=std::find_if(result->tasks.begin(),result->tasks.end(),[&](const auto &candidate) {
                    return candidate.id==consumer.task_id;
                });
                check(task!=result->tasks.end(),"probe loss targeted a foreign Result partition");
                const auto port=std::find_if(task->input_ports.begin(),task->input_ports.end(),[](const auto &candidate) {
                    return candidate.kind==PartitionReadKind::MapRange;
                });
                check(port!=task->input_ports.end() && port->inputs.size()==1,"probe loss has no installed mapper range");
                const auto &input=task->inputs.at(port->inputs.front());
                const auto &ref=*input.producer;
                const auto &range=*input.shuffle;
                PlanShuffleDomains domains(plan);
                const auto &domain=domains.check(input);
                for (const auto &generation : facts->generations) {
                    if (generation->statistics.stage_id!=ref.stage_id) continue;
                    for (const auto &manifest : generation->blocks.producers) {
                        if (manifest->identity.task_id!=domain.maps->at(range.map_begin)) continue;
                        for (const auto &file : manifest->outputs) {
                            if (file.port!=ref.port || !file.rows || !file.bytes ||
                                    file.partition<ref.partition || file.partition>=range.bucket_end) continue;
                            for (const auto *worker : {"graph-worker-a","graph-worker-b"})
                                for (const auto &session : fs::directory_iterator(directory.path / worker / "tmp")) {
                                    const auto path=session.path()/"tasks"/remote_task_key(manifest->identity)/"output"/
                                        output_file_name(file.port,file.partition);
                                    if (!fs::is_regular_file(path)) continue;
                                    check(fs::remove(path),"cannot remove selected local probe block");
                                    removed=manifest->identity;
                                    return true;
                                }
                        }
                    }
                }
                throw std::runtime_error("no consumed local probe block at Result dispatch");
            }
            for(const auto &stage : facts->admitted->plan().stages) {
                if(stage.exchanges.size()!=1) continue;
                if(mode==probe_loss) {
                    if(stage.id!=facts->order->probe) continue;
                    check(stage.exchanges.front().kind==ExchangeKind::Hash && facts->order->checked_receipt &&
                        !facts->order->pending && facts->order->checked_result,
                        "probe loss must follow admission and Result submission");
                } else if(stage.exchanges.front().kind!=ExchangeKind::Broadcast) continue;
                for(const auto &generation : facts->generations) {
                    if(generation->statistics.stage_id!=stage.id) continue;
                    for(const auto &manifest : generation->blocks.producers) {
                        for(const auto *worker : {"graph-worker-a","graph-worker-b"})
                        for(const auto &session : fs::directory_iterator(directory.path / worker / "tmp")) {
                            const auto output=session.path()/
                                "tasks"/remote_task_key(manifest->identity)/"output";
                            for(const auto &file : manifest->outputs) {
                                const auto path=output/output_file_name(file.port,file.partition);
                                if(file.port!=stage.exchanges.front().port || !file.rows || !file.bytes ||
                                    !fs::is_regular_file(path)) continue;
                                check(fs::remove(path),"cannot remove selected Broadcast payload");
                                removed=manifest->identity;
                                return true;
                            }
                        }
                    }
                }
            }
            throw std::runtime_error("no selected Broadcast file at Result dispatch");
        };
        // No scheduling gate or ordered observer in the natural sample.
        if (natural) hooks.reserve={};
        const auto job=directory.path/("adaptive-broadcast-"+std::to_string(mode)+"-"+std::to_string(index));
        test::RegisteredCoordinator coordinator(job,workers,{},hooks);
        // Select trace at execution, independently of the compiled query.
        std::optional<RpcTraceContext> trace;
        if (tracked || mode==rule_on)
            trace.emplace(tracked ? "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01" : "");
        std::string before;
        int64_t action_us=0;
        if (!natural && !samples.empty()) {
            drain_logging();
            before=logging_status_json();
        }
        const bool breakdown=scale && probe_rows>=65536;
        std::map<fs::path,uintmax_t> offsets;
        if (breakdown) offsets=worker_log_offsets(directory.path.parent_path());
        bool probe_completed_first=false;
        const auto check_proposals=[&] {
            if (!trace) return;
            drain_logging();
            std::ifstream events(job/"events.log");
            check(bool(events),"missing coordinator events");
            size_t proposals=0, broadcasts=0, revisions=0, bytes=0;
            uint64_t review_us=0;
            std::string advice="none", review_reason="no_new_broadcast";
            std::string line;
            while (std::getline(events,line)) {
                const auto has=[&](const std::string &field) { return line.find(field)!=std::string::npos; };
                if (has(R"("event":"adaptive_source_revision")")) ++revisions;
                if (!has(R"("event":"adaptive_source_proposal")")) continue;
                ++proposals;
                check(tracked &&
                    has("\"query_id\":\""+coordinator.query_id()+"\"") &&
                    has("\"proposal_seq\":"+std::to_string(proposals)+","),
                    "unexpected source proposal identity");
                if (natural) {
                    // Result admission also reports internal fallbacks that
                    // never reached the coordinator. Match graph receipts only.
                    check(proposals<=facts->graph_installations.size() &&
                        (proposals==1 || has("\"base_sha256\":\""+facts->graph_installations[proposals-2]->sha256()+"\"")) &&
                        has("\"plan_sha256\":\""+facts->graph_installations[proposals-1]->sha256()+"\"") &&
                        has(R"("installation":"installed")") && has(R"("receipt_completed":1)") &&
                        has(R"("status":"completed")") && has(R"("step":"settled")"),
                        "natural proposal did not match the installed graph and receipt");
                }
                if (!has(R"("adds_broadcast":1)")) {
                    check(has(R"("review":"not_run")") && has(R"("review_reason":"no_new_broadcast")"),
                        "unexpected review without a new broadcast");
                    continue;
                }
                const std::string timing="\"review_us\":";
                const auto pos=line.find(timing);
                check(pos!=std::string::npos,"missing review timing");
                review_us=std::stoull(line.substr(pos+timing.size()));
                bytes=line.size();
                const bool followup=reject_twice && broadcasts==1;
                if (followup) {
                    check(has(R"("review":"skip")") && has(R"("review_reason":"not_late_probe")") &&
                        !has(R"("a15":)"),"dense follow-up must skip late-probe review");
                } else if (sample.omit) {
                    check(has(R"("review":"not_run")") && !has(R"("a15":)") && !review_us,
                        "control executed a review");
                } else {
                    if (natural) {
                        const auto &observed=*facts->natural;
                        check(observed.digest==facts->graph_installations[proposals-1]->sha256() &&
                            observed.build_published && observed.probe_published==probe_completed_first,
                            "natural broadcast visibility disagrees with the input sequence");
                        check(observed.bound || (proposals>1 && probe_completed_first),
                            "initial or late-probe broadcast lost its input binding");
                    }
                    if (natural && (!facts->natural->bound || facts->natural->probe_published)) {
                        advice="skip";
                        review_reason=facts->natural->bound?"not_late_probe":"unbound_inputs";
                        check(!has(R"("a15":)"),"early skip unexpectedly reported bucket statistics");
                    } else {
                        advice=excluded?"skip":dense?"keep":"would_reject";
                        review_reason=excluded?"ineligible_policy":dense?"sparsity_condition_unmet":"sparse_probe";
                        check(has(dense ? R"("probe_nonempty":4,)" : R"("probe_nonempty":1,)") &&
                            has(R"("probe_buckets":4,)") && has(R"("build_buckets":4)") && has(R"("a15":"0.5")"),
                            "unexpected broadcast review statistics");
                    }
                    check(has("\"review\":\""+advice+"\"") && has("\"review_reason\":\""+review_reason+"\""),
                        "unexpected broadcast review");
                }
                ++broadcasts;
                if (!natural) {
                    const auto &order=*facts->order;
                    const auto &digest=followup?order.followup_digest:order.proposed_digest;
                    check(has("\"base_sha256\":\""+order.base_digest+"\"") &&
                        has("\"plan_sha256\":\""+digest+"\""),
                        "source proposal does not match the reviewed graph");
                }
                check(has(installed ? R"("installation":"installed")" : R"("installation":"not_installed")") &&
                    has(mode==reject_build ? R"("reason":"source-validation-rejected")" : R"("reason":"none")"),
                    "incorrect source admission outcome");
                const bool cancelled=mode==cancel_build;
                check(has(cancelled ? R"("receipt_completed":0)" : R"("receipt_completed":1)") &&
                    has(cancelled ? R"("status":"cancelled")" : R"("status":"completed")") &&
                    has(cancelled ? R"("step":"before_install")" : R"("step":"settled")"),
                    "incorrect source proposal terminal state");
            }
            const size_t expected_broadcasts=reject_twice?2:size_t(natural ? installed : tracked && mode!=probe_first);
            check(broadcasts==expected_broadcasts,"missing or repeated broadcast proposal");
            if (installed) check(revisions>0,"missing original installed revision event");
            if (natural) {
                const auto &observed=*facts->natural;
                check(broadcasts==size_t(!observed.digest.empty()),"natural observation lost its proposal");
                check(proposals==facts->graph_installations.size(),
                    "natural proposal or receipt was lost");
                std::cerr << "AQE_NATURAL index=" << index << " query=" << coordinator.query_id()
                    << " input=" << (dense?"dense":"sparse")
                    << " first=" << (probe_completed_first?"probe":"build")
                    << " proposals=" << proposals << " broadcasts=" << broadcasts
                    << " bound=" << (broadcasts?int(observed.bound):-1)
                    << " probe_published=" << (broadcasts?int(observed.probe_published):-1)
                    << " build_published=" << (broadcasts?int(observed.build_published):-1)
                    << " review=" << advice << " reason=" << review_reason << " installed=" << installed << '\n';
            } else if (!samples.empty()) {
                const auto after=logging_status_json();
                std::cerr << "AQE_REVIEW input=" << (dense?"dense":excluded?"excluded":"sparse")
                    << " enabled=" << !sample.omit << " action_us=" << action_us << " review_us=" << review_us
                    << " proposals=" << proposals << " revisions=" << revisions << " broadcast_bytes=" << bytes
                    << " before=" << before << " after=" << after << '\n';
            }
        };
        if (mode==cancel_build) {
            bool requested=false;
            const auto &order=*facts->order;
            coordinator.attach_graph_install_abort_check([&](const ValidatedAdaptivePlan &proof) {
                check(!requested && proof.graph_replacement() && order.reviewed_graph.lock()==proof.snapshot() &&
                    order.pending && !order.checked_receipt &&
                    order.review==e::adaptive::BroadcastReview::WouldReject,
                    "cancellation must intercept the reviewed broadcast before installation");
                requested=coordinator.request_cancel();
                return false; // Only cancellation may stop the write.
            });
            bool cancelled=false, closed_cancelled=false;
            try { (void)execute_source_action(coordinator,execution.query); }
            catch (const Cancelled &) { cancelled=true; }
            try { if (facts->error) std::rethrow_exception(facts->error); }
            catch (const Cancelled &) { closed_cancelled=true; }
            check_proposals();
            check(requested && cancelled && closed_cancelled && facts->closed==1 && order.closed_pending &&
                order.released && !order.pending && !order.checked_receipt && !order.checked_result &&
                !facts->submitted && !facts->installed && !facts->rejected && !facts->final,
                "cancelled broadcast must close once without a receipt, installation or Result");
            tracked_graphs.push_back(order.reviewed_graph);
            for (const auto &attempt : coordinator.attempts())
                check(attempt.identity.stage_id==order.probe || attempt.identity.stage_id==order.build,
                    "cancelled broadcast dispatched a downstream task");
            continue;
        }
        if (compare_admission) drain_logging();
        const auto started=std::chrono::steady_clock::now();
        const auto result=execute_source_action(coordinator,execution.query);
        action_us=std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now()-started).count();
        if (natural) {
            // The driver records materialization callbacks before advancing AQE.
            // Only the first two are original producers, never the new broadcast.
            check(facts->generations.size()>=2 && facts->closed==1 && !facts->error &&
                facts->submitted==1 && facts->invalidated.empty(),"incomplete natural join");
            const auto &first=facts->generations[0]->statistics;
            const auto &second_input=facts->generations[1]->statistics;
            probe_completed_first=first.stage_id==probe_stage;
            check(first.stage_id==(probe_completed_first?probe_stage:build_stage) &&
                second_input.stage_id==(probe_completed_first?build_stage:probe_stage),
                "natural completion order lost an original producer");
            for (const auto *input : {&first,&second_input}) {
                const auto &parts=input->port_partitions;
                const auto nonempty=std::count_if(parts.begin(),parts.end(),
                    [](const auto &part) { return part.second.stored_bytes!=0; });
                check(parts.size()==4 && (input->stage_id==probe_stage ? nonempty==(dense?4:1) : nonempty>=2),
                    "unexpected natural input density");
            }
            for (const auto &graph:facts->graph_installations) tracked_graphs.emplace_back(graph);
            // A graph replacement can preserve the shuffled join. Only a new
            // broadcast exchange counts, independently of the trace event.
            installed=std::any_of(facts->graph_installations.begin(),facts->graph_installations.end(),
                [](const auto &snapshot) {
                    for (const auto &stage:snapshot->plan().stages)
                        for (const auto &exchange:stage.exchanges)
                            if (exchange.kind==ExchangeKind::Broadcast) return true;
                    return false;
                });
            check(installed==(dense || !probe_completed_first),"unexpected natural broadcast outcome");
        }
        check_proposals();
        if (second) {
            const auto expected="SELECT l.value,count(*) FROM read_parquet("+sql_string((live_broadcast?probe_file:miss_file).string())+
                ") l JOIN "+source+" r ON l.key=r.key GROUP BY l.value";
            check((oracle.query(expected).rows>0)==live_broadcast,"two-replan fixture has unexpected oracle cardinality");
            if (live_broadcast) {
                check(!result.sealed_empty,"live Broadcast must produce a nonempty Result");
                const auto actual="SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")";
                check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+
                    ") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                    "second AQE round with live Broadcast changed the result");
                owner.invoke([&](e::PlanningOwnerAccess &access) {
                    check(access.borrow(observed)->downstream_candidates()>0,"live Broadcast fixture never proposed a downstream rewrite");
                });
            } else {
                check(result.sealed_empty || oracle.query("SELECT * FROM read_parquet("+
                    sql_string(result.artifact.string())+")").rows==0,"second AQE round changed the result");
            }
            const auto first_broadcast=std::find_if(facts->graph_installations.begin(),facts->graph_installations.end(),[](const auto &version) {
                return std::any_of(version->plan().stages.begin(),version->plan().stages.end(),[](const auto &stage) {
                    return stage.exchanges.size()==1 && stage.exchanges.front().kind==ExchangeKind::Broadcast;
                });
            });
            check(first_broadcast!=facts->graph_installations.end() && ((mode==4 || mode==6) || facts->broadcast_rejections>0),
                "second source graph must follow a real Broadcast installation and observe any explicit rejection");
            const auto &first=(*first_broadcast)->plan();
            const auto &last=facts->admitted->plan();
            const auto build=std::find_if(first.stages.begin(),first.stages.end(),[](const auto &stage) {
                return stage.exchanges.size()==1 && stage.exchanges.front().kind==ExchangeKind::Broadcast;
            });
            check(build!=first.stages.end() && std::any_of(last.stages.begin(),last.stages.end(),[&](const auto &stage) {
                return stage.id==build->id && plan_comparison_detail::Comparison::same(stage,*build);
            }),"second AQE round must preserve the original Broadcast Stage domain");
            if (mode==4) {
                check(facts->admitted!=*first_broadcast,"second Broadcast graph must actually install");
                const auto &query_id=facts->admitted->query();
                const auto decoded=decode_plan(encode_plan(last,query_id),query_id);
                check(decoded.historical_stages==last.historical_stages &&
                    std::find(decoded.historical_stages.begin(),decoded.historical_stages.end(),build->id)!=
                        decoded.historical_stages.end(),"historical Broadcast must survive the v26 codec");
            }
            if (live_broadcast) {
                check(std::find(last.historical_stages.begin(),last.historical_stages.end(),build->id)==last.historical_stages.end(),
                    "downstream rewrite must retain the Broadcast in the active dependency closure");
                if (mode==6) check(facts->admitted!=*first_broadcast,"downstream rewrite must actually install");
                check(facts->result_has_sort_aggregate==(mode==6),
                    "only an installed downstream candidate may change the final aggregate");
                check(std::count_if(facts->generations.begin(),facts->generations.end(),[&](const auto &materialized) {
                    return materialized->statistics.stage_id==build->id;
                })==1,"downstream rewrite must keep the original selected Broadcast generation");
            }
            size_t attempts=0;
            for(const auto &attempt : coordinator.attempts()) if(attempt.identity.stage_id==build->id) {
                check(attempt.identity.attempt_id==0 && attempt.state=="selected","second round replayed the Broadcast build");
                ++attempts;
            }
            check(attempts==build->tasks.size(),"second round changed the number of Broadcast build Tasks");
            continue;
        }
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")";
        const auto file=sql_string((tracked?tracked_file:probe_file).string());
        const auto scan=local?"read_parquet(["+file+","+file+"])":"read_parquet("+file+")";
        const auto expected=std::string(semi || anti?"SELECT l.value FROM ":"SELECT l.value,r.value FROM ")+scan+" l "+
            (semi?"SEMI JOIN ":anti?"ANTI JOIN ":outer?"LEFT JOIN ":"JOIN ")+source+" r ON l.key=r.key";
        if (concentration) {
            check(oracle.query(actual).rows==3*probe_rows &&
                oracle.query("SELECT 1 FROM "+scan+" l ANTI JOIN "+source+" r ON l.key=r.key").rows==0,
                "concentration requires full matches and threefold output");
        } else if (matched) {
            check(oracle.query("SELECT l.value FROM "+scan+" l JOIN "+source+" r ON l.key=r.key").rows==copies*(probe_rows/4) &&
                oracle.query(actual).rows==(copies+3)*(probe_rows/4),"matched probe lost duplicates or unmatched rows");
        }
        if (outer && !concentration)
            check(oracle.query("SELECT l.value FROM "+scan+" l WHERE NOT EXISTS "
                "(SELECT 1 FROM "+source+" r WHERE l.key=r.key)").rows > 0,
                "outer local probe fixture requires genuine unmatched rows");
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+
            ") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "Join result differs from DuckDB after adaptive Broadcast admission");
        std::map<uint32_t,size_t> new_stages;
        size_t reducers=0;
        for(const auto &attempt:coordinator.attempts()) {
            if(attempt.state!="selected") continue;
            const auto id=attempt.identity.stage_id;
            if(id==execution.query.result_stage) ++reducers;
            if(std::none_of(execution.query.stages.begin(),execution.query.stages.end(),
                    [&](const auto &stage) { return stage.id==id; })) ++new_stages[id];
        }
        check(reducers==4,"Join must finish the original four-partition Result");
        check(installed ? new_stages.size()==1 && new_stages.begin()->second==4 : new_stages.empty(),
            "only AQE must install and complete a new Broadcast build Stage");
        if (adaptive) check(facts->result_has_broadcast==installed,
            "only an installed Broadcast candidate may change the submitted Result Join");
        if (demote) {
            const auto sparse=std::count_if(facts->generations.begin(),facts->generations.end(),[](const auto &source) {
                size_t nonempty=0;
                uint64_t bytes=0;
                for (const auto &[bucket,stats] : source->statistics.port_partitions) {
                    nonempty+=stats.stored_bytes!=0;
                    bytes+=stats.stored_bytes;
                }
                return nonempty>0 && nonempty<3 && bytes<=4096;
            });
            check(sparse==1,"broadcast demotion fixture needs a sparse, otherwise broadcast-eligible build");
            check(facts->result_has_shuffled_hash==prefer_hash && facts->submitted==1 &&
                    (!prefer_hash || !facts->graph_installations.empty()),
                "sparse build must stay shuffled, with SHJ only when the local map threshold qualifies");
            // Replanning can rebind the Result's projections without changing either Shuffle producer.
            for (const auto &revision : facts->graph_installations) {
                const auto &stages=revision->plan().stages;
                check(stages.size()==execution.query.stages.size(),"broadcast demotion changed the Stage domain");
                for (const auto &stage : execution.query.stages) {
                    if (stage.id==execution.query.result_stage) continue;
                    check(std::any_of(stages.begin(),stages.end(),[&](const auto &retained) {
                        return retained.id==stage.id && plan_comparison_detail::Comparison::same(retained,stage);
                    }),"broadcast demotion changed an existing Shuffle producer");
                }
            }
        }
        if (installed) {
            check(facts->admitted &&
                std::any_of(facts->admitted->plan().stages.begin(),facts->admitted->plan().stages.end(),[&](const auto &stage) {
                    return stage.id==new_stages.begin()->first && stage.exchanges.size()==1 &&
                        stage.exchanges.front().kind==ExchangeKind::Broadcast;
                }),"newly completed Stage must be an installed Broadcast cut");
        }
        if (tracked && !natural) {
            check(facts->closed==1 && !facts->error && facts->order->released && !facts->order->pending &&
                !facts->order->closed_pending,"tracked broadcast did not settle before normal close");
            if (installed)
                check(facts->graph_installations.size()==1 &&
                    facts->order->reviewed_graph.lock()==facts->graph_installations.front(),
                    "installed graph differs from the reviewed broadcast");
            tracked_graphs.push_back(facts->order->reviewed_graph);
            if (reject_twice) {
                check(facts->order->followup_settled,"missing dense follow-up receipt");
                tracked_graphs.push_back(facts->order->followup_graph);
            }
            const auto expected=excluded?e::adaptive::BroadcastReview::Skip:
                dense?e::adaptive::BroadcastReview::Keep:e::adaptive::BroadcastReview::WouldReject;
            check(mode==probe_first ? !facts->order->review : facts->order->review==expected,
                "unexpected advice from the independent selected-input check");
            check(facts->order->checked_prepare && facts->order->checked_result &&
                facts->order->checked_stale==(mode!=probe_first) &&
                facts->order->checked_receipt==(mode!=probe_first),"missing tracked broadcast observations");
        }
        if (mode==2 || mode==reject_build) check(facts->broadcast_rejections>0 && facts->rejected>0,
            "rejected Broadcast admission must keep the original graph");
        if (compare_admission) {
            // Separate the original producers and result from the optional
            // broadcast stage. Retries would invalidate the paired comparison.
            std::set<std::pair<uint32_t,uint32_t>> selected;
            for (const auto &attempt:coordinator.attempts()) {
                check(attempt.state=="selected" &&
                    selected.emplace(attempt.identity.stage_id,attempt.identity.task_id).second,
                    "broadcast cost sample contains retries or duplicate tasks");
            }
            size_t original_tasks=0;
            for (const auto &stage:execution.query.stages) {
                original_tasks+=stage.tasks.size();
                for (const auto &task:stage.tasks)
                    check(selected.count({stage.id,task.id})==1,"broadcast cost sample lost an original task");
            }
            const size_t broadcast_tasks=installed?new_stages.begin()->second:0;
            check(selected.size()==original_tasks+broadcast_tasks &&
                facts->broadcast_rejections==size_t(!installed)+size_t(reject_twice) && facts->submitted==1,
                "unexpected task or admission count in broadcast cost sample");
            std::ostringstream sample_log;
            if (matched) {
                if (scale) {
                    check(original_tasks==8,"scale changed the original task count");
                    if (breakdown) {
                        const auto &query=coordinator.query_id();
                        if (block_layout) check_split_build(*facts,build_stage);
                        log_scale_probe_reads(installed?facts->admitted->plan():execution.query,*facts,probe_stage,query,probe_rows);
                        sample_log << "AQE_STAGE_IDS query=" << query << " result=" << execution.query.result_stage
                            << " probe=" << probe_stage << " build=" << build_stage;
                        if (installed) sample_log << " broadcast=" << new_stages.begin()->first;
                        sample_log << '\n';
                        log_worker_timings(sample_log,offsets,query,selected.size());
                    }
                    if (block_layout) sample_log << "AQE_BLOCK_LAYOUT_COST copies=" << copies;
                    else if (concentration) sample_log << "AQE_CONCENTRATION_COST copies=" << copies;
                    else if (multiplicity) sample_log << "AQE_MULTIPLICITY_COST copies=" << copies;
                    else sample_log << "AQE_SCALE_COST";
                    sample_log << " rows=" << probe_rows
                        << " order=" << (descending?"descending":"ascending");
                } else sample_log << "AQE_MATCH_COST";
                sample_log << " input=" << (dense?"dense":"sparse") << " rejections=" << facts->broadcast_rejections;
            } else sample_log << "AQE_ADMISSION_COST";
            sample_log << " pair=" << pair << " position=" << index%2
                << " query=" << coordinator.query_id() << " installed=" << installed
                << " original_tasks=" << original_tasks << " result_tasks=" << reducers
                << " broadcast_tasks=" << broadcast_tasks << " tasks=" << selected.size()
                << " action_us=" << action_us;
            std::cerr << sample_log.str() << '\n';
        }
        if (semi || anti) check(facts->result_has_semi_broadcast==semi && facts->result_has_anti_broadcast==anti,
            "local probe fixture must submit the intended ordinary semi or anti broadcast Join");
        if (cross) check(facts->result_has_cross_broadcast,
            "local probe fixture must submit an explicit equi Cross broadcast hash Join");
        if (local) {
            if (mode==8 || mode==9)
                check(facts->result_has_projected_local_probe,"Broadcast probe must retain its Project above the local read");
            check(facts->result_has_left_broadcast == build_left,
                "probe local-read fixture must install the intended physical broadcast build side");
            check(facts->admitted && !facts->graph_installations.empty() &&
                facts->admitted != facts->graph_installations.back(),
                "Broadcast must install a later probe read-only revision");
            const auto &before=facts->graph_installations.back()->plan();
            const auto &after=facts->admitted->plan();
            const auto result=std::find_if(after.stages.begin(),after.stages.end(),[&](const auto &stage) {
                return stage.id==after.result_stage;
            });
            check(result!=after.stages.end(),"installed probe layout lost its Result");
            for (const auto &task : result->tasks)
                check(std::count_if(task.input_ports.begin(),task.input_ports.end(),[](const auto &port) {
                    return port.kind==PartitionReadKind::MapRange;
                })==1 && std::count_if(task.input_ports.begin(),task.input_ports.end(),[](const auto &port) {
                    return port.kind==PartitionReadKind::Broadcast;
                })==1,"installed Result must preserve one complete build and one local probe domain");
            for (const auto &build : before.stages) if (std::any_of(build.exchanges.begin(),build.exchanges.end(),
                    [](const auto &edge) { return edge.kind==ExchangeKind::Broadcast; }))
                check(std::any_of(after.stages.begin(),after.stages.end(),[&](const auto &same) {
                    return same.id==build.id && plan_comparison_detail::Comparison::same(same,build);
                }),"probe layout revised the selected Broadcast build");
        }
        if(mode==3 || lose_probe || mode==probe_loss) {
            check(bool(removed),"Broadcast Join loss fixture did not remove a selected output");
            size_t repairs=0;
            bool fetched=false;
            for(const auto &attempt : coordinator.attempts()) {
                const auto &id=attempt.identity;
                if(id.stage_id==execution.query.result_stage) {
                    fetched |= attempt.state=="fetch_failed";
                    continue;
                }
                if(!id.attempt_id) continue;
                check(id.stage_id==removed->stage_id && id.task_id==removed->task_id && attempt.state=="selected",
                    "Broadcast Join loss re-executed a healthy producer or did not select its replacement");
                ++repairs;
            }
            check(fetched && repairs==1,"Broadcast Join loss must trigger one exact producer repair");
            if (mode==probe_loss)
                check(facts->invalidated==std::vector<TaskIdentity>{*removed} && facts->graph_installations.size()==1 &&
                    facts->submitted==1,"probe recovery must revoke the lost Attempt without resubmitting the Join");
            std::vector<std::shared_ptr<const Materialization>> builds;
            for(const auto &generation : facts->generations)
                if(generation->statistics.stage_id==removed->stage_id) builds.push_back(generation);
            check(builds.size()==2 && builds.back()->generation>builds.front()->generation &&
                std::find(builds.front()->statistics.selected.begin(),builds.front()->statistics.selected.end(),*removed)!=
                    builds.front()->statistics.selected.end() &&
                std::find(builds.back()->statistics.selected.begin(),builds.back()->statistics.selected.end(),*removed)==
                    builds.back()->statistics.selected.end(),
                "Broadcast Join recovery must replace the exact lost selected Attempt");
        }
        owner.invoke([&](e::PlanningOwnerAccess &access) {
            check((access.borrow(observed)->broadcast_candidates()>0)==(natural ? installed : adaptive && !demote && mode!=rule_off && mode!=probe_first),
                "runtime Broadcast candidate must respect AQE, the broadcast rule and sparse-build demotion");
        });
    }
    check_released();
}

void source_result_driver(const Directory &directory,const TableDefinition &fixed,const std::string &source,
        DuckDBExecutor &oracle,const std::vector<Endpoint> &workers,e::PlanningHeapHost &heap) {
    std::optional<NativeRDDExecution> execution;
    std::shared_ptr<const ResultActionFactory> factory;
    auto facts=std::make_shared<ResultDriverFacts>();
    std::weak_ptr<NativePlanningRuntime> runtime_probe;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread=util::ThreadContext::bind_root();
        auto runtime=NativePlanningRuntime::create_native_safe();runtime_probe=runtime;
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(runtime,context);
        auto connection=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        auto session=NativeReadSession::create(access,connection,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
            make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),
            make_native_read_log_diagnostics(access),NativeReadCachePolicy::DisabledRegistration,{});
        auto query=test::scan_query_fixture("orders",fixed);
        test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
        auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}});
        auto qe=session->execute_plan(build_catalyst_query(*connection.get(),query,provider));
        auto view=qe->to_rdd();
        execution=lower_native_rdd_execution(view,{p::PlanId(165),0},p::SessionId(166),{},access.dispatcher());
        check(execution->query.stages.size()==1,"source Result driver fixture must have no Shuffle");
        auto job=std::make_shared<NativeJobCompilation>(*execution->query.native_job);
        job->registered=[facts](const auto &) { ++facts->jobs; };execution->query.native_job=std::move(job);
        auto plan_services=make<ResultDriverServices>(view->region());
        auto revisions=[copy=*execution,facts](e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr plan,auto) {
            return std::make_unique<ResultDriverRevision>(access,plan,copy,facts);
        };
        // The revision fixture above owns its independent baseline; this new
        // attachment belongs only to the input consumed by the action factory.
        check(execution->result_plan.matches_plan(access, view->region(), execution->query),
            "source proof rejects its actual execution definition");
        auto foreign_definition = static_cast<const ExecutionPlan &>(execution->query);
        ++foreign_definition.result_stage;
        check(!execution->result_plan.matches_plan(access, view->region(), foreign_definition),
            "source proof accepted another execution definition");
        auto preparation = std::move(execution->query.preparation);
        auto unrelated = std::make_shared<int>(1);
        std::weak_ptr<int> preparation_lifetime = unrelated;
        execution->query.preparation = [unrelated]() -> std::unique_ptr<ExecutionPreparation> {
            throw std::logic_error("source Result factory must not invoke unrelated preparation");
        };
        factory=make_native_adaptive_result_action_factory(access,*execution,view,qe,plan_services,{},revisions,PlanningRequestContext::capture(context,conf));
        execution->query.preparation = std::move(preparation); unrelated.reset();
        check(preparation_lifetime.expired(), "source Result factory retained complete compilation attachments");
        auto foreign = *execution;
        auto foreign_job = std::make_shared<NativeJobCompilation>(*execution->query.native_job);
        foreign_job->definition.reset(); foreign.query.native_job = std::move(foreign_job);
        rejects([&] { (void)make_native_adaptive_result_action_factory(access,foreign,view,qe,plan_services,{},revisions,
            PlanningRequestContext::capture(context,conf)); });
        rejects([&] { (void)make_native_adaptive_result_action_factory(access,*execution,view,qe,plan_services,{}, {},PlanningRequestContext::capture(context,conf)); });
        rejects([&] { (void)make_native_adaptive_result_action_factory(access,*execution,view,qe,plan_services,{},revisions,
            PlanningRequestContext::capture(context,sql::internal::SQLConf::create_native_safe())); });
        auto foreign_qe=session->execute_plan(qe->logical());
        rejects([&] { (void)make_native_adaptive_result_action_factory(access,*execution,view,foreign_qe,plan_services,{},revisions,
            PlanningRequestContext::capture(context,conf)); });
    });
    for(size_t run=0;run<4;++run) {
        const bool cancel=run==2,reject=run==3;
        const auto owner_trace = [] { return std::make_pair(current_rpc_trace_parent(), lemo_query_trace_enabled()); };
        std::pair<std::string, int> original;
        heap.invoke([&](e::PlanningOwnerAccess &) { original = owner_trace(); });
        facts->expected_parent = run == 0 ? "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01" :
            run == 1 ? "" : "00-abcdef0123456789abcdef0123456789-abcdef0123456789-01";
        RpcTraceContext trace(facts->expected_parent);
        facts->reject_result=reject;facts->error={};facts->source_final=false;facts->fail_close=run==1;
        const auto delivery=run==1?QueryResultDelivery::RemotePartitions:QueryResultDelivery::LocalFile;
        auto action=factory->create();
        NetworkOptions options;options.aqe_enabled=false; // No fake revision adapter is exercised.
        test::RegisteredCoordinator coordinator(directory.path/("source-result-driver-"+std::to_string(run)),workers,options);
        if(cancel)check(coordinator.request_cancel(),"native owner accepts source driver cancellation");
        auto definition=CompiledQuery(execution->query).bind_execution(coordinator.query_id());
        const auto jobs_before=facts->jobs;
        if(cancel || reject) {
            bool actual=false;
            try { (void)action->execute(coordinator,std::move(definition),delivery); }
            catch(const Cancelled &) { actual=cancel; }
            catch(const std::runtime_error &error) { actual=reject && std::string(error.what()).find("actual Result plan admission rejected")!=std::string::npos; }
            check(actual && facts->error && !facts->source_final,"native/source failure must reach actual Result Future and adapter close");
            if(reject)check(coordinator.attempts().empty() && facts->jobs==jobs_before,"Result-plan rejection precedes native Job registration and dispatch");
        } else {
            const auto value=action->execute(coordinator,std::move(definition),delivery);
            check(facts->source_final && !facts->error,"success must consume the source Result event after native observer detach");
            check(facts->jobs==jobs_before+1,"one source Result action must execute exactly one native Job");
            if(delivery==QueryResultDelivery::LocalFile)
                check(oracle.query("SELECT * FROM ((SELECT * FROM read_parquet("+sql_string(value.artifact.string())+") EXCEPT ALL SELECT * FROM "+source+") UNION ALL (SELECT * FROM "+source+" EXCEPT ALL SELECT * FROM read_parquet("+sql_string(value.artifact.string())+")))").rows==0,"source driver result differs from oracle");
            else for(const auto &file:value.remote_files)NetworkClient(file.owner,30000).release_result(file.incarnation,file.key);
        }
        check(facts->adapters==run+1 && facts->validated==run+1 && facts->closed==run+1,"each source action has one actual adapter, Result submission and close");
        check(facts->trace_matches, "adaptive owner lost the action trace during admission or cleanup");
        heap.invoke([&](e::PlanningOwnerAccess &) {
            check(owner_trace() == original, "adaptive action leaked its trace to the planning owner");
        });
        rejects([&] { (void)action->execute(coordinator,{},delivery); });
        heap.collect();
    }
    factory={};execution.reset();heap.collect();check(runtime_probe.expired(),"source Result factory/driver roots must release their Session Runtime");
}

enum class ShuffleReplanSelection { All, ProjectedSkew, SkewCost, SkewSideCost, SkewDirectionCost, SkewBuildCost, SkewBuildProfile, DynamicInner, DynamicRight, SkewOuter, SkewMerge };

// Count logical input bytes on the installed plan, excluding retries and cache effects.
// Each side has three maps with one nonempty block each, all for the same key.
struct SkewReadCost {
    uint64_t unique_bytes, read_bytes, largest_bytes, left_bytes, right_bytes;
};

// Replay the admitted fragment while the selected files are still owned by
// the Workers. The profile belongs to this isolated connection only.
struct SkewReplay {
    const Directory &directory;
    bool planned_left;
    bool swapped;
    size_t hot = 0;

    std::string block(const TaskIdentity &identity, uint32_t port, uint32_t partition) const {
        for (const auto *worker : {"graph-worker-a","graph-worker-b"})
            for (const auto &session : fs::directory_iterator(directory.path / worker / "tmp")) {
                const auto path=session.path()/"tasks"/remote_task_key(identity)/"output"/output_file_name(port,partition);
                if (fs::is_regular_file(path)) return path.string();
            }
        throw std::runtime_error("missing skew replay block");
    }

    void observe(const PlanStage &stage, const PlanTask &task, std::vector<NativeFileInput> &inputs,
            size_t left_map_rows, size_t right_map_rows) {
        check(inputs[0].locations.size()==(swapped?3U:1U) && inputs[1].locations.size()==(swapped?1U:3U) &&
            task.input_ports.size()==2,"skew replay requires one block on the split side and three on the other");
        const auto left_rows=left_map_rows*inputs[0].locations.size();
        const auto right_rows=right_map_rows*inputs[1].locations.size();
        check(left_rows!=right_rows,"equal cardinalities cannot identify the build side");
        std::set<uint32_t> bound;
        for (const auto &binding : task.input_ports) {
            check(binding.inputs.size()==1 && bound.insert(binding.inputs.front()).second,"unexpected replay binding");
            inputs.at(binding.inputs.front()).port=binding.port;
        }
        d::DuckDB database(nullptr);
        d::Connection connection(database);
        auto root=restore_native_task(connection,plan_native_fragment(stage,task),inputs);
        auto enabled=connection.Query("SET enable_profiling='no_output'");
        if (enabled->HasError()) enabled->ThrowError();
        auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
        if (result->HasError()) result->ThrowError();
        check(result->RowCount()==left_rows*right_rows,"unexpected skew replay output");
        size_t joins=0;
        const auto visit=[&](auto &self, const d::ProfilingNode &node) -> void {
            const auto &metrics=node.GetOperatorMetrics();
            if (metrics.operator_type==d::PhysicalOperatorType::HASH_JOIN) {
                check(node.children.size()==2 && metrics.elements_returned==left_rows*right_rows,"unexpected physical hash join");
                // DuckDB 2.0.0 builds children[1]. All keys match, so the
                // asymmetric row counts identify the original sides after optimization.
                const auto probe=node.children[0]->GetOperatorMetrics().elements_returned;
                const auto build=node.children[1]->GetOperatorMetrics().elements_returned;
                check((probe==left_rows && build==right_rows) || (probe==right_rows && build==left_rows),
                    "ambiguous physical sides");
                std::cerr << "AQE_SKEW_BUILD_PROFILE task=" << task.id << " planned_left=" << planned_left
                    << " swapped=" << swapped << " left_rows=" << left_rows << " right_rows=" << right_rows
                    << " replay_left=" << (build==left_rows) << " probe_rows=" << probe << " build_rows=" << build
                    << " output_rows=" << metrics.elements_returned << '\n';
                ++joins;
            }
            for (const auto &child : node.children) self(self,*child);
        };
        d::QueryProfiler::Get(*connection.context).GetRootUnderLock([&](auto node) {
            check(bool(node),"missing skew replay profile");
            visit(visit,*node);
        });
        check(joins==1,"expected one physical hash join");
        ++hot;
    }
};

SkewReadCost check_skew_read_cost(const ExecutionPlan &plan, const PlanStage &terminal,
        const CoalescedDriverFacts &facts, bool split_left, bool split_right, size_t left_rows, size_t right_rows,
        SkewReplay *replay=nullptr) {
    const PlanShuffleDomains domains(plan);
    std::set<std::pair<uint32_t, uint32_t>> pairs;
    uint64_t unique_bytes = 0, read_bytes = 0, largest = 0;
    uint64_t side_bytes[2]={};
    size_t hot_tasks = 0;
    std::map<std::pair<size_t, uint32_t>, size_t> uses;
    for (const auto &task : terminal.tasks) {
        check(task.inputs.size() == 2, "skew read requires paired inputs");
        std::vector<NativeFileInput> inputs(replay?2:0);
        std::vector<uint32_t> maps[2];
        uint64_t bytes = 0;
        for (size_t side = 0; side < 2; ++side) {
            const auto &input = task.inputs[side];
            check(input.producer && input.shuffle, "expected a shared skew read");
            const auto &ref = *input.producer;
            const auto &range = *input.shuffle;
            const auto &domain = domains.check(input);
            // Use the first publication, before the fixture deletes a selected block.
            const auto first = std::find_if(facts.generations.begin(), facts.generations.end(),
                [&](const auto &generation) { return generation->statistics.stage_id == ref.stage_id; });
            check(first != facts.generations.end(), "missing skew producer statistics");
            for (const auto &map : (*first)->blocks.producers) {
                const auto id = map->identity.task_id;
                if (!std::binary_search(domain.maps->begin() + range.map_begin,
                        domain.maps->begin() + range.map_end, id)) continue;
                for (const auto &file : map->outputs) {
                    if (file.port != ref.port || file.partition < ref.partition ||
                            file.partition >= range.bucket_end || !file.rows) continue;
                    const auto expected_rows = side == 0 ? left_rows : right_rows;
                    check(file.rows == expected_rows && file.bytes > 0, "unexpected hot map block");
                    if (replay) inputs[side].locations.push_back(replay->block(map->identity,file.port,file.partition));
                    maps[side].push_back(id);
                    bytes += file.bytes;
                    if (++uses[{side, id}] == 1) {
                        unique_bytes += file.bytes;
                        side_bytes[side] += file.bytes;
                    }
                }
            }
        }
        for (auto left : maps[0]) for (auto right : maps[1])
            check(pairs.emplace(left, right).second, "repeated skew map pair");
        if (bytes && replay) replay->observe(terminal,task,inputs,left_rows,right_rows);
        if (bytes) ++hot_tasks;
        read_bytes += bytes;
        largest = std::max(largest, bytes);
    }
    check(uses.size() == 6 && pairs.size() == 9 && hot_tasks == (split_left ? 3U : 1U)*(split_right ? 3U : 1U),
        "incomplete hot reducer coverage");
    for (const auto &[key, count] : uses) {
        const bool opposite_split = key.first == 0 ? split_right : split_left;
        check(count == (opposite_split ? 3U : 1U), "unexpected hot block replication");
    }
    if (split_left || split_right)
        check(largest < unique_bytes && read_bytes > unique_bytes, "unexpected skew read cost");
    else check(largest==unique_bytes && read_bytes==unique_bytes,"unsplit reducer replicated input");
    std::cout << "SKEW_READ split_left=" << split_left << " split_right=" << split_right
              << " hot_tasks=" << hot_tasks << " unique_bytes=" << unique_bytes
              << " read_bytes=" << read_bytes << " largest_bytes=" << largest << '\n';
    return {unique_bytes,read_bytes,largest,side_bytes[0],side_bytes[1]};
}

void source_shuffle_join_replan(const Directory &directory,const std::vector<Endpoint> &workers,
        ShuffleReplanSelection selection=ShuffleReplanSelection::All, size_t rhs_map_rows=256) {
    constexpr size_t lhs_map_rows=256;
    auto root=directory.path;
    if (selection==ShuffleReplanSelection::SkewBuildProfile) {
        root/="profile-"+std::to_string(rhs_map_rows);
        check(fs::create_directory(root),"cannot isolate skew profile inputs");
    }
    DuckDBExecutor oracle((root/"skew-join-oracle").string());
    const auto lhs=root/"skew-join-left.parquet",rhs=root/"skew-join-right.parquet";
    const bool direction=selection==ShuffleReplanSelection::SkewDirectionCost;
    const bool profile=selection==ShuffleReplanSelection::SkewBuildProfile;
    const bool pin_build=profile || selection==ShuffleReplanSelection::SkewBuildCost;
    const bool compare_sides=pin_build || direction || selection==ShuffleReplanSelection::SkewSideCost;
    const bool cost=compare_sides || selection==ShuffleReplanSelection::SkewCost;
    if (cost) {
        for (const auto &path:{lhs,rhs}) {
            const std::string value=path==lhs?"i":"i+1000";
            oracle.query("COPY (SELECT 1::BIGINT AS key,CASE WHEN i%17<>0 THEN "+value+
                " END AS value FROM range("+std::to_string(path==lhs?lhs_map_rows:rhs_map_rows)+") r(i)) TO "+sql_string(path.string())+" (FORMAT PARQUET)");
        }
    } else {
        oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,10::BIGINT),(1,NULL),(1,30)) t(key,value)) TO "+
            sql_string(lhs.string())+" (FORMAT PARQUET)");
        oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,20::BIGINT),(1,20),(1,40)) t(key,value)) TO "+
            sql_string(rhs.string())+" (FORMAT PARQUET)");
    }
    const auto left=discover_parquet_table({lhs,lhs,lhs}),right=discover_parquet_table({rhs,rhs,rhs});
    const auto repeated_scan=[](const fs::path &path) {
        const auto file=sql_string(path.string());
        return "read_parquet(["+file+","+file+","+file+"])";
    };
    const auto outer_lhs=root/"dynamic-right-probe.parquet";
    const auto outer_rhs=root/"dynamic-right-build.parquet";
    oracle.query("COPY (SELECT 1::BIGINT key,CAST(hash(range) % 9223372036854775807 AS BIGINT) AS value FROM range(8192)) TO "+
        sql_string(outer_lhs.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,20::BIGINT),(2,40),(NULL,50)) t(key,value)) TO "+
        sql_string(outer_rhs.string())+" (FORMAT PARQUET)");
    const auto outer_left=discover_parquet_table({outer_lhs});
    const auto outer_right=discover_parquet_table({outer_rhs});
    enum class Scenario { Disabled, Installed, Rejected, LostBlock, DynamicOff, DynamicHash, DynamicRight, Cross, SkewLeftOuter, SkewRightOuter, SkewMerge, DynamicLeft, DefaultFloor, SingleSide };
    auto scenarios = cost ? std::vector<Scenario>{} : selection==ShuffleReplanSelection::ProjectedSkew ?
        std::vector<Scenario>{Scenario::Disabled,Scenario::DefaultFloor,Scenario::Installed,Scenario::Rejected,Scenario::LostBlock,Scenario::Cross} :
        selection==ShuffleReplanSelection::DynamicInner ? std::vector<Scenario>{Scenario::DynamicOff,Scenario::DynamicHash} :
        selection==ShuffleReplanSelection::DynamicRight ? std::vector<Scenario>{Scenario::DynamicRight} :
        selection==ShuffleReplanSelection::SkewOuter ? std::vector<Scenario>{Scenario::SkewLeftOuter,Scenario::SkewRightOuter} :
        selection==ShuffleReplanSelection::SkewMerge ? std::vector<Scenario>{Scenario::SkewMerge} :
        std::vector<Scenario>{Scenario::Disabled,Scenario::Installed,Scenario::Rejected,Scenario::LostBlock,
            Scenario::DynamicOff,Scenario::DynamicHash,Scenario::DynamicRight,Scenario::Cross,
            Scenario::SkewLeftOuter,Scenario::SkewRightOuter,Scenario::SkewMerge,Scenario::DynamicLeft,Scenario::DefaultFloor};
    uint64_t original_left=0,original_right=0,threshold=0;
    if (profile) scenarios={Scenario::Disabled,Scenario::SingleSide};
    else if (compare_sides) {
        // Warm up with the unsplit plan first, then measure all six orders.
        scenarios={Scenario::Disabled,Scenario::SingleSide,Scenario::Installed};
        const Scenario modes[]={Scenario::Disabled,Scenario::SingleSide,Scenario::Installed};
        for (const auto first:modes) for (const auto second:modes) {
            if (first==second) continue;
            scenarios.push_back(first);
            scenarios.push_back(second);
            for (const auto third:modes) if (third!=first && third!=second) scenarios.push_back(third);
        }
    } else if (cost) for (size_t pair=0;pair<=8;++pair) {
        scenarios.push_back(pair%2?Scenario::Installed:Scenario::Disabled);
        scenarios.push_back(pair%2?Scenario::Disabled:Scenario::Installed);
    }
    // Pair the same mode on the same Workers. Reverse which orientation
    // runs first every group, independently of the three-mode permutation.
    // Profiling crosses both input orders with both hints in each scenario.
    const size_t orientations=profile?4:(direction || pin_build)?2:1;
    for (size_t trial=0;trial<scenarios.size()*orientations;++trial) {
        const auto ordinal=trial/orientations;
        const auto scenario=scenarios[ordinal];
        const bool alternate=trial%2!=(ordinal/3)%2;
        const bool swapped=profile ? trial%orientations>=2 : direction && alternate;
        const bool build_left=pin_build && alternate;
        const bool cross=scenario==Scenario::Cross;
        const bool skew_left_outer=scenario==Scenario::SkewLeftOuter;
        const bool skew_right_outer=scenario==Scenario::SkewRightOuter;
        const bool skew_outer=skew_left_outer || skew_right_outer;
        const bool skew_merge=scenario==Scenario::SkewMerge;
        const bool single=scenario==Scenario::SingleSide;
        const bool installed=single || scenario==Scenario::Installed || scenario==Scenario::LostBlock || cross || skew_outer || skew_merge;
        const bool dynamic_right=scenario==Scenario::DynamicRight;
        const bool dynamic_left=scenario==Scenario::DynamicLeft;
        const bool dynamic_outer=dynamic_left || dynamic_right;
        const bool dynamic=scenario==Scenario::DynamicOff || scenario==Scenario::DynamicHash || dynamic_outer;
        const bool dynamic_hash=scenario==Scenario::DynamicHash || dynamic_outer;
        const auto left_map_rows=swapped?rhs_map_rows:lhs_map_rows;
        const auto right_map_rows=swapped?lhs_map_rows:rhs_map_rows;
        const auto &left_input=dynamic_left?outer_right:dynamic_right?outer_left:swapped?right:left;
        const auto &right_input=dynamic_left?outer_left:dynamic_right?outer_right:swapped?left:right;
        const auto expected=dynamic_outer?
            "SELECT l.value,r.value FROM read_parquet("+sql_string((dynamic_left?outer_rhs:outer_lhs).string())+
                ") l "+(dynamic_left?"LEFT":"RIGHT")+" JOIN read_parquet("+
                sql_string((dynamic_left?outer_lhs:outer_rhs).string())+") r ON l.key=r.key":
            "SELECT l.value,r.value FROM "+repeated_scan(swapped?rhs:lhs)+" l "+
                (skew_left_outer?"LEFT JOIN ":skew_right_outer?"RIGHT JOIN ":"JOIN ")+repeated_scan(swapped?lhs:rhs)+
                " r ON l.key=r.key"+(skew_outer?" AND l.value>r.value":"");
        const auto name="source-skew-join-"+std::to_string(int(scenario))+(cost?"-"+std::to_string(trial):"");
        auto facts=std::make_shared<CoalescedDriverFacts>();
        facts->reject_skew_join=scenario==Scenario::Rejected;
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        std::optional<ExplicitFixtureJoin> fixture;
        if (cross) fixture=ExplicitFixtureJoin::Cross;
        if (pin_build) fixture=build_left?ExplicitFixtureJoin::HashLeft:ExplicitFixtureJoin::HashRight;
        auto application=join_fixture_application(runtime,context,fixture);
        auto query=test::scan_query_fixture("skew_left",left_input);
        TableDefinition relation({},right_input.schema);relation.snapshot=right_input.snapshot;
        query.relational->relations.push_back({2,"skew_right","skew_right",relation});
        auto &block=query.native_blocks.front();
        block.inputs.push_back({2,0,"skew_right",right_input.schema});
        block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        auto condition=comparison_expression("=",test::query_column(query,1,"key"),test::query_column(query,2,"key"));
        if (skew_outer) condition=boolean_expression(ExpressionKind::And,{condition,
            comparison_expression(">",test::query_column(query,1,"value"),test::query_column(query,2,"value"))});
        block.joins.push_back({0,1,2,(skew_left_outer || dynamic_left)?NativeJoinKind::Left:
            (dynamic_right || skew_right_outer)?NativeJoinKind::Right:NativeJoinKind::Inner,condition});
        block.join_root=3;
        const auto value=[&](uint32_t side,bool null_extended) {
            auto original=test::query_column(query,side,"value");
            if (!null_extended) return original;
            auto nullable=*original;
            nullable.nullable=true;
            return Expression(std::make_shared<const BoundExpression>(std::move(nullable)));
        };
        test::query_outputs(query,{{"left_value",value(1,dynamic_right || skew_right_outer)},
            {"right_value",value(2,skew_left_outer || dynamic_left)}});
        NativePlanningOptions options;
        options.auto_broadcast = false;
        options.adaptive_broadcast = false;
        options.adaptive_skew = !dynamic && scenario != Scenario::Disabled;
        auto conf = native_preparation_detail::prepare_standard_read(4, options, true, false, false).conf;
        configure(conf);
        conf->set_conf_string("spark.sql.adaptive.localShuffleReader.enabled","false");
        if (dynamic) {
            conf->set_conf_string("spark.sql.adaptive.nonEmptyPartitionRatioForBroadcastJoin","0");
            conf->set_conf_string("spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold",dynamic_outer?"4096":dynamic_hash?"64MB":"0");
        }
        if (scenario != Scenario::DefaultFloor)
            conf->set_conf_string("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes",
                single?std::to_string(threshold):"1");
        conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes","1");
        if (cost) conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled","false");
        auto execution=application->compile(query,{{"skew_left",left_input},{"skew_right",right_input}},conf,[&](e::PlanningOwnerAccess &) {
            NativeReadPlanningConfiguration value;
            value.source_coalesced_aqe=true;
            auto &join=value.session.planner.join_selection.join_selection;
            join.testing=!dynamic;
            join.force_apply_shuffled_hash_join=(dynamic || skew_merge || pin_build)?"false":"true";
            join.prefer_sort_merge_join=true;
            join.auto_broadcast_join_threshold=-1;join.num_shuffle_partitions=4;
            value.session.preparations.requirements.num_shuffle_partitions=4;
            value.session.preparations.requirements.default_num_shuffle_partitions=4;
            value.decorate_source_revision=[facts,dynamic,cross,skew_merge,pin_build,build_left](NativeAdaptiveRevisionDriverFactory next) {
                return [facts,dynamic,cross,skew_merge,pin_build,build_left,next=std::move(next)](e::PlanningOwnerAccess &access,auto controller,auto base) {
                    facts->result_stage=base->plan().result_stage;
                    if (pin_build) check(controller->input_plan()->exists([&](const auto &node) {
                        const auto join=access.cast<const e::joins::ShuffledHashJoinExec>(node);
                        return join && join->build_side()==(build_left?c::BuildLeft:c::BuildRight);
                    }),"initial Shuffle Hash Join ignored the requested build side");
                    if (dynamic || skew_merge) check(controller->input_plan()->exists([&](const auto &node) {
                        return bool(access.cast<const e::joins::SortMergeJoinExec>(node));
                    }),"scenario must begin with an actual SortMergeJoin");
                    if (cross) check(controller->input_plan()->exists([&](const auto &node) {
                        const auto join=access.cast<const e::joins::ShuffledHashJoinExec>(node);
                        return join && access.cast<const c::Cross>(join->join_type());
                    }),"CROSS fixture must begin with an explicit Cross SHJ");
                    return std::make_unique<RecordedCoalescedRevision>(access,controller,std::move(base),facts,next);
                };
            };
            return value;
        },{p::PlanId(710+int(scenario)),0},p::SessionId(720+int(scenario)),[] {},scalar_storage_schema(block.output_schema));
        check(execution.query.adaptive && execution.query.adaptive->shuffle_read_policy &&
            execution.query.adaptive->regions.empty(),
            "source Join must not install legacy native Join candidates alongside Shuffle reads");
        const bool lose_block=scenario==Scenario::LostBlock || dynamic_outer || skew_outer || skew_merge;
        std::optional<TaskIdentity> removed;
        SkewReplay replay{directory,build_left,swapped};
        SchedulingHooks hooks;
        hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &consumer) {
            const bool observe=profile && single && !replay.hot;
            if ((!observe && (!lose_block || removed)) || consumer.stage_id!=facts->result_stage) return true;
            check(bool(facts->admitted),"missing installed Skew Join");
            const auto &plan=facts->admitted->plan();
            const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &value) {
                return value.id==consumer.stage_id;
            });
            check(stage!=plan.stages.end(),"missing installed Result");
            if (observe) {
                check_skew_read_cost(plan,*stage,*facts,!swapped,swapped,left_map_rows,right_map_rows,&replay);
                return true;
            }
            const auto task=std::find_if(stage->tasks.begin(),stage->tasks.end(),[&](const auto &value) {
                return value.id==consumer.task_id;
            });
            check(task!=stage->tasks.end(),"Join loss targeted a foreign Result Task");
            const PlanShuffleDomains domains(plan);
            for (const auto &input : task->inputs) {
                if (!input.producer) continue;
                const auto &ref=*input.producer;
                for (const auto &generation : facts->generations) {
                    if (generation->statistics.stage_id!=ref.stage_id) continue;
                    for (const auto &map : generation->blocks.producers) {
                        if (input.shuffle) {
                            const auto &domain=domains.check(input);
                            const auto &range=*input.shuffle;
                            if (!std::binary_search(domain.maps->begin()+range.map_begin,domain.maps->begin()+range.map_end,
                                    map->identity.task_id)) continue;
                        } else if (map->identity.task_id!=ref.task_id) continue;
                        for (const auto &file : map->outputs) {
                            if (file.port!=ref.port || file.partition!=ref.partition || !file.rows || !file.bytes) continue;
                            for (const auto *worker : {"graph-worker-a","graph-worker-b"})
                                for (const auto &session : fs::directory_iterator(directory.path / worker / "tmp")) {
                                    const auto path=session.path()/"tasks"/remote_task_key(map->identity)/"output"/
                                        output_file_name(file.port,file.partition);
                                    if (!fs::is_regular_file(path)) continue;
                                    check(fs::remove(path),"cannot remove selected Join shuffle block");
                                    removed=map->identity;
                                    return true;
                                }
                        }
                    }
                }
            }
            return true; // Cold reducer Tasks may precede the hot reducer.
        };
        test::RegisteredCoordinator coordinator(root/name,workers,{},hooks);
        std::map<fs::path,uintmax_t> offsets;
        if (cost) {
            drain_logging();
            offsets=worker_log_offsets(directory.path);
        }
        const auto started=std::chrono::steady_clock::now();
        const auto result=execute_source_action(coordinator,execution.query);
        const auto action_us=std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now()-started).count();
        if (cost) drain_logging();
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+
            ") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "source Skew Join changed the result bag");
        if (lose_block) {
            check(removed && std::find(facts->invalidated.begin(),facts->invalidated.end(),*removed)!=facts->invalidated.end(),
                "the installed Join must invalidate the deleted selected Shuffle output");
            size_t repairs=0;
            bool fetch_failed=false;
            for (const auto &attempt : coordinator.attempts()) {
                const auto &id=attempt.identity;
                if (id.stage_id==facts->result_stage) {
                    fetch_failed |= attempt.state=="fetch_failed";
                } else if (id.attempt_id) {
                    check(id.stage_id==removed->stage_id && id.task_id==removed->task_id &&
                        attempt.state=="selected","Join must repair only the invalidated mapper");
                    ++repairs;
                }
            }
            check(fetch_failed && repairs==1,"Join did not select exactly one replacement mapper");
        }
        const auto check_shuffle_producers=[&] {
            for (const auto &revision : facts->graph_installations) {
                const auto &stages=revision->plan().stages;
                check(stages.size()==execution.query.stages.size(),"Join Result revision changed the Stage domain");
                for (const auto &stage : execution.query.stages) {
                    if (stage.id==execution.query.result_stage) continue;
                    check(std::any_of(stages.begin(),stages.end(),[&](const auto &retained) {
                        return retained.id==stage.id && plan_comparison_detail::Comparison::same(retained,stage);
                    }),"Join Result revision changed an existing Shuffle producer");
                }
            }
        };
        if (dynamic) {
            if (dynamic_outer) {
                using Strategy = CoalescedDriverFacts::LeftStrategy;
                const auto &strategies = facts->graph_left_strategies;
                const auto chose_left = std::find(strategies.begin(), strategies.end(), Strategy::HashBuildLeft);
                const bool left_transition = chose_left != strategies.end() &&
                    std::all_of(strategies.begin(), chose_left, [](auto strategy) { return strategy == Strategy::SortMerge; }) &&
                    std::all_of(chose_left, strategies.end(), [](auto strategy) { return strategy == Strategy::HashBuildLeft; });
                const bool installed_strategy = !facts->graph_installations.empty() && !facts->result_has_sort_merge &&
                    (dynamic_right || left_transition);
                check(facts->result_has_shuffled_hash && installed_strategy && facts->submitted == 1,
                    "published MapStats changed the selected native Outer Join strategy or repeated Result submission");
                check_shuffle_producers();
                bool qualifying=false, oversized=false;
                for (const auto &generation : facts->generations) {
                    uint64_t largest=0;
                    for (const auto &bucket : generation->statistics.port_partitions)
                        largest=std::max(largest,bucket.second.stored_bytes);
                    qualifying |= largest>0 && largest<=4096;
                    oversized |= largest>4096;
                }
                check(qualifying && oversized,"dynamic Outer requires one small and one oversized Shuffle input");
                check(dynamic_left ? facts->result_has_left_outer_build_left : facts->result_has_right_outer_build_right,
                    "dynamic Outer must install a SHJ built on its preserved side");
            } else {
                check(facts->result_has_shuffled_hash==dynamic_hash && facts->result_has_sort_merge==!dynamic_hash &&
                        (!dynamic_hash || !facts->graph_installations.empty()) && facts->submitted==1,
                    "published MapStats must drive the selected native Inner Join strategy");
                check_shuffle_producers();
            }
            continue;
        }
        const auto format=skew_left_outer?left_outer_skew_join_format:skew_right_outer?right_outer_skew_join_format:skew_merge?ordered_inner_skew_join_format:27u;
        const auto skew_installations=std::count_if(facts->graph_installations.begin(),facts->graph_installations.end(),
            [&](const auto &revision) {
                return std::any_of(revision->plan().stages.begin(),revision->plan().stages.end(),[&](const auto &stage) {
                    return stage.id==revision->plan().result_stage && stage.native_fragment &&
                        stage.native_fragment->format_version==format && stage.native_fragment->partition_pairs;
                });
            });
        if (single || scenario==Scenario::Installed || scenario==Scenario::LostBlock || cross)
            check(facts->result_has_projected_skew_join,"installed skew SHJ must preserve Result and both input Projects");
        check(skew_installations==int(installed) && facts->submitted==1,
            "source Skew Join must honor its rule and installation receipt");
        if (scenario==Scenario::Rejected) check(facts->skew_rejections==1,
            "source Skew Join rejection must reject the actual paired-read proposal");
        if (cross) check(facts->result_has_skew_cross,
            "CROSS fixture must submit the explicit Cross SHJ with skew reads");
        if (cost) {
            check_shuffle_producers();
            check(oracle.query(actual).rows==9*left_map_rows*right_map_rows,"skew cost changed the output count");
            // Even without skew reads AQE may revise Result projections.
            check(!installed || facts->admitted,"missing installed skew plan");
            const auto &plan=facts->admitted?facts->admitted->plan():execution.query;
            const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &candidate) {
                return candidate.id==plan.result_stage;
            });
            check(stage!=plan.stages.end() && stage->native_fragment &&
                bool(stage->native_fragment->partition_pairs)==installed && stage->tasks.size()==(single?6U:installed?12U:4U),
                "unexpected skew comparison task count");
            std::set<std::pair<uint32_t,uint32_t>> selected;
            for (const auto &attempt:coordinator.attempts())
                check(attempt.state=="selected" && selected.emplace(attempt.identity.stage_id,attempt.identity.task_id).second,
                    "skew comparison retried or duplicated a task");
            for (const auto &part:plan.stages) for (const auto &task:part.tasks)
                check(selected.count({part.id,task.id})==1,"missing skew comparison task");
            check(selected.size()==6+stage->tasks.size(),"unexpected skew comparison attempts");
            const auto &left_bytes=swapped?original_right:original_left;
            const auto &right_bytes=swapped?original_left:original_right;
            const bool split_left=installed && (!single || left_bytes>right_bytes);
            const bool split_right=installed && (!single || right_bytes>left_bytes);
            const auto reads=check_skew_read_cost(plan,*stage,*facts,split_left,split_right,left_map_rows,right_map_rows);
            if (compare_sides && trial==0) {
                original_left=reads.left_bytes;
                original_right=reads.right_bytes;
                const auto smaller=std::min(left_bytes,right_bytes),larger=std::max(left_bytes,right_bytes);
                check(larger>smaller+1,"single-side comparison needs distinct hot bucket sizes");
                threshold=smaller+(larger-smaller)/2;
            }
            if (compare_sides) {
                check(reads.left_bytes==left_bytes && reads.right_bytes==right_bytes,
                    "hot input changed after threshold calibration");
                check(reads.read_bytes==left_bytes*(split_right?3:1)+right_bytes*(split_left?3:1),
                    "unexpected replicated hot input");
            }
            if (profile) {
                check(facts->result_hash_build_left==build_left &&
                    (!single || (split_left==!swapped && split_right==swapped && replay.hot==3)),
                    "missing submitted build side or hot task profiles");
                continue;
            }
            std::ostringstream sample;
            log_worker_timings(sample,offsets,coordinator.query_id(),selected.size());
            sample << (pin_build?"AQE_SKEW_BUILD_COST":direction?"AQE_SKEW_DIRECTION_COST":compare_sides?"AQE_SKEW_SIDE_COST":"AQE_SKEW_COST")
                << " query=" << coordinator.query_id() << " result=" << stage->id;
            if (pin_build) {
                check(facts->result_hash_build_left==build_left,"submitted Shuffle Hash Join changed build side");
                check(!single || split_left,"single-side comparison must always split the same left input");
                sample << " build_left=" << *facts->result_hash_build_left;
            } else if (direction) {
                check(facts->result_hash_build_left.has_value(),"missing submitted Shuffle Hash Join");
                sample << " swapped=" << swapped << " build_left=" << *facts->result_hash_build_left;
            }
            if (compare_sides) {
                sample << " group=" << ordinal/3 << " position=" << ordinal%3
                    << " left=" << split_left << " right=" << split_right << " threshold=" << (single?threshold:1)
                    << " left_bytes=" << left_bytes << " right_bytes=" << right_bytes;
            } else sample << " pair=" << trial/2 << " position=" << trial%2 << " split=" << installed;
            sample << " unique_bytes=" << reads.unique_bytes << " read_bytes=" << reads.read_bytes
                << " largest_bytes=" << reads.largest_bytes << " action_us=" << action_us;
            std::cerr << sample.str() << '\n';
            continue;
        }
        if (!installed) {
            check_shuffle_producers();
            continue;
        }
        const auto &plan=facts->admitted->plan();
        const auto terminal=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &value) {
            return value.id==plan.result_stage;
        });
        check(terminal!=plan.stages.end() && terminal->native_fragment && terminal->native_fragment->format_version==format &&
            terminal->tasks.size()==(skew_outer?6U:12U),"Skew Join installed the wrong format or pair count");
        // Right outer can filter NULL left values before Shuffle via l.value > r.value.
        check_skew_read_cost(plan, *terminal, *facts, !skew_right_outer, !skew_left_outer,
            skew_right_outer?2U:3U,3U);
        if (skew_merge) {
            check(facts->result_has_sorted_skew_merge && !facts->result_has_shuffled_hash &&
                facts->admitted->task_base(terminal->id,0)->validation_class()==ordered_inner_skew_join_task_validation_class,
                "ordered Skew Join must submit SMJ with both local sorts and require the new Worker capability");
            auto invalid=plan;
            auto &stage=invalid.stages.at(size_t(terminal-plan.stages.begin()));
            stage.native_variants.push_back(*stage.native_fragment);
            stage.native_fragment->format_version=65;
            stage.native_fragment->partition_pairs=false;
            stage.checked_computations.clear();
            for (auto &task : stage.tasks) task.native_variant=1;
            rejects([&] { (void)validate_plan(invalid); });
        }
        const auto split=[](const PlanInput &input) {
            return input.shuffle && input.shuffle->map_end==input.shuffle->map_begin+1;
        };
        if (skew_outer) {
            check(facts->admitted->task_base(terminal->id,0)->computation()->validation_class()==outer_skew_join_task_validation_class,
                "outer Skew Join requires the new Worker Task capability");
            const auto retained=skew_left_outer?0u:1u;
            size_t partial=0;
            for (const auto &task : terminal->tasks) {
                check(task.inputs.size()==2 && task.inputs[1-retained].shuffle &&
                    task.inputs[1-retained].shuffle->map_begin==0 && task.inputs[1-retained].shuffle->map_end==3,
                    "each outer Join pair must read the complete non-preserved side");
                partial+=split(task.inputs[retained]);
            }
            check(partial==3,"only the preserved side of the hot reducer must split");
            auto invalid=plan;
            auto &stage=invalid.stages.at(size_t(terminal-plan.stages.begin()));
            stage.native_fragment->format_version=skew_left_outer?right_outer_skew_join_format:left_outer_skew_join_format;
            stage.checked_computations={make_task_computation_base(*stage.native_fragment)};
            rejects([&] { (void)validate_plan(invalid); });
        } else {
            check(std::count_if(terminal->tasks.begin(),terminal->tasks.end(),[&](const auto &task) {
                return task.inputs.size()==2 && split(task.inputs[0]) && split(task.inputs[1]);
            })==9,"both sides of the hot reducer must split");
        }
    }
}

void write_aqe_sources(const Directory &directory, DuckDBExecutor &oracle) {
    if(directory.prepared_sources)return;
    const auto a = directory.path/"a.parquet", b = directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT),(1,10),(1,NULL),(2,NULL),(2,NULL))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,20::BIGINT),(1,10),(NULL,NULL),(2,NULL))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
}

void prepare_aqe_sources(const Directory &directory) {
    if(directory.prepared_sources)return;
    DuckDBExecutor writer((directory.path/"input-writer").string());
    write_aqe_sources(directory, writer);
}

enum class AqeFixturePart { Replay, SourceDrivers, ExtendedSourceChains, ResultActions, ReadOccurrences };

void run_source_cases(const Directory &directory, const TableDefinition &fixed, const std::string &source,
        DuckDBExecutor &oracle, const std::vector<Endpoint> &workers, e::PlanningHeapHost &heap,
        AqeFixturePart part) {
    if (part == AqeFixturePart::SourceDrivers) {
        source_chained_result_driver(directory,fixed,source,oracle,workers,heap,{},0,false,true,5,false,false,false,false,true);
        source_chained_application_entry(directory,fixed,source,oracle,workers);
        source_chained_application_entry(directory,fixed,source,oracle,workers,false,false,true);
        source_result_driver(directory,fixed,source,oracle,workers,heap);
        source_coalesced_driver(directory,fixed,source,oracle,workers,heap);
        source_chained_result_driver(directory,fixed,source,oracle,workers,heap);
        source_chained_result_driver(directory,fixed,source,oracle,workers,heap,{},0,true);
        source_chained_result_driver(directory,fixed,source,oracle,workers,heap,{},0,false,true);
        return;
    }
    if (part == AqeFixturePart::ExtendedSourceChains) {
        for(size_t cuts:{3U,5U})source_chained_result_driver(directory,fixed,source,oracle,workers,heap,{},0,false,true,cuts);
        for(size_t cuts:{3U,5U})source_chained_result_driver(directory,fixed,source,oracle,workers,heap,{},0,false,true,cuts,true);
        for(size_t cuts:{4U,6U})source_chained_result_driver(directory,fixed,source,oracle,workers,heap,{},0,false,true,cuts,true,true);
        for(size_t cuts:{4U,6U})source_chained_result_driver(directory,fixed,source,oracle,workers,heap,{},0,false,true,cuts,true,true,false,true);
        source_application_entry(directory, fixed, source, oracle, workers, false);
        source_application_entry(directory, fixed, source, oracle, workers, true);
        return;
    }
    throw std::invalid_argument("case is not approved for the shared AQE fixture");
}

void run(const Directory &directory,bool source_graph_only=false,bool graph_loss=false,bool shared_graph_loss=false,
        BroadcastReplanSelection broadcast_selection=BroadcastReplanSelection::All,ShuffleReplanSelection shuffle_selection=ShuffleReplanSelection::All,
        bool rebalance_only=false, AqeFixturePart part=AqeFixturePart::Replay,int occurrence_mode=0) {
    auto planning_heap = std::make_unique<e::PlanningHeapHost>();
    auto planning_owner = planning_heap->dispatcher();
    rejects([&] { make_native_shuffle_query_stage_observer({}, planning_owner, nullptr); });
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    write_aqe_sources(directory, oracle);
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    if(source_graph_only) {
        FileBackedShuffleFixture file_backed;
        planning_owner={};planning_heap->close();
        WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"graph-worker-a");first.start();
        WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"graph-worker-b");second.start();
        const std::vector<Endpoint> workers{first.endpoint(),second.endpoint()};
        if (part==AqeFixturePart::ReadOccurrences) {
            if (occurrence_mode>=4) source_repartition_application(directory,fixed,source,oracle,workers,
                {{directory.path/"graph-worker-a",first.incarnation()},{directory.path/"graph-worker-b",second.incarnation()}},occurrence_mode-4);
            else source_occurrence_application(directory,fixed,source,oracle,workers,
                {{directory.path/"graph-worker-a",first.incarnation()},{directory.path/"graph-worker-b",second.incarnation()}},occurrence_mode);
            return;
        }
        const auto rebalance_result_cases = [&] {
            source_rebalance_rectangle_replay(directory,workers,true,RebalancePolicy::TinyTarget);
            source_rebalance_rectangle_replay(directory,workers,false,RebalancePolicy::TinyTarget);
            source_rebalance_rectangle_replay(directory,workers,false,RebalancePolicy::DefaultTarget);
            source_rebalance_rectangle_replay(directory,workers,false,RebalancePolicy::Disabled);
        };
        if (rebalance_only) {
            rebalance_result_cases();
            return;
        }
        if (shuffle_selection!=ShuffleReplanSelection::All) {
            source_shuffle_join_replan(directory, workers, shuffle_selection);
            // Keep the split side at 256 rows. The replicated side now has
            // three blocks but fewer rows in total (3 x 64 instead of 3 x 256).
            if (shuffle_selection==ShuffleReplanSelection::SkewBuildProfile)
                source_shuffle_join_replan(directory,workers,shuffle_selection,64);
            return;
        }
        const bool split_build=broadcast_selection==BroadcastReplanSelection::BlockLayoutCost;
        if (split_build || broadcast_selection==BroadcastReplanSelection::ConcentrationCost) {
            for (bool descending:{false,true}) {
                for (size_t level:{3U,9U}) {
                    const auto copies=descending?12-level:level;
                    Directory sample(directory.path/((descending?"down-":"up-")+std::to_string(copies)));
                    fs::create_directory(sample.path);
                    std::vector<fs::path> files;
                    if (split_build) files=write_split_build(oracle,sample.path,copies==9);
                    else {
                        const auto base=sample.path/"base.parquet",extra=sample.path/"extra.parquet";
                        for (const auto &file:{base,extra}) {
                            const std::string key=file==extra && copies==9?"1::BIGINT":"k";
                            oracle.query("COPY (SELECT "+key+" AS key,10::BIGINT AS value FROM ("+
                                dense_probe_keys+") t ORDER BY k) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
                        }
                        files={extra,base,extra};
                    }
                    const auto build=discover_parquet_table(files);
                    const auto scan="read_parquet(["+sql_string(files.at(0).string())+","+sql_string(files.at(1).string())+","+
                        sql_string(files.at(2).string())+"])";
                    check(oracle.query("SELECT 1 FROM "+scan).rows==12 &&
                        oracle.query("SELECT key FROM "+scan+" GROUP BY key HAVING count(*)=CASE WHEN key=1 THEN "+
                        std::to_string(copies)+" ELSE "+std::to_string((12-copies)/3)+" END").rows==4 &&
                        oracle.query("SELECT 1 FROM "+scan+" WHERE key=1").rows==copies,
                        "unexpected build concentration");
                    source_broadcast_join_replan(sample,build,scan,workers,broadcast_selection,262144,descending,copies);
                }
            }
            return;
        }
        if (broadcast_selection==BroadcastReplanSelection::MultiplicityCost) {
            // A is scanned twice and B contributes one match. Change only
            // non-null keys in A, keeping the five-copy fixture as the midpoint.
            for (bool descending:{false,true}) {
                for (size_t level:{1U,5U,9U}) {
                    const auto copies=descending?10-level:level;
                    Directory sample(directory.path/((descending?"down-":"up-")+std::to_string(copies)));
                    fs::create_directory(sample.path);
                    const auto file=sample.path/"build.parquet";
                    oracle.query("COPY (SELECT CASE WHEN i=0 THEN NULL WHEN i<="+std::to_string((copies-1)/2)+
                        " THEN 1 ELSE 2 END::BIGINT AS key, CASE WHEN i=1 THEN 10 END::BIGINT AS value"
                        " FROM range(5) t(i) ORDER BY i) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
                    const auto build=discover_parquet_table({file,b,file});
                    const auto scan="read_parquet(["+sql_string(file.string())+","+sql_string(b.string())+","+
                        sql_string(file.string())+"])";
                    check(oracle.query("SELECT 1 FROM "+scan).rows==14 &&
                        oracle.query("SELECT 1 FROM "+scan+" WHERE key=1").rows==copies &&
                        oracle.query("SELECT 1 FROM "+scan+" WHERE key=2").rows==10-copies,
                        "unexpected build key multiplicities");
                    source_broadcast_join_replan(sample,build,scan,workers,broadcast_selection,262144,descending,copies);
                }
            }
            return;
        }
        if (broadcast_selection==BroadcastReplanSelection::ScaleCost) {
            // Keep the worker pair and build files fixed. Each size and pass
            // owns its input files, warmups, and coordinator job directories.
            std::vector<size_t> sizes{4096,16384,65536,262144};
            for (bool descending : {false,true}) {
                if (descending) std::reverse(sizes.begin(),sizes.end());
                for (auto rows:sizes) {
                    Directory sample(directory.path/((descending?"down-":"up-")+std::to_string(rows)));
                    fs::create_directory(sample.path);
                    source_broadcast_join_replan(sample,fixed,source,workers,broadcast_selection,rows,descending);
                }
            }
            return;
        }
        if (broadcast_selection!=BroadcastReplanSelection::All) {
            source_broadcast_join_replan(directory,fixed,source,workers,broadcast_selection);
            return;
        }
        if(shared_graph_loss) {
            e::PlanningHeapHost heap;
            const std::vector<std::pair<fs::path,std::string>> files{
                {directory.path/"graph-worker-a",first.incarnation()},{directory.path/"graph-worker-b",second.incarnation()}};
            source_chained_result_driver(directory,fixed,source,oracle,workers,heap,files,0,false,false,5,false,false,false,false,true,true);
            source_chained_result_driver(directory,fixed,source,oracle,workers,heap,files,0,false,false,5,false,false,false,false,true,true,true);
            source_chained_result_driver(directory,fixed,source,oracle,workers,heap,files,0,false,false,5,false,false,false,false,true,true,false,true);
            return;
        }
        if(!graph_loss) {
            source_empty_graph_application(directory,fixed,source,workers);
            source_broadcast_join_replan(directory,fixed,source,workers);
            source_shuffle_join_replan(directory,workers);
            rebalance_result_cases();
            source_rebalance_rectangle_replay(directory,workers,true,RebalancePolicy::TinyTarget,true);
            source_rebalance_rectangle_replay(directory,workers,true,RebalancePolicy::TinyTarget,true,true);
            source_rebalance_rectangle_replay(directory,workers,true,RebalancePolicy::TinyTarget,true,true,true);
        }
        source_chained_application_entry(directory,fixed,source,oracle,workers,true,graph_loss);
        return;
    }
    std::vector<Built> plans;
    if (part == AqeFixturePart::Replay) {
        const std::vector<Case> cases{{},{false},{true,false},{true,true,false},{true,true,true,false},
            {true,true,true,true,true},{true,true,true,true,false,true},{true,true,true,true,false,false,false}};
        for(const auto &scenario:cases) {
            std::cerr << "NATIVE_AQE phase=compile case=" << plans.size() << '\n';
            plans.push_back(compile(fixed,scenario,planning_owner));
            std::cerr << "NATIVE_AQE phase=compiled case=" << plans.size()-1 << '\n';
            planning_heap->collect();
            // The factory roots the detached Exchange clone, whose backend/cache
            // starts empty. Sealed Job metadata does not own compilation services.
            check(plans.back().runtime.expired(),
                "sealed native artifact retained its compilation Runtime across collection");
        }
        planning_owner = {};
        rejects([&] { planning_heap->close(); }); // Actual factory roots, without the caller's dispatcher lease.
    }
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    if (part == AqeFixturePart::SourceDrivers || part == AqeFixturePart::ExtendedSourceChains) {
        run_source_cases(directory, fixed, source, oracle, {first.endpoint(), second.endpoint()}, *planning_heap, part);
        return;
    }
    if (part == AqeFixturePart::ResultActions) {
        // Separate real Stage -> handler -> Future -> publication executions.
        for (const auto &mode : std::vector<std::pair<bool, QueryResultDelivery>>{
                {false, QueryResultDelivery::LocalFile}, {false, QueryResultDelivery::RemotePartitions},
                {true, QueryResultDelivery::LocalFile}, {true, QueryResultDelivery::RemotePartitions}}) {
            const bool cancel = mode.first;
            const auto delivery = mode.second;
            const bool remote = delivery == QueryResultDelivery::RemotePartitions;
            NativeResultStageExecution result_stage;
            auto live = compile(fixed, Case{}, planning_heap->dispatcher(), false, &result_stage);
            check(!live.runtime.expired() && !result_stage.is_materialized() && !result_stage.has_failed(),
                "external Result owner must retain the actual Session/PP until execution drains");
            {
                NetworkOptions options; options.aqe_enabled = true; options.aqe_rules.coalesce = true;
                const auto name = std::string("result-stage-") + (remote ? "remote-" : "local-") + (cancel ? "cancel" : "success");
                test::RegisteredCoordinator coordinator(directory.path/name,
                    {first.endpoint(), second.endpoint()}, options);
                auto query = live.execution.query;
                auto definition = std::move(query).bind_execution(coordinator.query_id());
                auto foreign = definition;
                foreign.native_job = std::make_shared<const NativeJobCompilation>(*definition.native_job);
                rejects([&] { (void)result_stage.execute(coordinator, foreign, delivery); });
                check(!result_stage.is_materialized() && !result_stage.has_failed(),
                    "foreign compilation is rejected before handler submission or Stage state mutation");
                if (cancel) {
                    check(coordinator.request_cancel(), "cancel source accepts cancellation before Result dispatch");
                    std::exception_ptr actual;
                    try { (void)result_stage.execute(coordinator, std::move(definition), delivery); }
                    catch (const Cancelled &) { actual = std::current_exception(); }
                    check(actual && result_stage.has_failed() && !result_stage.is_materialized(),
                        "actual cancellation settles the handler Future and publishes Stage failure only");
                    auto failure = result_stage.failure();
                    std::exception_ptr retained;
                    try { failure.rethrow(); } catch (...) { retained = std::current_exception(); }
                    check(retained == actual, "actual Result Stage publishes the same execution cancellation record");
                } else {
                    const auto value = result_stage.execute(coordinator, definition, delivery);
                    const auto &delivered = value.get<NativeResultHandlerValue>().result();
                    check(result_stage.is_materialized() && !result_stage.has_failed() && !result_stage.failure(),
                        "actual handler success reaches the original Result Stage publication cells");
                    source_job_completed(*live.observed, coordinator.attempts(), 1);
                    rejects([&] { (void)result_stage.execute(coordinator, definition, delivery); });
                    // Only the external consumer renews/releases these native
                    // descriptors; the planning graph must not own Worker leases.
                    struct ConsumerLeaseGuard {
                        const std::vector<RemoteResultFile> &files;
                        bool released = false;
                        ~ConsumerLeaseGuard() {
                            if (!released) for (const auto &file : files)
                                try { NetworkClient(file.owner, 30000).release_result(file.incarnation, file.key); } catch (...) {}
                        }
                    } leases{delivered.remote_files};
                    std::string actual;
                    if (remote) {
                        check(delivered.artifact.empty() && !delivered.remote_files.empty(),
                            "remote Result Stage must return actual Worker descriptors without a Master result file");
                        const auto &receipts = live.observed->job_receipts.front();
                        check(delivered.remote_files.size() == receipts.size(), "remote delivery must retain each actual nonempty selected output");
                        result_stage = {};
                        planning_heap->collect();
                        check(live.runtime.expired(), "remote consumer value must not keep the released Session/PP Runtime alive");
                        std::string paths;
                        for (size_t i = 0; i < delivered.remote_files.size(); ++i) {
                            const auto &file = delivered.remote_files[i];
                            check(file.identity.query_id == coordinator.query_id() &&
                                std::any_of(receipts.begin(), receipts.end(), [&](const auto &receipt) {
                                    return receipt.selected->identity == file.identity && file.output < receipt.selected->outputs.size() &&
                                        receipt.selected->outputs[file.output].bytes == file.bytes;
                                }), "remote handler descriptor must identify an actual selected source output");
                            NetworkClient(file.owner, 30000).renew_result(file.incarnation, file.key, 30000);
                            const auto path = directory.path/(name + "-" + std::to_string(i) + ".parquet");
                            NetworkClient(file.owner, 30000).download(file.key, file.bytes, path);
                            const auto fingerprint = fingerprint_local_file(path);
                            check(fingerprint.bytes == file.bytes && fingerprint.sha256 == file.sha256,
                                "remote result download must preserve actual selected bytes and SHA");
                            if (!paths.empty()) paths += ',';
                            paths += sql_string(path.string());
                        }
                        actual = "SELECT * FROM read_parquet([" + paths + "])";
                    } else {
                        check(delivered.remote_files.empty() && !delivered.artifact.empty(), "local Result Stage must not acquire remote leases");
                        actual = "SELECT * FROM read_parquet(" + sql_string(delivered.artifact.string()) + ")";
                    }
                    const auto expected = "SELECT key,count(value),count(*) FROM " + source + " GROUP BY key";
                    check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
                        "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows == 0,
                        "Result Stage handler changed complete NULL/duplicate result bag");
                    std::set<std::pair<std::string, std::string>> owners;
                    for (const auto &file : delivered.remote_files) owners.emplace(file.owner.str(), file.incarnation);
                    for (const auto &owner : owners)
                        check(NetworkClient(Endpoint::parse(owner.first), 30000).release_results(owner.second, coordinator.query_id()),
                            "external Result consumer must release its actual Worker query leases");
                    leases.released = true;
                }
            }
            result_stage = {};
            planning_heap->collect();
            check(live.runtime.expired(), "last external Result owner release must free the real Session/PP Runtime while sealed EP survives");
            live.observed->jobs.clear();
        }
        // New factory path, separate from every original sealed-artifact and
        // explicit local/remote/cancellation Stage assertion above.
        {
            std::shared_ptr<const ResultActionFactory> factory;
            auto live = compile(fixed, Case{}, planning_heap->dispatcher(), false, nullptr, &factory);
            check(factory && !live.runtime.expired(), "external Result factory roots its actual Session/PP");
            for (size_t action_index = 0; action_index < 2; ++action_index) {
                test::RegisteredCoordinator coordinator(directory.path/("result-factory-"+std::to_string(action_index)),
                    {first.endpoint(), second.endpoint()});
                auto query = live.execution.query;
                auto definition = std::move(query).bind_execution(coordinator.query_id());
                auto action = factory->create();
                auto delivered = action->execute(coordinator, std::move(definition), QueryResultDelivery::LocalFile);
                const auto actual = "SELECT * FROM read_parquet("+sql_string(delivered.artifact.string())+")";
                const auto expected = "SELECT key,count(value),count(*) FROM "+source+" GROUP BY key";
                check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
                    "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows == 0,
                    "fresh factory action preserves the independent complete NULL/duplicate result bag");
            }
            check(live.observed->controllers.size() == 2 &&
                !live.observed->controllers[0].owner_before(live.observed->controllers[1]) &&
                !live.observed->controllers[1].owner_before(live.observed->controllers[0]),
                "fresh per-action observers receive the same explicit controller ownership");
            factory.reset(); planning_heap->collect();
            check(live.runtime.expired(), "last Result factory/action release frees Runtime while the sealed artifact survives");
            live.observed->jobs.clear();
        }
        return;
    }
    size_t selected_total=0;
    for(size_t iteration=0;iteration<plans.size()+1;++iteration) {
        const auto &built=plans[iteration%plans.size()];const auto &scenario=built.scenario;
        NetworkOptions options;options.aqe_enabled=scenario.network_enabled;options.aqe_rules.coalesce=scenario.network_coalesce;
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()},options);
        const auto views_before=built.observed->views;
        const auto result = [&] {
            if (iteration != 0) return coordinator.execute(built.execution.query);
            auto owner = planning_heap->dispatcher();
            auto query = built.execution.query;
            auto definition = std::move(query).bind_execution(coordinator.query_id());
            owner.invoke([&](e::PlanningOwnerAccess &) {
                rejects([&] { (void)execute_native_result_handler(coordinator, definition, QueryResultDelivery::LocalFile, owner); });
            });
            auto actual = execute_native_result_handler(coordinator, std::move(definition), QueryResultDelivery::LocalFile, owner);
            const auto &delivered = actual.get<NativeResultHandlerValue>().result();
            check(delivered.remote_files.empty() && !delivered.artifact.empty() && delivered.sha256.size() == 64,
                "actual native resultHandler lost its original local result delivery");
            planning_heap->collect();
            check(actual.get<NativeResultHandlerValue>().result().artifact == delivered.artifact,
                "native handler value must survive graph collection without retaining a planning facade");
            return delivered.artifact;
        }();
        const auto expected=scenario.explicit_number?"SELECT key,value FROM "+source:
            "SELECT key,count(value),count(*) FROM "+source+" GROUP BY key";
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
        check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
            "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows==0,"native AQE changed complete NULL/duplicate result bag");
        const bool optimized=scenario.sql_enabled && scenario.sql_coalesce && scenario.network_enabled &&
            scenario.network_coalesce && scenario.final_stage && !scenario.explicit_number;
        size_t maps=0,reducers=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            if(attempt.identity.stage_id==built.execution.query.result_stage)++reducers;else ++maps;
        }
        check(maps==3 && reducers==(optimized?1U:4U),"native AQE on/off did not retain expected actual selected domain");
        source_job_completed(*built.observed,coordinator.attempts(),reducers);
        selected_total+=maps+reducers;
        if(optimized)check(built.observed->views>views_before,"native coalescing skipped actual concrete-stage MapStats consumer");
        check(built.observed->closed==built.observed->created,"query left an observer open after outputs release");
        const auto original=std::find_if(built.execution.query.stages.begin(),built.execution.query.stages.end(),
            [&](const auto &stage){return stage.id==built.execution.query.result_stage;});
        check(original!=built.execution.query.stages.end() && original->tasks.size()==4,
            "AQE mutated replayable original compiled artifact");
        std::cout<<"NATIVE_AQE sql="<<scenario.sql_enabled<<" rule="<<scenario.sql_coalesce<<" network="<<scenario.network_enabled
            <<" network_rule="<<scenario.network_coalesce<<" final_stage="<<scenario.final_stage<<" explicit="<<scenario.explicit_number<<" selected="<<maps<<'+'<<reducers<<'\n';
    }
    for(auto &built:plans) {
        std::vector<std::weak_ptr<const scheduler::ActiveJob>> released;
        for(const auto &job:built.observed->jobs)released.push_back(job);
        built.observed->jobs.clear();
        for(const auto &job:released)check(job.expired(),"source Job remained in a cycle after external test roots released");
    }
    check(selected_total==54,"native AQE 8 cases plus replay changed 54 selected Attempts");
    const auto observed=plans.front().observed;
    check(observed->created==2 && observed->definitions.size()==2 && !observed->consumed.empty(),
        "replayed artifact did not create independent per-execution observers");
    check(observed->definitions[0]->query()!=observed->definitions[1]->query(),"query replay reused execution identity");
    const auto selected_source=observed->consumed.front().source;
    const auto port=observed->consumed.front().port;
    const auto replay=std::find_if(observed->consumed.begin(),observed->consumed.end(),
        [&](const auto &view){return view.source->statistics.query_id!=selected_source->statistics.query_id;});
    check(replay!=observed->consumed.end() && replay->bucket_bytes!=observed->consumed.front().bucket_bytes,
        "query replay shared mutable Shuffle runtime/cells");
    // Metadata-only boundary probes use an actual completed selected snapshot
    // captured above. No fabricated PP or synthetic positive completion source.
    auto factory=plans.front().execution.query.adaptive->materialization_observer;
    rejects([&] { (void)factory({}, {}); });
    auto host=factory(observed->definitions.front(), {});
    host->completed(selected_source->statistics.stage_id,selected_source);
    host->completed(selected_source->statistics.stage_id,selected_source); // duplicate is idempotent
    const auto duplicate=host->shuffle_statistics(selected_source,port);
    check(duplicate && *duplicate->bucket_bytes==*observed->consumed.front().bucket_bytes,"duplicate changed concrete-stage MapStats");
    auto foreign=std::make_shared<Materialization>(*selected_source);foreign->statistics.query_id+="-foreign";
    rejects([&]{host->shuffle_statistics(foreign,port);});
    auto stale=std::make_shared<Materialization>(*selected_source);stale->generation=selected_source->generation-1;
    rejects([&]{host->shuffle_statistics(stale,port);});
    host->invalidated(selected_source->statistics.selected.front(),"selected producer invalidated");
    rejects([&]{host->shuffle_statistics(selected_source,port);});
    host->close({});host.reset();
    auto pending=factory(observed->definitions.front(), {});
    planning_heap->collect(); // The pending source Outcome is retained by the real producer guard.
    pending->close(std::make_exception_ptr(std::runtime_error("query cancelled before Shuffle completion")));
    rejects([&]{pending->completed(selected_source->statistics.stage_id,selected_source);});
    rejects([&]{pending->shuffle_statistics(selected_source,port);});
    pending.reset();
    auto cancelled_pending = factory(observed->definitions.front(), {});
    const auto cancelled_error = std::make_exception_ptr(Cancelled());
    cancelled_pending->close(cancelled_error); // Direct call proves settlement does not hide a capture failure.
    cancelled_pending->close(cancelled_error);
    rejects([&] { cancelled_pending->completed(selected_source->statistics.stage_id, selected_source); });
    cancelled_pending.reset();
    auto survivor = factory(observed->definitions.front(), {});
    // Factory and each observer retain the same actual managed Exchange independently.
    std::vector<std::weak_ptr<NativePlanningRuntime>> runtimes;
    for(const auto &plan:plans)runtimes.push_back(plan.runtime);
    plans.clear();
    observed->definitions.clear(); // Release independent native snapshots before checking final graph ownership.
    // The first artifact's copied factory still retains its actual PP here;
    // all other artifacts must release their retained metadata/runtime roots.
    planning_heap->collect();
    for(size_t i=1;i<runtimes.size();++i)check(runtimes[i].expired(),"released native artifact leaked PP/runtime/input");
    factory={};
    planning_heap->collect();
    check(runtimes.front().expired(),"observer unexpectedly retained the released compilation Runtime");
    survivor->completed(selected_source->statistics.stage_id,selected_source);
    const auto survived=survivor->shuffle_statistics(selected_source,port);
    check(survived && *survived->bucket_bytes==*observed->consumed.front().bucket_bytes,
        "observer lost its actual Exchange after all factories were released");
    survivor->close({});
    // Live opaque observer state prevents explicit host shutdown, including
    // after all factories have gone away. Rejection leaves its owner usable.
    planning_owner = {};
    rejects([&] { planning_heap->close(); });
    survivor->close({});
    // Drop the application-equivalent heap facade first. The observer's native
    // dispatcher lease keeps Control alive until producer settlement and root release.
    planning_heap.reset();
    survivor->close({});
    survivor.reset();
    check(runtimes.front().expired(),
        "last native observer release retained the compilation Runtime");
}
// Two independent lifecycle executions. Neither contributes to the original
// eight-case/replay selected count or changes the selected-block-loss fixture.
class LifecycleListener final : public scheduler::JobListener {
public:
    std::function<void(int32_t,const std::any &)> success;
    std::function<void(std::exception_ptr)> failed;
    void task_succeeded(int32_t index,const std::any &value) override { success(index,value); }
    void job_failed(std::exception_ptr error) override { failed(error); }
};
void lifecycle_network(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"lifecycle-oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"lifecycle-worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"lifecycle-worker-b");second.start();
    {
        auto built=compile(fixed,{});
        auto attachment=std::make_shared<NativeJobCompilation>(*built.execution.query.native_job);
        const auto original_factory=attachment->make_listener;
        const auto expected_error=std::make_exception_ptr(std::runtime_error("native lifecycle listener failure"));
        std::exception_ptr observed_action,observed_failure;
        size_t callbacks=0;
        std::weak_ptr<const scheduler::ActiveJob> released;
        {
            test::RegisteredCoordinator coordinator(directory.path/"lifecycle-publication",{first.endpoint(),second.endpoint()});
            attachment->make_listener=[&] {
                auto listener=std::make_shared<LifecycleListener>();
                auto original=original_factory();
                listener->success=[&,original](int32_t index,const std::any &value) {
                    original->task_succeeded(index,value);
                    check(!coordinator.request_cancel(),"publication listener cancellation revoked committed outcome");
                    ++callbacks;
                    std::rethrow_exception(expected_error);
                };
                listener->failed=[&](std::exception_ptr error) { observed_failure=error; };
                return listener;
            };
            attachment->action_failed=[&](std::exception_ptr error) { observed_action=error; };
            built.execution.query.native_job=attachment;
            const auto result=coordinator.execute(built.execution.query);
            source_job_completed(*built.observed,coordinator.attempts(),1);
            check(callbacks==1 && observed_action==expected_error && observed_failure==expected_error,
                "listener/action failure lost exact exception after successful publication");
            const auto expected="SELECT key,count(value),count(*) FROM "+source+" GROUP BY key";
            const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
            check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
                "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows==0,
                "listener failure or late cancellation changed published complete result bag");
            released=built.observed->jobs.front();
        }
        built.observed->jobs.clear();
        check(released.expired(),"publication listener retained source Job after execution owner and test roots released");
    }
    {
        auto built=compile(fixed,{});
        auto attachment=std::make_shared<NativeJobCompilation>(*built.execution.query.native_job);
        const auto original_registered=attachment->registered;
        std::mutex cancel_mutex;
        std::condition_variable cancel_changed;
        bool registered=false,cancel_stop=false;
        std::atomic<bool> registration_seen{false};
        std::exception_ptr observed_failure;
        size_t failures=0;
        bool cleanup_observed=false;
        std::weak_ptr<const scheduler::ActiveJob> released;
        SchedulingHooks hooks;
        // Never block a control turn or a dispatch permit. After registration,
        // decline result reservations until the real cancellation is consumed.
        hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &task) {
            return task.stage_id!=built.execution.query.result_stage || !registration_seen.load();
        };
        {
            test::RegisteredCoordinator coordinator(directory.path/"lifecycle-cancel",{first.endpoint(),second.endpoint()},{},hooks);
            attachment->registered=[&](const auto &job) {
                original_registered(job);
                registration_seen.store(true);
                { std::lock_guard<std::mutex> lock(cancel_mutex);registered=true; }
                cancel_changed.notify_all();
            };
            attachment->make_listener=[&] {
                auto listener=std::make_shared<LifecycleListener>();
                listener->success=[](int32_t,const std::any &) { throw std::runtime_error("cancelled native Job published a result"); };
                listener->failed=[&](std::exception_ptr error) {
                    observed_failure=error;++failures;
                    const auto &job=built.observed->jobs.front();
                    const auto stage=std::dynamic_pointer_cast<scheduler::ResultStage>(job->final_stage);
                    check(stage && !stage->active_job() && stage->job_ids.empty(),"cancellation failure callback preceded source cleanup");
                    for(const auto &parent:stage->parents)check(parent->job_ids.empty(),"cancellation retained source parent membership");
                    cleanup_observed=true;
                };
                return listener;
            };
            built.execution.query.native_job=attachment;
            auto cancellation=std::async(std::launch::async,[&] {
                std::unique_lock<std::mutex> lock(cancel_mutex);
                cancel_changed.wait(lock,[&]{return registered || cancel_stop;});
                if(!registered)return false;
                lock.unlock();
                return coordinator.request_cancel();
            });
            // Destroyed before the async future: an early execute failure wakes
            // the cancellation waiter, then the future joins on every exit.
            struct StopCancellation {
                std::mutex &mutex;
                std::condition_variable &changed;
                bool &stop;
                ~StopCancellation() {
                    {std::lock_guard<std::mutex> lock(mutex);stop=true;}
                    changed.notify_all();
                }
            } stop{cancel_mutex,cancel_changed,cancel_stop};
            bool cancelled=false;
            std::exception_ptr execution_failure;
            try { coordinator.execute(built.execution.query); }
            catch(const Cancelled &) { cancelled=true;execution_failure=std::current_exception(); }
            // Even an unexpected successful execution must release the waiter.
            {std::lock_guard<std::mutex> lock(cancel_mutex);cancel_stop=true;}
            cancel_changed.notify_all();
            check(cancellation.get() && cancelled && execution_failure && failures==1 && cleanup_observed &&
                observed_failure && observed_failure==built.observed->close_error,
                "registered cancellation did not cross actual Cancelled/detach/source failure boundary");
            try { std::rethrow_exception(observed_failure); }
            catch(const Cancelled &) {} // Preserve the real execution error type.
            const auto &job=built.observed->jobs.front();
            check(job->num_finished==0 && job->finished==std::vector<bool>(job->num_partitions,false) &&
                built.observed->job_receipts.front().empty(),"registered cancellation synthesized source success");
            released=job;
        }
        built.observed->jobs.clear();
        check(released.expired(),"cancelled source Job retained after execution owner and test roots released");
    }
    std::cout<<"NATIVE_JOB_LIFECYCLE independent_executions=2 publication_listener_failure=1 registered_cancel=1\n";
}


void wait_context_diagnostics(const std::filesystem::path &root) {
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
    while (true) {
        std::ifstream input(root/"logs"/"worker.log");
        const std::string text((std::istreambuf_iterator<char>(input)),std::istreambuf_iterator<char>());
        if (text.find("task_context_listeners")!=std::string::npos &&
            text.find("native-context-failure-attachment")!=std::string::npos &&
            text.find("native-context-completion-attachment")!=std::string::npos) return;
        check(std::chrono::steady_clock::now()<deadline,"real Worker lost complete local listener diagnostics");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}

// Independent execution: cancellation starts only after the real final Task
// has produced an engine batch, not merely after source Job registration.
void running_exchange_preparation_cancellation(const Directory &directory) {
    const auto fixed=discover_parquet_table({directory.path/"a.parquet",directory.path/"b.parquet",directory.path/"a.parquet"});
    auto built=compile(fixed,{});
    const auto first_root=directory.path/"prefix-cancel-worker-a",second_root=directory.path/"prefix-cancel-worker-b";
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",first_root);first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",second_root);second.start();
    test::RegisteredWorkers cluster({first.endpoint(),second.endpoint()});
    auto domain=std::make_shared<SqlExecutionDomain>();
    NetworkOptions options;options.aqe_enabled=false;
    test::MetadataCoordinator coordinator(directory.path/"prefix-running-cancel",options,cluster.scheduling(),cluster.scheduler(),domain,true);
    struct Close {NetworkCoordinator &coordinator;~Close(){coordinator.finish_shared_execution();}} close{coordinator};
    auto native=std::make_shared<NativeJobCompilation>(*built.execution.query.native_job);
    const auto producer=built.execution.query.stages.front().id;
    const auto result_stage=built.execution.query.result_stage;
    native->action=NativeJobCompilation::Action::ExchangePreparation;native->preparation_stages={producer};
    native->make_result_observer={};built.execution.query.native_job=std::move(native);built.execution.query.adaptive.reset();
    const TaskIdentity target{coordinator.query_id(),producer,0,0};
    const auto gate=std::make_shared<test::native_job_cancel::BatchGate>(target,false,false);
    test::native_job_cancel::GateScope scope(gate);
    auto execution=std::async(std::launch::async,[&] {
        auto context=util::ThreadContext::bind_root();
        try {coordinator.execute_exchanges(std::move(built.execution.query).bind_execution(coordinator.query_id()));return false;}
        catch(const Cancelled &) {return true;}
    });
    struct Release {std::shared_ptr<test::native_job_cancel::BatchGate> gate;~Release(){gate->release();}} release{gate};
    gate->wait();
    size_t running=0;
    for(const auto *worker:{&first,&second}) {
        try {
            const auto status=NetworkClient(worker->endpoint(),1000).status(worker->incarnation(),target);
            running+=status.state=="running" && !status.result && !status.failure;
        } catch(const NetworkError &) {}
    }
    check(running==1,"gated prefix output has no unique running Worker Attempt");
    check(coordinator.request_cancel(),"running Exchange preparation did not accept cancellation");
    gate->release();
    check(execution.get() && !gate->timed_out(),"running Exchange preparation replaced actual cancellation with success/failure");
    for(const auto &attempt:coordinator.attempts())
        check(attempt.identity.stage_id!=result_stage && (attempt.identity==target ? attempt.state!="selected" : true),
            "cancelled Exchange preparation submitted Result or accepted unfinished outputs");
    coordinator.finish_shared_execution();
    const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
    for(const auto *worker:{&first,&second}) {
        NetworkClient client(worker->endpoint(),1000);
        while(client.capacity(worker->incarnation()).running) {
            check(std::chrono::steady_clock::now()<deadline,"cancelled preparation did not drain its Worker slots");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    }
}
void running_job_cancellation(const Directory &directory) {
    const auto fixed=discover_parquet_table({directory.path/"a.parquet",directory.path/"b.parquet",directory.path/"a.parquet"});
    auto built=compile(fixed,{});
    const auto first_root=directory.path/"running-cancel-worker-a",second_root=directory.path/"running-cancel-worker-b";
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",first_root);first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",second_root);second.start();
    auto attachment=std::make_shared<NativeJobCompilation>(*built.execution.query.native_job);
    size_t failures=0;std::exception_ptr observed_failure;bool detached_source=false;
    attachment->make_listener=[&] {
        auto listener=std::make_shared<LifecycleListener>();
        listener->success=[](int32_t,const std::any &) { throw std::runtime_error("running-cancel Job published source success"); };
        listener->failed=[&](std::exception_ptr error) {
            ++failures;observed_failure=error;
            const auto &job=built.observed->jobs.front();
            const auto stage=std::dynamic_pointer_cast<scheduler::ResultStage>(job->final_stage);
            check(stage && !stage->active_job() && stage->job_ids.empty(),"running-cancel listener preceded source Job unlink");
            for(const auto &parent:stage->parents)check(parent->job_ids.empty(),"running-cancel retained parent membership");
            detached_source=true;
        };
        return listener;
    };
    built.execution.query.native_job=attachment;
    std::weak_ptr<const scheduler::ActiveJob> released;
    {
        test::RegisteredCoordinator coordinator(directory.path/"running-cancel-job",{first.endpoint(),second.endpoint()});
        const TaskIdentity target{coordinator.query_id(),built.execution.query.result_stage,0,0};
        const auto gate=std::make_shared<test::native_job_cancel::BatchGate>(target,true);
        test::native_job_cancel::GateScope scope(gate);
        auto execution=std::async(std::launch::async,[&] {
            auto context=util::ThreadContext::bind_root();
            try { coordinator.execute(built.execution.query);return false; }
            catch(const Cancelled &) { return true; }
        });
        // Always release before joining the execution on exceptional paths.
        struct Release {std::shared_ptr<test::native_job_cancel::BatchGate> gate;~Release(){gate->release();}} release{gate};
        gate->wait();
        const WorkerServer *owner=nullptr;
        for(const auto *worker:{&first,&second}) {
            try {
                const auto status=NetworkClient(worker->endpoint(),1000).status(worker->incarnation(),target);
                if(status.state=="running") {
                    check(!owner && !status.result && !status.failure && status.executions==1,
                        "running gate has ambiguous owner or published a result");owner=worker;
                }
            } catch(const NetworkError &) {} // The other Worker does not own this exact Attempt.
        }
        check(owner,"real running final Attempt has no unique actual Worker owner");
        check(NetworkClient(owner->endpoint(),1000).capacity(owner->incarnation()).running==1,
            "running Task released its Worker slot before output-stream unwind");
        check(coordinator.request_cancel(),"running cancellation lost to result publication");
        const auto active=NetworkClient(owner->endpoint(),1000).status(owner->incarnation(),target);
        check(active.state=="running" && !active.result &&
            NetworkClient(owner->endpoint(),1000).capacity(owner->incarnation()).running==1,
            "cancel released gated execution or exposed candidate output");
        gate->release();
        check(execution.get() && !gate->timed_out() && failures==1 && detached_source &&
            observed_failure && observed_failure==built.observed->close_error,
            "running cancellation did not reach original failure/detach boundary");
        const auto &job=built.observed->jobs.front();released=job;
        check(job->num_finished==0 && job->finished==std::vector<bool>(job->num_partitions,false) &&
            built.observed->job_receipts.front().empty(),"running cancellation synthesized source finished outputs");
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        for(const auto *worker:{&first,&second}) {
            NetworkClient client(worker->endpoint(),1000);
            while(client.capacity(worker->incarnation()).running || !client.close_query(worker->incarnation(),target.query_id)) {
                check(std::chrono::steady_clock::now()<deadline,"running-cancel Worker execution did not drain");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
        check(gate->callbacks_finished(true),"cancelled native Context callbacks or lifetime did not finish");
        wait_context_diagnostics(owner==&first?first_root:second_root);
    }
    built.observed->jobs.clear();
    check(released.expired(),"running-cancel Job retained after original owners and test roots released");
    std::cout<<"NATIVE_JOB_RUNNING_CANCEL independent_executions=1 real_batch=1 worker_running=1 source_unlinked=1 drained=1\n";
}

// Same real final fragment, independently prove normal completion and the
// completion-failure fence before Worker artifact publication.
void native_task_context_lifecycle(const Directory &directory) {
    for (const bool listener_failure : {false,true}) {
        const auto fixed=discover_parquet_table({directory.path/"a.parquet",directory.path/"b.parquet",directory.path/"a.parquet"});
        auto built=compile(fixed,{});
        const auto suffix=listener_failure?"listener-failure":"listener-success";
        auto worker=std::make_unique<WorkerServer>(Endpoint{"127.0.0.1",0},"127.0.0.1",directory.path/(std::string("context-worker-")+suffix));
        worker->start();
        auto coordinator=std::make_unique<test::RegisteredCoordinator>(
            directory.path/(std::string("context-job-")+suffix),std::vector<Endpoint>{worker->endpoint()});
        const TaskIdentity target{coordinator->query_id(),built.execution.query.result_stage,0,0};
        const auto gate=std::make_shared<test::native_job_cancel::BatchGate>(target,listener_failure);
        test::native_job_cancel::GateScope scope(gate);
        auto execution=std::async(std::launch::async,[&] {
            auto thread_context=util::ThreadContext::bind_root();
            try {coordinator->execute(built.execution.query);return true;}
            catch(const std::exception &error) {
                if(!listener_failure)throw;
                check(std::string(error.what()).find("native-context-completion-attachment")!=std::string::npos,
                    "native completion test caught an unrelated failure");
                return false;
            }
        });
        struct Release {std::shared_ptr<test::native_job_cancel::BatchGate> gate;~Release(){gate->release();}} release{gate};
        gate->wait();
        check(!built.observed->jobs.empty() && built.observed->jobs.front()->num_partitions==1,
            "native Context fixture requires the actual source final domain to have one Task");
        auto escaped=listener_failure?std::shared_ptr<TaskContext>{}:gate->retain_context();
        if (!listener_failure)check(bool(escaped),"real Worker Context could not be retained");
        gate->release();
        check(execution.get()!=listener_failure,"native completion failure did not fail actual execution");
        NetworkClient client(worker->endpoint(),1000);
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(10);
        while(client.capacity(worker->incarnation()).running || !client.close_query(worker->incarnation(),target.query_id)) {
            check(std::chrono::steady_clock::now()<deadline,"native Context execution did not drain");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        if (listener_failure) {
            wait_context_diagnostics(directory.path/(std::string("context-worker-")+suffix));
            check(!built.observed->jobs.empty() && built.observed->jobs.front()->num_finished==0 &&
                !built.observed->job_receipts.empty() && built.observed->job_receipts.front().empty(),
                "completion-failed final Task produced a selected source receipt");
        } else {
            std::ifstream input(directory.path/(std::string("context-worker-")+suffix)/"logs"/"worker.log");
            const std::string text((std::istreambuf_iterator<char>(input)),std::istreambuf_iterator<char>());
            check(text.find("task_context_listeners")==std::string::npos,
                "successful native body emitted a Context error diagnostic");
            coordinator.reset();
            worker.reset();
            const auto *identity=escaped->native_execution_identity();
            check(identity && identity->query_id==target.query_id && identity->stage_id==target.stage_id &&
                identity->task_id==target.task_id && identity->attempt_id==target.attempt_id,
                "escaped native Context lost original identity after Worker destruction");
            // Successful terminal work need not be cancelled during shutdown.
            // Its retained token must remain safe after the entire host exits.
            bool cancelled=false;
            try {escaped->kill_task_if_interrupted();}
            catch(const Cancelled &) {cancelled=true;}
            check(escaped->is_interrupted()==cancelled,
                "escaped native Context no longer observes its original cancellation token");
            escaped.reset();
        }
        check(gate->callbacks_finished(listener_failure),"native completion/failure callback or Context lifetime mismatch");
    }
    std::cout<<"NATIVE_TASK_CONTEXT independent_executions=2 success=1 completion_failure=1\n";
}

}
namespace {
void run_shared_source_cases() {
    std::map<std::string,test::SharedWorkerCase> cases;
#define LEMO_IT_SHARED_CASE(family, binary, host_mode, name, selector) \
    if(std::string(#family)=="aqe_source")cases.emplace(#name,[](test::SharedWorkerFixture &fixture,const fs::path &root) { \
        Directory work(root); \
        const auto a=fixture.inputs/"a.parquet",b=fixture.inputs/"b.parquet"; \
        const auto fixed=discover_parquet_table({a,b,a}); \
        const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])"; \
        e::PlanningHeapHost heap; \
        rejects([&] { make_native_shuffle_query_stage_observer({},heap.dispatcher(),nullptr); }); \
        const std::string mode(selector); \
        if(mode!="--source-drivers" && mode!="--extended-source-chains")throw std::invalid_argument("unknown shared AQE case"); \
        run_source_cases(work,fixed,source,fixture.oracle(),fixture.endpoints(),heap, \
            mode=="--source-drivers"?AqeFixturePart::SourceDrivers:AqeFixturePart::ExtendedSourceChains); \
        heap.collect();heap.close(); \
    });
#include "../../../../tests/support/it_shared_cases.def"
#undef LEMO_IT_SHARED_CASE
    test::serve_shared_worker_cases([](test::SharedWorkerFixture &fixture) {
        Directory inputs(fixture.inputs); write_aqe_sources(inputs,fixture.oracle());
    }, cases);
}
} // namespace

namespace {
void run_selected_aqe(Directory &directory,int argc,char **argv) {
        if(argc==2 && std::string(argv[1]).rfind("--read-occurrences",0)==0) {
            const std::map<std::string,int> modes{{"--read-occurrences",0},{"--read-occurrences-loss",1},
                {"--read-occurrences-coalesce-off",2},{"--read-occurrences-missing-proof",3},
                {"--read-occurrences-repartition",4},{"--read-occurrences-repartition-loss",5},
                {"--read-occurrences-repartition-coalesce-off",6},{"--read-occurrences-repartition-reuse-off",7},
                {"--read-occurrences-preparation-profile-off",8},{"--read-occurrences-preparation-conf-off",9},
                {"--read-occurrences-preparation-extension",10},{"--read-occurrences-preparation-post-planner",11},
                {"--read-occurrences-preparation-conf-on",12}};
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::All,false,AqeFixturePart::ReadOccurrences,modes.at(argv[1]));
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--rebalance-rectangles") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::All,true);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--skew-merge-join") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::SkewMerge);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--skew-outer-join") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::SkewOuter);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--dynamic-right-join") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::DynamicRight);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--dynamic-inner-join") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::DynamicInner);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--skew-build-profile") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::SkewBuildProfile);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--skew-build-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::SkewBuildCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--skew-direction-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::SkewDirectionCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--skew-side-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::SkewSideCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--skew-join-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::SkewCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--projected-skew-join") {
            run(directory,true,false,false,BroadcastReplanSelection::All,ShuffleReplanSelection::ProjectedSkew);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--projected-broadcast-probe") {
            run(directory,true,false,false,BroadcastReplanSelection::ProjectedProbe);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-demotion") {
            run(directory,true,false,false,BroadcastReplanSelection::Demotion);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-probe-first") {
            run(directory,true,false,false,BroadcastReplanSelection::ProbeFirst);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-block-layout-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::BlockLayoutCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-concentration-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::ConcentrationCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-multiplicity-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::MultiplicityCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-scale-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::ScaleCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-matched-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::MatchedCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-admission-cost") {
            run(directory,true,false,false,BroadcastReplanSelection::AdmissionCost);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-natural") {
            run(directory,true,false,false,BroadcastReplanSelection::Natural);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-build-first") {
            run(directory,true,false,false,BroadcastReplanSelection::BuildFirst);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-cancel-build") {
            run(directory,true,false,false,BroadcastReplanSelection::CancelBuild);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-probe-loss") {
            run(directory,true,false,false,BroadcastReplanSelection::ProbeLoss);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--broadcast-reject-build") {
            run(directory,true,false,false,BroadcastReplanSelection::RejectBuild);
            directory.success=true;return;
        }
        if(argc==2 && std::string(argv[1])=="--source-shared-graph-loss") {
            run(directory,true,true,true);directory.success=true;return;
        }
        if(argc==2 && (std::string(argv[1])=="--source-graph" || std::string(argv[1])=="--source-graph-loss")) {
            run(directory,true,std::string(argv[1])=="--source-graph-loss");
            if(std::string(argv[1])=="--source-graph")running_exchange_preparation_cancellation(directory);
            directory.success=true;std::cout<<"Native source graph replan passed\n";return;
        }
        const std::string mode = argc == 2 ? argv[1] : "";
        if (argc == 1) {
            run(directory);
        } else if (mode == "--source-shuffle-recovery") {
            prepare_aqe_sources(directory);
            source_shuffle_recovery(directory, SourceRecoveryPart::Initial);
        } else if (mode == "--intermediate-shuffle-recovery") {
            prepare_aqe_sources(directory);
            source_shuffle_recovery(directory, SourceRecoveryPart::Intermediate);
        } else if (mode == "--nested-shuffle-recovery") {
            prepare_aqe_sources(directory);
            source_shuffle_recovery(directory, SourceRecoveryPart::Nested);
        } else if (mode == "--source-drivers") {
            run(directory, false, false, false, BroadcastReplanSelection::All,
                ShuffleReplanSelection::All, false, AqeFixturePart::SourceDrivers);
        } else if (mode == "--extended-source-chains") {
            run(directory, false, false, false, BroadcastReplanSelection::All,
                ShuffleReplanSelection::All, false, AqeFixturePart::ExtendedSourceChains);
        } else if (mode == "--result-actions") {
            run(directory, false, false, false, BroadcastReplanSelection::All,
                ShuffleReplanSelection::All, false, AqeFixturePart::ResultActions);
        } else if (mode == "--generation-recovery") {
            prepare_aqe_sources(directory);
            generation_recovery(directory);
        } else if (mode == "--final-result-recovery") {
            prepare_aqe_sources(directory);
            final_result_recovery(directory);
            final_result_recovery(directory, QueryResultDelivery::RemotePartitions);
        } else if (mode == "--lifecycle") {
            prepare_aqe_sources(directory);
            lifecycle_network(directory);
            running_job_cancellation(directory);
            running_exchange_preparation_cancellation(directory);
            native_task_context_lifecycle(directory);
        } else {
            throw std::invalid_argument("unknown native AQE fixture mode");
        }
        directory.success=true;
        std::cout<<"Native AQE qualified read-domain on/off/explicit-origin and artifact replay passed\n";return;
}
void run_shared_aqe_private_cases() {
    std::map<std::string,test::SharedWorkerCase> cases;
#define LEMO_IT_SHARED_CASE(family, binary, host_mode, name, selector) \
    if(std::string(#family)=="aqe_private")cases.emplace(#name,[](test::SharedWorkerFixture &fixture,const fs::path &root) { \
        Directory work(root); \
        for(const auto *file:{"a.parquet","b.parquet"})fs::copy_file(fixture.inputs/file,root/file); \
        work.prepared_sources=true; \
        std::string executable="shared-aqe",mode(selector); \
        char *arguments[]={executable.data(),mode.data()}; \
        run_selected_aqe(work,mode.empty()?1:2,arguments); \
    });
#include "../../../../tests/support/it_shared_cases.def"
#undef LEMO_IT_SHARED_CASE
    test::serve_shared_worker_cases([](test::SharedWorkerFixture &fixture) {
        Directory inputs(fixture.inputs);write_aqe_sources(inputs,fixture.oracle());
        fixture.release_preparation_oracle();
    },cases,false);
}
} // namespace

int main(int argc,char **argv) {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto root=util::ThreadContext::bind_root();
        if (argc == 2 && std::string(argv[1]) == "--shared-source-cases") {
            run_shared_source_cases(); return 0;
        }
        if (argc == 4) {
            const std::string mode = argv[1];
            if (mode == "--pg-shared-graph-recovery" || mode == "--pg-shared-graph-rejection" ||
                    mode == "--pg-shared-graph-install-abort" || mode == "--pg-shared-graph-install-cancel" ||
                    mode == "--pg-shared-graph-source-adoption-failure" ||
                    mode == "--pg-shared-graph-post-install-cancel" || mode == "--pg-shared-graph-result-retention" ||
                    mode == "--pg-shared-graph-result-read-loss" || mode == "--pg-shared-graph-sibling-order" ||
                    mode == "--pg-direct-join-aqe" || mode == "--pg-dual-join-loss-first" || mode == "--pg-dual-join-loss-second" || mode == "--pg-reused-join-loss") {
                const auto scenario = mode == "--pg-reused-join-loss" ? lemo::test::PgAqeScenario::ReusedJoinLoss :
                    mode == "--pg-dual-join-loss-first" ? lemo::test::PgAqeScenario::DualJoinLossFirst :
                    mode == "--pg-dual-join-loss-second" ? lemo::test::PgAqeScenario::DualJoinLossSecond :
                    mode == "--pg-shared-graph-recovery" ? lemo::test::PgAqeScenario::ShuffleLoss :
                    mode == "--pg-shared-graph-rejection" ? lemo::test::PgAqeScenario::AdmissionRejection :
                    mode == "--pg-shared-graph-install-abort" ? lemo::test::PgAqeScenario::InstallAbort :
                    mode == "--pg-shared-graph-install-cancel" ? lemo::test::PgAqeScenario::InstallCancel :
                    mode == "--pg-shared-graph-source-adoption-failure" ? lemo::test::PgAqeScenario::SourceAdoptionFailure :
                    mode == "--pg-shared-graph-post-install-cancel" ? lemo::test::PgAqeScenario::PostInstallCancel :
                    mode == "--pg-shared-graph-result-retention" ? lemo::test::PgAqeScenario::ResultRetentionLoss :
                    mode == "--pg-shared-graph-result-read-loss" ? lemo::test::PgAqeScenario::ResultReadLoss :
                    mode == "--pg-shared-graph-sibling-order" ? lemo::test::PgAqeScenario::SiblingOrder :
                    lemo::test::PgAqeScenario::DirectJoin;
                lemo::test::run_pg_aqe_recovery_master(argv[2], lemo::Endpoint::parse(argv[3]), scenario);
                return 0;
            }
        }
        if(argc==2 && std::string(argv[1])=="--shared-aqe-private-cases") {
            run_shared_aqe_private_cases();return 0;
        }
        Directory directory;run_selected_aqe(directory,argc,argv);return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
