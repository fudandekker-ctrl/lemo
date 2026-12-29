#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/cli/native_source_aqe_observer.hpp"
#include "lemo/cli/native_adaptive_spark_plan.hpp"
#include "lemo/cli/native_aqe_shuffle_read.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/adaptive/adaptive_spark_plan_exec.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "../../../catalyst/tests/planner_conf_fixture.hpp"
#include "../../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../../tests/native_task_fragment_fixture.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/adaptive/native_planning.hpp"
#include "lemo/native_planning/rank.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/compilation/table_output.hpp"
#include "lemo/master/adaptive_plan_state.hpp"
#include "lemo/adaptive/stage_statistics.hpp"
#include <fstream>
#include <sstream>
#include "lemo/master/materialization.hpp"
#include "lemo/adaptive/validated_plan.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/worker/task_input.hpp"
#include "lemo/executor/executor.hpp"
#include <algorithm>
#include <array>
#include <filesystem>
#include <functional>
#include <future>
#include <iostream>
#include <unistd.h>

namespace {
using namespace lemo;
namespace fs = std::filesystem;
void require(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }

// Bind each computation independently; keep the original four-Stage 3/5-bucket
// work definition instead of letting the distributed compiler choose a topology.
ExecutionPlan native_fixture(const std::vector<fs::path> &left, const fs::path &right, uint32_t join_buckets = 3, uint32_t aggregate_buckets = 5) {
    require(!left.empty(),"native fixture requires left inputs");
    const LogicalSchema source_schema{{17,"k",{},true},{18,"v",{},true}};
    const LogicalSchema joined_schema{{101,"k",{},true},{102,"v",{},true}};
    const TableDefinition source(left,source_schema);
    auto scan_query=test::scan_query_fixture("native_scan",source);
    scan_query.native_blocks.front().output_schema=source_schema;
    PlanStage a;a.id=0;a.native_fragment=test::fixed_task_fragment(scan_query,{{"native_scan",source}});
    require(a.native_fragment->partitioning.scope==NativePartitionScope::RowLocal,"native scan lost RowLocal proof");
    a.exchanges={{20,0,ExchangeKind::Hash,join_buckets,17}};
    for(const auto &file:left) {
        PlanTask task;task.id=a.tasks.size();task.inputs={{"file://"+file.string(),{}}};
        task.input_ports={{a.native_fragment->sources.at(0).port,{0},PartitionReadKind::Source,0}};
        task.output_ports={{0,OutputLayout::Hash,join_buckets,0,17}};a.tasks.push_back(std::move(task));
    }
    auto b=a;b.id=1;b.exchanges={{21,0,ExchangeKind::Hash,join_buckets,17}};
    b.tasks.resize(1);b.tasks[0].inputs={{"file://"+right.string(),{}}};
    const TableCatalog join_sources{{"native_left",source},{"native_right",TableDefinition({right},source_schema)}};
    auto join_query=test::join_query_fixture(join_sources,"native_left","native_right");
    test::query_outputs(join_query,{{"k",test::query_column(join_query,1,"k")},{"v",test::query_column(join_query,1,"v")}});
    join_query.native_blocks.front().output_schema=joined_schema;
    PlanStage c;c.id=2;c.native_fragment=test::fixed_task_fragment(join_query,join_sources);
    require(c.native_fragment->partitioning.scope==NativePartitionScope::HashJoin &&
        c.native_fragment->partitioning.keys.size()==2,"native Join lacks HashJoin proof");
    c.exchanges={{22,0,ExchangeKind::Hash,aggregate_buckets,101}};
    for(uint32_t bucket=0;bucket<join_buckets;++bucket) {
        PlanTask task;task.id=bucket;
        for(const auto &input:c.native_fragment->sources) {
            require(input.identity=="native_left" || input.identity=="native_right","unknown native Join source");
            const auto &parent=input.identity=="native_left"?a:b;
            PlanInputPort port{input.port,{},PartitionReadKind::Shuffle,parent.id==0?20u:21u};
            for(const auto &producer:parent.tasks) {
                port.inputs.push_back(task.inputs.size());task.inputs.push_back({{},ProducerPartition{parent.id,producer.id,bucket,0}});
            }
            task.input_ports.push_back(std::move(port));
        }
        task.output_ports={{0,OutputLayout::Hash,aggregate_buckets,0,101}};c.tasks.push_back(std::move(task));
    }
    const TableDefinition joined(left,joined_schema);
    auto aggregate_query=test::scan_query_fixture("native_joined",joined);
    auto &block=aggregate_query.native_blocks.front();block.aggregation=true;
    const auto key=test::query_column(aggregate_query,1,"k");block.groups={key};
    const LogicalType decimal{LogicalTypeId::Decimal,38,0};
    block.aggregates={{"sum",decimal,{test::query_column(aggregate_query,1,"v")}}};
    BoundExpression checked{ExpressionKind::Cast,decimal,true};checked.children={test::aggregate_reference(decimal,1)};
    test::query_outputs(aggregate_query,{{"k",key},{"total",std::make_shared<const BoundExpression>(checked)}});
    block.output_schema={{101,"k",{},true},{201,"total",decimal,true}};
    PlanStage d;d.id=3;d.native_fragment=test::fixed_task_fragment(aggregate_query,{{"native_joined",joined}});
    require(d.native_fragment->partitioning.scope==NativePartitionScope::HashAggregate &&
        d.native_fragment->partitioning.keys.size()==1,"native SUM lacks HashAggregate proof");
    for(uint32_t bucket=0;bucket<aggregate_buckets;++bucket) {
        PlanTask task;task.id=bucket;
        PlanInputPort port{d.native_fragment->sources.at(0).port,{},PartitionReadKind::Shuffle,22};
        for(const auto &producer:c.tasks) {
            port.inputs.push_back(task.inputs.size());task.inputs.push_back({{},ProducerPartition{2,producer.id,bucket,0}});
        }
        task.input_ports={port};task.output_ports={{0,OutputLayout::Single,1,0,0}};d.tasks.push_back(std::move(task));
    }
    ExecutionPlan plan;plan.partition_count=1;plan.partition_rule=PartitionRule::DuckDBHash;
    plan.stages={a,b,c,d};plan.result_stage=3;plan.result_port=0;
    require(validate_plan(plan)==std::vector<uint32_t>({0,1,2,3}),"native fixture changed Stage order");
    return plan;
}
// Fixtures isolate submission/publication from planner/backend installation.
namespace source_stage_fixture {
namespace e = execution; namespace a = execution::adaptive; namespace c = catalyst;
template<class T, class... Args> auto make(Args &&...args) {
    auto access = e::CurrentAccess::get(); return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
class Session final : public e::QueryExecutionSession {
    using GCArgs = c::QualifiedNative<c::NativeSQLConfLease>; friend struct c::NodeFactory<Session>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return c::qualify_native(c::NativeSQLConfLease::create()); }
public:
    Session(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : QueryExecutionSession(access),conf_(std::move(args)) {}
    struct Scope final : ActiveScope { lemo::sql::internal::SQLConf::ExistingScope active; explicit Scope(lemo::sql::internal::SQLConf::Ptr conf) : active(std::move(conf)) {} };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(conf_.get().get()); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return conf_.get().get(); }
    e::PlanningBorrow<const c::Analyzer> analyzer() const override { throw std::logic_error("fixture has no analyzer"); }
    e::PlanningBorrow<const c::Optimizer> optimizer() const override { throw std::logic_error("fixture has no optimizer"); }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override { throw std::logic_error("fixture has no planner"); }
    LogicalRules plan_normalization_rules() const override { return {}; }
    LogicalPtr use_cached_data(LogicalPtr plan) const override { return plan; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override { throw std::logic_error("fixture has no batch checker"); }
    void analysis_error(e::QueryExecution::Ptr,c::PlanningFailure::Ptr) const override { throw std::logic_error("fixture analysis error"); }
private:
    c::QualifiedNative<c::NativeSQLConfLease> conf_;
};
class Input final : public e::LeafExecNode {
    using Stored = c::FieldCodec<Attributes>::Stored;
    struct GCArgs { GCBase base; Stored output; }; friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attributes output) { return {prepare_base(access),c::FieldCodec<Attributes>::store(access,output)}; }
public:
    Input(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafExecNode(access,std::move(args.base)),output_(std::make_tuple(std::move(args.output))) {}
    Attributes output() const override { auto access = e::CurrentAccess::get(); return c::FieldRead<Stored>::read(access,output_.get<0>()); }
    std::string node_name() const override { return "SourceStageFixtureInput"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); output_.Trace(v); }
    void cleanup_resources() const override { if (fail_cleanup) throw std::runtime_error("fixture source cleanup failed"); }
    mutable bool fail_cleanup = false;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { require(children.empty(),"fixture leaf"); return make<Input>(output()); }
    Ptr copy_with_expressions(Expressions expressions) const override { require(expressions.empty(),"fixture no expressions"); return copy_with_children({}); }
    bool same_parameters(const e::SparkPlan &other) const override { return output() == static_cast<const Input &>(other).output(); }
    size_t parameter_hash() const override { return output().size(); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("fixture must not execute rows"); }
private:
    c::PlanningFields<Stored> output_;
};
class Controller final : public a::AdaptiveSparkPlanExec {
    struct GCArgs { BaseGCArgs base; cppgc::Member<const NativeSourceShuffleStageRegistry> registry; };
    friend struct c::NodeFactory<Controller>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::SparkPlan::Ptr input,a::AdaptiveExecutionContext::Ptr context,
            NativeSourceShuffleStageRegistry::Ptr registry,a::QueryStageIdGenerator::Ptr ids) { return {prepare_base(access,input,context,ids),access.member(registry)}; }
public:
    Controller(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : AdaptiveSparkPlanExec(access,std::move(args.base)),registry_(args.registry) {}
    std::vector<a::StageMaterializationSubmission::Ptr> start() const {
        initialize_replanning_state(input_plan());
        const auto created = create_non_result_query_stages(input_plan());
        initialize_replanning_state(created.new_plan);
        return materialize_new_stages(created);
    }
    void consume() const { (void)process_materialization_events({}); }
    std::vector<a::StageMaterializationSubmission::Ptr> recover() const {
        retire_shuffle_stages(e::CurrentAccess::get().local(registry_)->invalidated_stages());
        return materialize_new_stages(create_non_result_query_stages(executed_plan()));
    }
    std::vector<a::StageMaterializationSubmission::Ptr> duplicate_submission() const {
        auto stage = e::CurrentAccess::get().cast<const a::QueryStageExec>(executed_plan());
        return materialize_new_stages({stage,false,{stage}});
    }
    mutable int optimizer_calls = 0;
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { AdaptiveSparkPlanExec::Trace(v); v->Trace(registry_); }
protected:
    e::PlanningBorrow<const a::AQEOptimizer> replanning_optimizer() const override { ++optimizer_calls; throw std::logic_error("fixture stops after source publication"); }
    e::SparkPlan::Ptr optimize_query_stage(e::SparkPlan::Ptr plan,bool) const override { return plan; }
    e::SparkPlan::Ptr apply_post_stage_creation_rules(e::SparkPlan::Ptr plan,bool) const override { return plan; }
    ShuffleStageRuntime shuffle_stage_runtime(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const override {
        const auto issued = e::CurrentAccess::get().local(registry_)->runtime_for(exchange); return {issued.runtime,issued.outcome,issued.read_source};
    }
    BroadcastStageRuntime broadcast_stage_runtime(e::PlanningBorrow<const e::exchange::BroadcastExchangeLike>) const override { throw std::logic_error("fixture has no broadcast"); }
    Ptr copy_with_children(Children) const override { throw std::logic_error("fixture controller not copied"); }
    Ptr copy_with_expressions(Expressions) const override { throw std::logic_error("fixture controller not copied"); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("fixture controller does not execute rows"); }
private:
    cppgc::Member<const NativeSourceShuffleStageRegistry> registry_;
};
// Factory contract fixture: missing production collaborators must propagate
// their actual error, not install reduced rules or an empty candidate driver.
class UnavailableServices final : public NativeAdaptivePlanServices {
    using GCArgs = std::tuple<>; friend struct c::NodeFactory<UnavailableServices>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    UnavailableServices(e::PlanningOwnerAccess &access,GCArgs &&) noexcept : NativeAdaptivePlanServices(access) {}
    Rules preprocessing_rules(a::AdaptiveExecutionContext::Ptr) const override { throw std::logic_error("fixture preprocessing unavailable"); }
    e::SparkPlan::Ptr post_stage_creation(e::SparkPlan::Ptr,bool) const override { throw std::logic_error("fixture post-stage unavailable"); }
    BroadcastRuntime broadcast_runtime(e::PlanningBorrow<const e::exchange::BroadcastExchangeLike>) const override { throw std::logic_error("fixture broadcast unavailable"); }
    void register_non_shuffle_submission(a::StageMaterializationSubmission::Ptr) const override { throw std::logic_error("fixture Result unavailable"); }
};
struct Calls { int completed = 0, invalidated = 0, closed = 0, proposals = 0, outcomes = 0; };
class Decision final : public AdaptiveMaterializationObserver {
public:
    explicit Decision(std::shared_ptr<Calls> calls) : calls_(std::move(calls)) {}
    bool source_controls_replanning() const noexcept override { return true; }
    void completed(uint32_t,std::shared_ptr<const Materialization>) override { ++calls_->completed; }
    void invalidated(const TaskIdentity &,const std::string &) override { ++calls_->invalidated; }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(std::shared_ptr<const Materialization>,uint32_t) override { throw std::logic_error("source bridge owns numeric authentication"); }
    std::unique_ptr<SourceAdaptiveRevision> prepare_source_revision(std::shared_ptr<const ExecutionPlanSnapshot>,uint32_t,uint32_t) override { ++calls_->proposals; return {}; }
    void finish_source_revision(std::shared_ptr<const ExecutionPlanSnapshot>,std::shared_ptr<const ExecutionPlanSnapshot>,bool) override { ++calls_->outcomes; }
    void close(std::exception_ptr) override { ++calls_->closed; }
private:
    std::shared_ptr<Calls> calls_;
};
}
void source_stage_observer_contract(const fs::path &root) {
    using namespace source_stage_fixture;
    lemo::test::initialize_planner_conf();
    const std::string query = "source-stage-registry";
    const auto plan = native_fixture({root/"source-left.parquet"},root/"source-right.parquet");
    const auto definition = make_plan_snapshot(plan,query);
    const auto selected = [&](uint64_t generation,int attempt,uint32_t producer=2,uint32_t buckets=5) {
        auto value = std::make_shared<Materialization>(); value->generation = generation;
        std::vector<ResultManifest> manifests;
        for (const auto &task : plan.stages[producer].tasks) {
            ResultManifest manifest{{query,producer,task.id,uint32_t(attempt)},{}};
            for (uint32_t bucket=0;bucket<buckets;++bucket) manifest.outputs.push_back({bucket,"/tmp/source-block-"+std::to_string(task.id)+"-"+std::to_string(bucket),1,10,0});
            value->blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest)); manifests.push_back(std::move(manifest));
        }
        value->statistics = summarize_stage(plan,query,definition->sha256(),producer,manifests);
        return std::shared_ptr<const Materialization>(std::move(value));
    };
    auto first = selected(1,0), second = selected(2,1);
    e::PlanningHeapHost host;
    e::PlanningRoot<const NativeSourceShuffleStageRegistry> registry;
    e::PlanningRoot<const Controller> controller,peer;
    e::PlanningRoot<const a::QueryStageIdGenerator> ids;
    e::PlanningRoot<const a::ShuffleQueryStageExec> stage,old_stage;
    e::PlanningRoot<const e::exchange::ShuffleExchangeExec> exchange;
    NativeMaterializationObserverFactory factory;
    auto calls = std::make_shared<Calls>();
    const auto start = [&](e::PlanningOwnerAccess &access) {
        auto session = make<Session>(); auto logical = access.borrow(exchange)->logical_link();
        auto context = make<a::AdaptiveExecutionContext>(session,make<e::QueryExecution>(session,logical));
        auto next = make<Controller>(access.borrow(exchange),context,access.borrow(registry),access.borrow(ids));
        const auto records = next->start(); require(records.size()==1,"source owns one actual Shuffle submission");
        auto actual = access.cast<const a::ShuffleQueryStageExec>(records[0]->stage());
        access.borrow(registry)->attach(records[0]); access.borrow(registry)->attach(records[0]);
        controller = access.export_root(next); stage = access.export_root(actual);
    };
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto k = make<c::AttributeReference>("k",duckdb::LogicalType::BIGINT);
        auto input = make<Input>(e::SparkPlan::Attributes{k}); input->set_logical_link(make<c::LocalRelation>(c::LogicalPlan::Attributes{k}));
        auto shuffle = make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{k},5),input);
        shuffle->set_logical_link(input->logical_link()); exchange = access.export_root(shuffle);
        registry = access.export_root(NativeSourceShuffleStageRegistry::create(access,definition,{{shuffle,77,22,2,0,5}}));
        ids = access.export_root(make<a::QueryStageIdGenerator>());
        start(access);
        require(access.borrow(ids)->current_id()==1,"only controller allocates Stage IDs");
        auto actual = NativeAdaptiveSparkPlanExec::create(access,shuffle,access.borrow(controller)->context(),access.borrow(ids),
            access.borrow(registry),make<UnavailableServices>());
        auto copied = access.cast<const NativeAdaptiveSparkPlanExec>(actual->with_input_plan(shuffle));
        require(copied && copied!=actual && copied->registry()==actual->registry() && copied->context()==actual->context() &&
            copied->executed_plan()==shuffle && access.borrow(ids)->current_id()==1,"concrete factory/copy shares exact context and registry without starting an action or allocating a Stage");
        bool missing=false;
        try { (void)NativeAdaptiveSparkPlanExec::create(access,shuffle,actual->context(),access.borrow(ids),access.borrow(registry),{}); }
        catch (const std::invalid_argument &) { missing=true; }
        require(missing,"concrete factory cannot stand in for missing execution services");
        factory = make_native_source_shuffle_query_stage_observer(access,access.borrow(registry),[calls](auto,auto) { return std::make_unique<Decision>(calls); });
    });
    auto observer = factory(definition,{});
    bool rejected = false; try { (void)factory(definition,{}); } catch (const std::exception &) { rejected = true; }
    require(rejected,"one-shot source registry rejects a second observer without closing the first");
    host.collect();
    auto forged = std::make_shared<Materialization>(*first); ++forged->statistics.port_partitions.begin()->second.stored_bytes;
    rejected = false; try { observer->completed(2,forged); } catch (const std::exception &) { rejected = true; }
    require(rejected,"foreign/forged numeric summary cannot settle the actual source Future");
    observer->completed(2,first);
    host.invoke([&](e::PlanningOwnerAccess &access) {
        require(access.borrow(ids)->current_id()==1,"observer never allocates substitute Stage IDs");
        require(access.borrow(stage)->outcome()->ready() && !access.borrow(stage)->is_materialized(),"observer settles Future but cannot publish source Stage");
        auto late = make<Controller>(access.borrow(exchange),access.borrow(controller)->context(),access.borrow(registry),access.borrow(ids));
        peer = access.export_root(late);
        auto late_records = late->start(); require(late_records.size()==1,"unpublished ready Stage can be reused by another source wrapper");
        access.borrow(registry)->attach(late_records[0]);
        try { late->consume(); } catch (const std::logic_error &) {}
        require(late->optimizer_calls==1,"registration after native readiness still queues the actual source completion");
        try { access.borrow(controller)->consume(); } catch (const std::logic_error &) {}
        require(access.borrow(stage)->is_materialized() && access.borrow(controller)->optimizer_calls==1,"controller consumes queue and publishes same actual Stage");
    });
    require(calls->completed==1 && observer->shuffle_statistics(first,0)->bucket_bytes->size()==5,"source numeric view uses controller publication and actual MapStats");
    observer->completed(2,first); require(calls->completed==1,"duplicate completion does not notify/drain twice");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        const auto late = access.borrow(controller)->duplicate_submission();
        access.borrow(registry)->attach(late.at(0)); // Queue an old event before revocation.
        const auto other = access.borrow(peer)->duplicate_submission();
        access.borrow(registry)->attach(other.at(0));
    });
    observer->invalidated(first->statistics.selected.front(),"selected source lost");
    int32_t recovery_ids=0;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        bool revoked = false; try { (void)access.borrow(stage)->runtime()->runtime_statistics(access.borrow(exchange)); } catch (const std::exception &) { revoked = true; }
        require(revoked,"invalidated source runtime cannot expose stale statistics");
        old_stage = access.export_root(access.borrow(stage));
        const auto original_context = access.borrow(controller)->context();
        require(original_context->find_stage(access.borrow(exchange)->canonicalized())->outcome()==access.borrow(old_stage)->outcome(),
            "old generation occupies the actual source reuse cache before recovery");
        auto read=make<a::AQEShuffleReadExec>(access.borrow(old_stage),e::PartitionSpecs{std::make_shared<const e::CoalescedPartitionSpec>(0,5)});
        read->set_logical_link(access.borrow(exchange)->logical_link());
        auto unsupported=make<Controller>(read,original_context,access.borrow(registry),access.borrow(ids));
        require(unsupported->start().empty(),"reader fixture retains its already materialized source Stage");
        bool reader_rejected=false;
        try { (void)unsupported->recover(); } catch (const e::UnsupportedQueryExecutionPath &) { reader_rejected=true; }
        require(reader_rejected && unsupported->executed_plan()==read &&
            original_context->find_stage(access.borrow(exchange)->canonicalized())->outcome()==access.borrow(old_stage)->outcome(),
            "old partition-spec reader is rejected before graph or shared-cache mutation");
        const auto records = access.borrow(controller)->recover();
        require(records.size()==1 && access.borrow(controller)->context()==original_context,"recovery uses the same controller, action queue and query context");
        const auto replacement = access.cast<const a::ShuffleQueryStageExec>(records[0]->stage());
        access.borrow(registry)->attach(records[0]); stage = access.export_root(replacement);
        require(original_context->find_stage(access.borrow(exchange)->canonicalized())->outcome()==replacement->outcome() &&
            replacement->outcome()!=access.borrow(old_stage)->outcome() && access.borrow(old_stage)->is_materialized(),
            "source cache evicts the old outcome without rewriting its historical publication");
        const auto before=access.borrow(controller)->optimizer_calls;
        access.borrow(controller)->consume();
        require(access.borrow(controller)->optimizer_calls==before && !replacement->is_materialized(),"queued retired event cannot publish or replan after recovery");
        const auto peer_link = access.borrow(peer)->executed_plan()->logical_link();
        require(bool(peer_link), "the original reused Stage has a logical link before recovery");
        const auto peer_records=[&] {
            try { return access.borrow(peer)->recover(); }
            catch (const std::exception &error) {
                throw std::runtime_error(std::string("recovering the reused Shuffle wrapper: ") + error.what());
            }
        }();
        require(peer_records.size()==1,"first controller renewal cannot consume the other controller's invalidation notice");
        const auto peer_stage=access.cast<const a::ShuffleQueryStageExec>(peer_records[0]->stage());
        access.borrow(registry)->attach(peer_records[0]);
        require(peer_stage->outcome()==replacement->outcome() && peer_stage->output()==access.borrow(exchange)->output() &&
            peer_stage->logical_link() == peer_link,
            "same-context reused wrapper keeps its output attributes and logical link on the replacement outcome");
        const auto peer_before=access.borrow(peer)->optimizer_calls;
        access.borrow(peer)->consume();
        require(access.borrow(peer)->optimizer_calls==peer_before && !peer_stage->is_materialized(),"retired event in the second controller queue cannot publish its old generation");
        recovery_ids=access.borrow(ids)->current_id();
    });
    observer->invalidated(first->statistics.selected.front(),"late duplicate invalidation");
    observer->completed(2,first); require(calls->completed==1,"superseded generation cannot complete replacement Stage");
    host.invoke([&](e::PlanningOwnerAccess &access) { require(!access.borrow(stage)->outcome()->ready() && access.borrow(ids)->current_id()==recovery_ids,
        "old callback cannot settle replacement Future or allocate another Stage"); });
    observer->completed(2,second);
    host.invoke([&](e::PlanningOwnerAccess &access) {
        require(access.borrow(stage)!=access.borrow(old_stage) && !access.borrow(stage)->is_materialized(),"only controller constructs replacement Stage; native readiness remains separate");
        try { access.borrow(controller)->consume(); } catch (const std::logic_error &) {}
        require(access.borrow(stage)->is_materialized(),"fresh generation event reaches replacement controller queue");
        try { access.borrow(peer)->consume(); } catch (const std::logic_error &) {}
        require(access.cast<const a::ShuffleQueryStageExec>(access.borrow(peer)->executed_plan())->is_materialized(),
            "replacement completion reaches the recovered reused wrapper's own source queue");
    });
    const auto current_statistics = observer->shuffle_statistics(second,0);
    require(current_statistics && current_statistics->source == second &&
        current_statistics->bucket_bytes && current_statistics->bucket_bytes->size() == 5,
        "recovered Stage exposes statistics only for the replacement materialization");
    bool retired_statistics_rejected = false;
    try { (void)observer->shuffle_statistics(first,0); }
    catch (const std::exception &) { retired_statistics_rejected = true; }
    require(retired_statistics_rejected,"the retired materialization cannot supply AQE statistics");
    require(!observer->prepare_source_revision(definition,3,4) && calls->proposals==1,"decision preparation delegates to actual source owner");
    observer->finish_source_revision(definition,definition,false); require(calls->outcomes==1,"admission outcome forwards to same source owner");
    auto other = selected(1,0,1,3);
    observer->completed(1,other);
    require(calls->completed==3,"non-registered native Stage completion reaches its actual source decision owner");
    auto foreign = std::make_shared<Materialization>(*other); foreign->statistics.query_id = "foreign";
    rejected = false; try { observer->completed(1,foreign); } catch (const std::exception &) { rejected = true; }
    require(rejected && calls->completed==3,"foreign query cannot enter other source completion domains");
    observer->close({}); observer->close({}); observer->completed(2,first); observer->completed(1,other);
    require(calls->closed==1 && calls->completed==3 && !observer->shuffle_statistics(second,0),"close is idempotent and late callbacks cannot publish into another action");
    observer.reset(); factory={}; stage={}; old_stage={}; controller={}; peer={}; registry={};
    // A cleanup exception in one registered callback cannot strand another
    // source queue sharing the completed native Future.
    e::PlanningRoot<const Controller> sibling;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        registry = access.export_root(NativeSourceShuffleStageRegistry::create(access,definition,{{access.borrow(exchange),80,22,2,0,5}}));
        start(access);
        auto other = make<Controller>(access.borrow(exchange),access.borrow(controller)->context(),access.borrow(registry),access.borrow(ids));
        auto records = other->start(); require(records.size()==1,"second registered pending source reuse");
        access.borrow(registry)->attach(records[0]); sibling = access.export_root(other);
        access.cast<const Input>(access.borrow(exchange)->child())->fail_cleanup = true;
        factory = make_native_source_shuffle_query_stage_observer(access,access.borrow(registry),[calls](auto,auto) { return std::make_unique<Decision>(calls); });
    });
    observer = factory(definition,{});
    rejected = false; try { observer->completed(2,first); } catch (const std::exception &error) {
        rejected = std::string(error.what()).find("fixture source cleanup failed")!=std::string::npos;
    }
    require(rejected,"native completion preserves actual cleanup exception after callback fanout");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        try { access.borrow(controller)->consume(); } catch (const std::exception &) {}
        try { access.borrow(sibling)->consume(); } catch (const std::exception &) {}
        require(access.borrow(controller)->optimizer_calls==1 && access.borrow(sibling)->optimizer_calls==1,
            "cleanup failure still offers success to every registered source action queue");
        access.cast<const Input>(access.borrow(exchange)->child())->fail_cleanup = false;
    });
    observer->close(std::make_exception_ptr(std::runtime_error("fixture source cleanup failed")));
    observer.reset(); factory={}; stage={}; controller={}; sibling={}; registry={};
    // Pending close settles failure into the exact controller queue; publication
    // still waits for that controller to drain it. No second error cell is used.
    auto pending_definition = make_plan_snapshot(plan,"source-stage-pending");
    auto pending_calls = std::make_shared<Calls>();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        registry = access.export_root(NativeSourceShuffleStageRegistry::create(access,pending_definition,{{access.borrow(exchange),78,22,2,0,5}}));
        start(access);
        factory = make_native_source_shuffle_query_stage_observer(access,access.borrow(registry),
            [pending_calls](auto,auto) { return std::make_unique<Decision>(pending_calls); });
    });
    observer = factory(pending_definition,{});
    observer->close(std::make_exception_ptr(std::runtime_error("actual source close failure")));
    host.invoke([&](e::PlanningOwnerAccess &access) {
        require(access.borrow(stage)->outcome()->ready() && !access.borrow(stage)->has_failed(),"observer close queues actual failure without publishing Stage error");
        bool actual = false; try { access.borrow(controller)->consume(); } catch (const std::exception &error) {
            actual = std::string(error.what()).find("actual source close failure")!=std::string::npos;
        }
        require(actual && access.borrow(stage)->has_failed(),"source publishes exact native close error and rethrows it");
    });
    observer->close({}); require(pending_calls->closed==1,"source decision owner closes exactly once");
    observer.reset(); factory={}; stage={}; controller={}; registry={};
    host.invoke([&](e::PlanningOwnerAccess &access) {
        registry = access.export_root(NativeSourceShuffleStageRegistry::create(access,definition,{{access.borrow(exchange),79,22,2,0,5}}));
        start(access);
        access.borrow(registry)->abort_before_observer(std::make_exception_ptr(std::runtime_error("source startup aborted")));
        require(access.borrow(stage)->outcome()->ready() && !access.borrow(stage)->has_failed(),"startup abort settles source Future and queues event before observer construction");
        try { access.borrow(controller)->consume(); } catch (const std::exception &) {}
        require(access.borrow(stage)->has_failed(),"controller owns startup-abort error publication");
    });
    stage={}; controller={}; exchange={}; registry={}; ids={}; host.collect(); host.close();
}
// Exercise read-group coalescing and snapshot ownership for both computations
// and both explicit/shared reads; retired serialized plans must be rejected.
void source_partition_spec_contract(const fs::path &root) {
    using namespace source_stage_fixture;
    auto conf=test::initialize_planner_conf();
    e::PlanningHeapHost host;
    e::PlanningRoot<const NativeSourceShuffleStageRegistry> registry;
    e::PlanningRoot<const Controller> controller;
    e::PlanningRoot<const a::ShuffleQueryStageExec> stage;
    e::PlanningRoot<const e::exchange::ShuffleExchangeLike> exchange;
    std::shared_ptr<const ExecutionPlanSnapshot> definition;
    NativeMaterializationObserverFactory factory;
    std::shared_ptr<NativeAQEShuffleReadRDD> old_read,current_read;
    auto calls=std::make_shared<Calls>();
    uint32_t producer_id=0,port=0;std::vector<uint32_t> tasks;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        NativeShuffleQueryStageBinding binding;
        auto thread=util::ThreadContext::bind_root();
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto backend=make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::create_runtime(runtime,context));
        auto logical=make<c::Range>(0,9,1,3,c::Range::get_output_attrs(),false);
        auto range=make<e::RangeExec>(logical);range->set_logical_link(logical);
        auto parent=access.cast<const NativeBatchPlanningRDD>(backend->range(range));
        auto shuffle=make<e::exchange::ShuffleExchangeExec>(make<c::HashPartitioning>(c::Expression::Children{parent->region()->output()[0]},5),parent->region());
        shuffle->set_logical_link(logical);
        auto reader=access.cast<const NativeShuffledPlanningRDD>(backend->shuffle_exchange(shuffle,parent));
        auto actual=access.cast<const e::exchange::ShuffleExchangeLike>(reader->region());
        auto compiled=lower_native_rdd_execution(make<e::SQLPlanningRDD>(reader,*conf),{physical::PlanId(990),0},physical::SessionId(991),{},access.dispatcher());
        const auto issued=compiled.result_plan.source_shuffle(access,reader,compiled.query);
        require(issued.exchange==actual && issued.reader==reader && issued.buckets==5,
            "source binding must come from actual lowering even without optional read policy");
        auto foreign_reader=access.cast<const NativeShuffledPlanningRDD>(backend->shuffle_exchange(shuffle,parent));
        bool foreign_rejected=false;
        try { (void)compiled.result_plan.source_shuffle(access,foreign_reader,compiled.query); }
        catch (const std::exception &) { foreign_rejected=true; }
        require(foreign_rejected,"equivalent foreign Shuffle RDD cannot borrow lowering identity");
        definition=std::move(compiled.query).bind_execution("source-partition-spec").plan;
        size_t found=0;
        for(const auto &producer:definition->plan().stages)for(const auto &edge:producer.exchanges)if(edge.kind==ExchangeKind::Hash) {
            require(producer.native_fragment && producer.native_fragment->range_input &&
                producer.native_fragment->format_version==69 && edge.buckets==5,
                "fixture must dispatch Task Range input to five Hash buckets");
            ++found;producer_id=producer.id;port=edge.port;
            for(const auto &task:producer.tasks)tasks.push_back(task.id);
            binding={actual,reader->handle()->shuffle_id(),edge.id,producer.id,edge.port,edge.buckets,reader};
        }
        require(found==1 && tasks.size()==3,"fixture must retain actual three-map Hash Shuffle lowering");
        const auto expect_rejected = [](const ExecutionPlan &plan, std::string_view reason) {
            try { (void)validate_typed_execution_plan(plan); }
            catch (const std::invalid_argument &error) {
                if (std::string_view(error.what()).find(reason) != std::string_view::npos) return;
                throw;
            }
            throw std::runtime_error("expected invalid Range producer: " + std::string(reason));
        };
        auto invalid = definition->plan();
        for (auto &producer : invalid.stages) {
            if (producer.id != producer_id) continue;
            // The Hash shuffle and a complete broadcast cannot own the same port.
            producer.exchanges.emplace_back(binding.exchange_id + 1, port, ExchangeKind::Broadcast, 1, 0);
            expect_rejected(invalid, "duplicate producing output domain");
            // Even a single broadcast must not publish the same Range partition twice.
            producer.exchanges = {{binding.exchange_id, 0, ExchangeKind::Broadcast, 1, 0}};
            for (auto &task : producer.tasks) task.output_ports = {{0, OutputLayout::Single, 1, 0, 0, {}}};
            producer.tasks[1].partition_id = producer.tasks[0].partition_id;
            expect_rejected(invalid, "Range input Stage repeats or changes a Partition");
        }
        registry=access.export_root(NativeSourceShuffleStageRegistry::create(access,definition,{binding}));
        auto session=make<Session>();auto source_context=make<a::AdaptiveExecutionContext>(session,make<e::QueryExecution>(session,logical));
        auto source=make<Controller>(actual,source_context,access.borrow(registry),make<a::QueryStageIdGenerator>());
        auto records=source->start();require(records.size()==1,"actual source controller creates one Shuffle submission");
        access.borrow(registry)->attach(records[0]);stage=access.export_root(access.cast<const a::ShuffleQueryStageExec>(records[0]->stage()));
        controller=access.export_root(source);exchange=access.export_root(actual);
        factory=make_native_source_shuffle_query_stage_observer(access,access.borrow(registry),[calls](auto,auto) { return std::make_unique<Decision>(calls); });
    });
    const auto selected=[&](uint64_t generation,uint32_t attempt) {
        auto source=std::make_shared<Materialization>();source->generation=generation;std::vector<ResultManifest> manifests;
        for(auto task:tasks) {
            ResultManifest manifest{{definition->query(),producer_id,task,attempt},{}};
            for(uint32_t bucket=0;bucket<5;++bucket) {
                const bool empty=task==tasks.front() && bucket==2;
                manifest.outputs.push_back({bucket,"/tmp/aqe-spec-"+std::to_string(task)+"-"+std::to_string(bucket),empty?0u:1u,empty?0u:10u,port});
            }
            source->blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));manifests.push_back(std::move(manifest));
        }
        source->statistics=summarize_stage(definition->plan(),definition->query(),definition->sha256(),producer_id,manifests);
        std::reverse(source->blocks.producers.begin(),source->blocks.producers.end()); // Storage order is not mapper-slot order.
        return std::shared_ptr<const Materialization>(std::move(source));
    };
    const e::PartitionSpecs specs{std::make_shared<const e::CoalescedPartitionSpec>(1,4),
        std::make_shared<const e::PartialReducerPartitionSpec>(4,1,3,20),std::make_shared<const e::PartialMapperPartitionSpec>(2,0,2),
        std::make_shared<const e::CoalescedMapperPartitionSpec>(0,2,5)};
    auto observer=factory(definition,{});auto first=selected(1,0);
    observer->completed(producer_id,first);
    const auto read=[&](e::PlanningOwnerAccess &access,const e::PartitionSpecs &requested) {
        auto thread=util::ThreadContext::bind_root();
        try { access.borrow(controller)->consume(); } catch(const std::logic_error &error) {
            require(std::string(error.what())=="fixture stops after source publication","fixture must stop only after source publication");
        }
        auto view=access.cast<const NativeAQEShuffleReadPlanningRDD>(access.borrow(stage)->runtime()->get_shuffle_rdd(access.borrow(exchange),requested,access.borrow(stage)->read_source()));
        require(bool(view),"actual native runtime must return spec-aware planning RDD");
        require(view->inputs().size()==1 && view->inputs()[0]->core()==view->read_core()->dependencies()->at(0)->rdd_node(),
            "planning input must name the actual Shuffle dependency parent, without a fictitious read-RDD edge");
        return view->read_core();
    };
    host.invoke([&](e::PlanningOwnerAccess &access) {
        old_read=read(access,specs);const auto parts=old_read->partitions();
        require(old_read->matches_source(first) && !old_read->matches_source(std::make_shared<const Materialization>(*first)),
            "equal copied source cannot substitute actual selected generation ownership");
        require(parts->size()==4 && !old_read->partitioner() && old_read->dependencies()->at(0)==old_read->original()->dependency(),
            "four source spec kinds retain exact original Shuffle dependency, without a false partitioner");
        auto a=old_read->selected_inputs(*parts->at(0));auto b=old_read->selected_inputs(*parts->at(1));
        auto c=old_read->selected_inputs(*parts->at(2));auto d=old_read->selected_inputs(*parts->at(3));
        require(a.size()==3 && a[0].producer==first->statistics.selected[0] && a[0].payloads.size()==2 &&
            b.size()==2 && b[0].producer.task_id==tasks[1] && b[0].payloads.size()==1 && b[0].payloads[0].partition==4 &&
            c.size()==1 && c[0].producer.task_id==tasks[2] && c[0].payloads.size()==2 && d.size()==2,
            "specs select original mapper slots/reducer intervals and preserve certified empty coordinates compactly");
        auto coalesced=read(access,{std::make_shared<const e::CoalescedPartitionSpec>(0,2),std::make_shared<const e::CoalescedPartitionSpec>(2,5)});
        require(bool(coalesced->partitioner()) && coalesced->get_num_partitions()==2,"unique coalesced starts retain source partitioner");
        auto repeated=read(access,{std::make_shared<const e::CoalescedPartitionSpec>(0,2),std::make_shared<const e::CoalescedPartitionSpec>(0,2)});
        require(!repeated->partitioner(),"duplicate source starts retain partitions but no partitioner");
        bool rejected=false;try { (void)read(access,{std::make_shared<const e::PartialMapperPartitionSpec>(3,0,2)}); } catch(const std::invalid_argument &) {rejected=true;}
        require(rejected,"out-of-domain spec must not fall back to original reducer reads");
        NativeAQEShuffleReadPartition foreign(0,specs[0],{0,3,1,4});
        rejected=false;try { (void)old_read->selected_inputs(foreign); } catch(const std::invalid_argument &) {rejected=true;}
        require(rejected,"numeric partition identity cannot substitute actual RDD partition object");
    });
    observer->invalidated(first->statistics.selected.front(),"selected source lost");
    bool revoked=false;try { (void)old_read->selected_inputs(*old_read->partitions()->at(0)); } catch(const std::logic_error &) {revoked=true;}
    require(revoked,"exported cached RDD cannot read revoked generation");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto records=access.borrow(controller)->recover();require(records.size()==1,"controller explicitly rebuilds invalidated Shuffle");
        access.borrow(registry)->attach(records[0]);stage=access.export_root(access.cast<const a::ShuffleQueryStageExec>(records[0]->stage()));
    });
    observer->completed(producer_id,selected(2,1));
    host.invoke([&](e::PlanningOwnerAccess &access) {current_read=read(access,specs);});
    require(current_read->generation()==2 && current_read->selected_inputs(*current_read->partitions()->at(0))[0].producer.attempt_id==1,
        "fresh generation uses actual replacement selected Attempts");
    observer->close({});observer.reset();factory={};stage={};controller={};registry={};exchange={};
    host.collect();host.close();
    revoked=false;try { (void)current_read->selected_inputs(*current_read->partitions()->at(0)); } catch(const std::logic_error &) {revoked=true;}
    require(revoked,"native RDD survives heap close without planning lease but cannot reuse closed read permit");

    const auto worker_root = root / "range-hash-worker";
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",worker_root);
    worker.start();
    DuckDBExecutor oracle((root / "range-hash-oracle").string());
    bool removed = false;
    SchedulingHooks hooks;
    hooks.reserve = [&](const SchedulingWorker &, const TaskIdentity &id) {
        if (id.stage_id == producer_id || removed) return true;
        const auto map = remote_task_key({id.query_id,producer_id,tasks.front(),0});
        const auto output = worker_root / "tmp" / ("session-" + worker.incarnation()) / "tasks" / map / "output";
        for (uint32_t bucket = 0; bucket < 5; ++bucket) {
            const auto file = output / output_file_name(port,bucket);
            require(fs::is_regular_file(file),"Master must dispatch dense Range Hash Tasks");
            if (!removed && oracle.query("SELECT 1 FROM read_parquet(" + sql_string(file.string()) + ") LIMIT 1").rows)
                removed = fs::remove(file);
        }
        require(removed,"Range Hash fault must remove a nonempty bucket");
        return true;
    };
    test::RegisteredCoordinator coordinator(root / "range-hash-loss",{worker.endpoint()},{},hooks);
    const auto result = coordinator.execute(definition->plan());
    const auto actual = "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")";
    require(oracle.query("WITH actual AS (" + actual + "), expected AS (SELECT * FROM range(9)) "
        "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL "
        "(SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows == 0,
        "Range Hash retry changed the original input row bag");
    size_t repaired = 0;
    for (const auto &attempt : coordinator.attempts()) {
        if (attempt.identity.stage_id != producer_id || attempt.identity.attempt_id == 0) continue;
        require(attempt.identity.task_id == tasks.front() && attempt.identity.attempt_id == 1,
            "Range Hash output loss retried an unaffected partition");
        ++repaired;
    }
    require(removed && repaired == 1,"Range Hash must repair exactly the lost producer partition");
}
void global_ntile_range_contract(const fs::path &root) {
    const LogicalSchema schema{{1,"k",{LogicalTypeId::BigInt},false},{2,"v",{LogicalTypeId::BigInt},false}};
    const TableDefinition table({root/"ntile-a.parquet",root/"ntile-b.parquet"},schema);
    auto scan=test::scan_query_fixture("ntile_input",table);
    scan.native_blocks.front().output_schema=schema;
    const auto input=test::fixed_task_fragment(scan,{{"ntile_input",table}});
    const NativeRangeMapSpec map{2,2,{{0,false,false},{1,true,true}},{"bound"}};
    PlanStage writer;
    writer.id=0;
    writer.native_fragment=make_native_range_map(input,map);
    writer.exchanges={{1,0,ExchangeKind::Range,2,1}};
    for (uint32_t id=0;id<2;++id) {
        PlanTask task;
        task.id=id;
        task.partition_id=id;
        task.inputs={{"file://"+table.files.at(id).string(),{}}};
        task.input_ports={{input.sources.front().port,{0},PartitionReadKind::Source,0}};
        task.output_ports={{0,OutputLayout::Range,2,0,1}};
        writer.tasks.push_back(std::move(task));
    }
    const NativeTaskSource source{1,"ntile-range",scalar_storage_schema(schema)};
    duckdb::DuckDB database(nullptr);
    duckdb::Connection connection(database);
    const auto definition=native_source_definition(source);
    register_native_fragment_source(connection,definition);
    NativeRankContract rank{NativeRankRole::Local,1,0,2,map.keys,
        {"duckdb-v2.0.0:BIGINT","duckdb-v2.0.0:BIGINT"},{{NativeRankKind::Ntile,3}}};
    auto native=native_rank_plan(connection,rank,{definition});
    const auto fragment=serialize_native_rank_fragment(connection,native,rank);
    auto output=native_intermediate_schema(native.types);
    for (size_t i=0;i<output.size();++i) {
        output[i].name=native.names[i].GetIdentifierName();
        output[i].nullable=false;
    }
    PlanStage local;
    local.id=1;
    local.native_fragment=native_task_fragment(fragment,{source},output);
    for (uint32_t bucket=0;bucket<2;++bucket) {
        PlanTask task;
        task.id=bucket;
        task.inputs={{{},ProducerPartition{0,0,bucket,0}},{{},ProducerPartition{0,1,bucket,0}}};
        task.input_ports={{1,{0,1},PartitionReadKind::Shuffle,1}};
        task.output_ports={{0,OutputLayout::Single,1,0,0}};
        local.tasks.push_back(std::move(task));
    }
    ExecutionPlan plan;
    plan.stages={writer,local};
    plan.result_stage=local.id;
    validate_plan(plan);
    auto wrong_order=plan;
    auto different=map;
    different.keys.back().nulls_first=false;
    wrong_order.stages.front().native_fragment=make_native_range_map(input,different);
    auto wrong_bucket=plan;
    wrong_bucket.stages.back().tasks.front().inputs.back().producer->partition=1;
    auto missing_map=plan;
    missing_map.stages.back().tasks.front().input_ports.front().inputs.pop_back();
    missing_map.stages.back().tasks.front().inputs.pop_back();
    const auto reject=[](const ExecutionPlan &candidate,const std::string &error) {
        try { validate_plan(candidate); }
        catch (const std::exception &failure) {
            if (std::string(failure.what()).find(error)!=std::string::npos) return;
            throw;
        }
        throw std::runtime_error("accepted invalid fixed Range GlobalRank input");
    };
    reject(wrong_order,"GlobalRank Local fixed Range order");
    reject(wrong_bucket,"GlobalRank Local reads a wrong or duplicate fixed Range bucket");
    reject(missing_map,"GlobalRank Local has an incomplete fixed Range bucket");
}

void shuffle_read_contract(const fs::path &root) {
    for (bool row_local : {false,true}) for (bool shared : {false,true}) {
        auto plan = native_fixture({root/"read-left.parquet"},root/"read-right.parquet");
        auto &sink = plan.stages.back();
        if (row_local) {
            const LogicalSchema schema{{101,"k",{},true},{102,"v",{},true}};
            const TableDefinition source({root/"read-left.parquet"},schema);
            auto query = test::scan_query_fixture("read_source",source);
            query.native_blocks.front().output_schema = schema;
            sink.native_fragment = test::fixed_task_fragment(query,{{"read_source",source}});
            for (auto &task : sink.tasks) task.input_ports.front().port = sink.native_fragment->sources.front().port;
        }
        if (shared) for (auto &task : sink.tasks) {
            task.inputs.resize(1);
            task.inputs.front().shuffle = SharedShuffleRead{0,3,task.id+1};
            task.input_ports.front().inputs = {0};
        }
        sink.shuffle_reads = analyze_physical_shuffle_reads(plan,sink).groups;
        const std::string query = "read-coalesce";
        const auto wire = encode_plan(plan,query);
        require(encode_plan(decode_plan(wire,query),query) == wire,"Shuffle read wire roundtrip changed");
        const auto materialization = [&](const ExecutionPlan &input) {
            Materialization source; source.generation = 1;
            std::vector<ResultManifest> manifests;
            for (const auto &task : input.stages[2].tasks) {
                ResultManifest manifest{{query,2,task.id,0},{}};
                for (uint32_t bucket = 0; bucket < 5; ++bucket)
                    manifest.outputs.push_back({bucket,"/tmp/read-block-"+std::to_string(task.id)+"-"+std::to_string(bucket),1,10,0});
                source.blocks.producers.push_back(std::make_shared<const ResultManifest>(manifest));
                manifests.push_back(std::move(manifest));
            }
            source.statistics = summarize_stage(input,query,fingerprint_bytes(encode_plan(input,query)).sha256,2,manifests);
            return source;
        };
        const auto source = materialization(plan);
        AdaptivePlanState state(plan,query);
        const auto proof = state.validated_plan();
        const auto candidate = coalesce_shuffle_reads(plan,3,source,nullptr,64ULL*1024*1024,nullptr,&proof);
        require(candidate && candidate->snapshot && candidate->task_groups == std::vector<std::vector<uint32_t>>{{0,1,2,3,4}},
            "Shuffle read did not coalesce with original snapshot proof");
        // Explicit source boundaries intentionally differ from native size policy.
        const auto source_boundaries = coalesce_shuffle_reads_to_boundaries(proof.snapshot(),3,source,{0,2,5});
        require(source_boundaries && source_boundaries->snapshot &&
            source_boundaries->task_groups == std::vector<std::vector<uint32_t>>{{0,1},{2,3,4}} &&
            source_boundaries->snapshot->plan().stages.back().shuffle_reads.front().boundaries == std::vector<uint32_t>{0,2,5},
            "source boundaries were replaced by native policy");
        require(!coalesce_shuffle_reads_to_boundaries(proof.snapshot(),3,source,{0,1,2,3,4,5}),
            "unchanged source intervals must not create a revision");
        for (const auto &bad : std::vector<std::vector<uint32_t>>{{},{1,5},{0,2,2,5},{0,4,3,5},{0,6}}) {
            bool refused = false;
            try { (void)coalesce_shuffle_reads_to_boundaries(proof.snapshot(),3,source,bad); }
            catch (const std::exception &) { refused = true; }
            require(refused,"malformed source intervals crossed lowering");
        }
        {
            auto sparse = plan;
            const std::vector<uint32_t> ids{11,23,37,41,73};
            for (size_t i=0;i<ids.size();++i) sparse.stages.back().tasks[i].id=ids[i];
            sparse.stages.back().shuffle_reads=analyze_physical_shuffle_reads(sparse,sparse.stages.back()).groups;
            // EP storage order is deliberately unrelated to source spec order.
            std::reverse(sparse.stages.back().tasks.begin(),sparse.stages.back().tasks.end());
            const auto sparse_base=make_plan_snapshot(sparse,query);
            auto ordered=coalesce_shuffle_reads_to_boundaries(sparse_base,3,materialization(sparse),{0,2,5});
            require(ordered && ordered->task_groups==std::vector<std::vector<uint32_t>>{{11,23},{37,41,73}} &&
                ordered->snapshot->plan().stages.back().tasks[0].id==11 && ordered->snapshot->plan().stages.back().tasks[1].id==37,
                "source partition order must preserve actual sparse TaskIds rather than EP storage order");

            const std::vector<uint32_t> boundaries{0, 1, 4, 5};
            const auto mixed = coalesce_shuffle_reads_to_boundaries(sparse_base, 3, materialization(sparse), boundaries);
            require(mixed && mixed->snapshot &&
                mixed->task_groups == std::vector<std::vector<uint32_t>>{{11}, {23, 37, 41}, {73}},
                "source assembly lost a singleton or changed reducer order");
            const auto &tasks = mixed->snapshot->plan().stages.back().tasks;
            require(tasks.size() == 3 && tasks[0].id == 11 && tasks[1].id == 23 && tasks[2].id == 73 &&
                tasks[1].inputs.size() == (shared ? 1u : 9u) &&
                tasks[1].inputs.front().producer && tasks[1].inputs.front().producer->partition == 1 &&
                (!shared || (tasks[1].inputs.front().shuffle && tasks[1].inputs.front().shuffle->bucket_end == 4)),
                "mixed source intervals changed Task identity or input coverage");

            std::shared_ptr<const ExecutionPlanValidation> definition;
            PlanValidationReuse reuse;
            validate_plan_reusing(sparse, {}, definition, reuse);
            const auto before = definition;
            const SourceShuffleReadBoundaries request{3, sparse.stages.back().shuffle_reads.front().id, boundaries};
            std::string reason;
            require(!replay_source_shuffle_read_boundaries(sparse_base, {request, {99, 1, boundaries}}, definition, &reason) &&
                reason == "source-replay-has-a-foreign-Stage" && definition == before &&
                same_adaptive_plan(sparse, sparse_base->plan()), "failed replay changed its input snapshot or validation");
            const auto replayed = replay_source_shuffle_read_boundaries(sparse_base, {request}, definition, &reason);
            require(replayed && execution_plan_matches_validation(replayed->plan(), definition) &&
                same_adaptive_plan(sparse, sparse_base->plan()), "replay lost its proof or mutated its base");
            const auto &retained = replayed->plan().stages.back().tasks;
            require(retained.size() == 3 && retained[0].id == 73 && retained[1].id == 23 && retained[2].id == 11,
                "replay must retain surviving Tasks in plan order");
            for (size_t i = 0; i < tasks.size(); ++i)
                require(plan_comparison_detail::Comparison::same(tasks[i], retained[2-i]),
                    "replay and source lowering disagree on a surviving Task binding");
        }
        // Source supplies the decision; admission must not re-run native selection.
        {
            const auto &candidate = source_boundaries;
            AdaptivePlanState source_state(proof.snapshot());
            auto selected = std::make_shared<const Materialization>(source);
            auto current = selected;
            const AdaptivePlanState::CurrentMaterialization lookup = [&](uint32_t id) {
                return current && current->statistics.stage_id == id ? current : std::shared_ptr<const Materialization>{};
            };
            const auto proposal = [&] {
                return SourceAdaptiveRevision{proof.snapshot(), *candidate, {}, {selected}};
            };
            const auto rejects_source = [&](auto action) {
                bool rejected = false; try { action(); } catch (const std::exception &) { rejected = true; }
                require(rejected, "invalid source candidate crossed admission/commit boundary");
            };
            AdaptiveDecisionDiagnostic diagnostic;
            size_t admissions = 0;
            auto denied = source_state.prepare_source_revision(proposal(), lookup,
                [&](const auto &) { ++admissions; return false; }, &diagnostic);
            require(!denied && admissions == 1 && std::string(diagnostic.outcome) == "worker-capability-rejected" &&
                source_state.validated_plan().snapshot() == proof.snapshot(), "worker rejection neither installs nor falls back to another decision");
            auto foreign_base = proposal(); foreign_base.base = make_plan_snapshot(plan, query);
            rejects_source([&] { (void)source_state.prepare_source_revision(std::move(foreign_base), lookup, {}); });
            auto copied_source = proposal(); copied_source.sources = {std::make_shared<const Materialization>(source)};
            rejects_source([&] { (void)source_state.prepare_source_revision(std::move(copied_source), lookup, {}); });
            auto wrong_generation = proposal(); ++wrong_generation.decision.producer_generation;
            rejects_source([&] { (void)source_state.prepare_source_revision(std::move(wrong_generation), lookup, {}); });
            auto hidden_stage = proposal(); hidden_stage.decision.revised_stages.clear();
            rejects_source([&] { (void)source_state.prepare_source_revision(std::move(hidden_stage), lookup, {}); });
            rejects_source([&] { (void)source_state.prepare_source_revision(proposal(), lookup, [&](const auto &) {
                current = std::make_shared<const Materialization>(source); return true;
            }); });
            current = selected;
            auto prepared = source_state.prepare_source_revision(proposal(), lookup, [](const auto &) { return true; });
            require(bool(prepared), "source candidate passes unchanged existing Worker admission");
            size_t installations = 0;
            current.reset();
            rejects_source([&] { source_state.commit_revision(std::move(*prepared), [&](const auto &) { ++installations; }, lookup); });
            require(installations == 0 && source_state.validated_plan().snapshot() == proof.snapshot(), "invalidation before commit cannot install");
            current = selected;
            auto final_prepared = source_state.prepare_source_revision(proposal(), lookup, {});
            source_state.commit_revision(std::move(*final_prepared), [&](const auto &) { ++installations; }, lookup);
            require(installations == 1 && source_state.validated_plan().snapshot() == candidate->snapshot,
                "only existing admission owner installs exact source candidate once");
            rejects_source([&] { (void)source_state.prepare_source_revision(proposal(), lookup, {}); });
        }
        if (shared) {
            // Concrete QueryStage numeric view must remain anchored to the actual
            // selected snapshot; stale metadata cannot become a new authority.
            const auto selected = std::make_shared<const Materialization>(source);
            auto bytes = std::make_shared<std::vector<uint64_t>>();
            for (uint32_t bucket = 0; bucket < 5; ++bucket)
                bytes->push_back(selected->statistics.port_partitions.at({0,bucket}).stored_bytes);
            const AdaptiveShuffleStatistics observed{selected,0,bytes};
            const auto numeric = coalesce_shuffle_reads(plan,3,*selected,nullptr,60,nullptr,&proof,1,1,&observed);
            const auto expected = coalesce_shuffle_boundaries(*bytes,60,1);
            require(numeric && numeric->snapshot->plan().stages.back().shuffle_reads.front().boundaries == expected &&
                expected.size() > 2, "query-stage bucket statistics did not drive contiguous read boundaries");
            auto invalid_statistics = [&](AdaptiveShuffleStatistics invalid) {
                bool rejected = false;
                try { (void)coalesce_shuffle_reads(plan,3,*selected,nullptr,60,nullptr,&proof,1,1,&invalid); }
                catch (const std::exception &) { rejected = true; }
                require(rejected, "invalid query-stage statistics reached the numeric consumer");
            };
            auto foreign = observed;
            foreign.source = std::make_shared<const Materialization>(*selected);
            invalid_statistics(foreign);
            auto stale = std::make_shared<Materialization>(*selected);
            ++stale->generation;
            foreign.source = stale;
            invalid_statistics(foreign);
            foreign = observed; foreign.source.reset(); invalid_statistics(foreign);
            foreign = observed; foreign.bucket_bytes.reset(); invalid_statistics(foreign);
            foreign = observed; foreign.port = UINT32_MAX; invalid_statistics(foreign);
            auto incorrect = std::make_shared<std::vector<uint64_t>>(*bytes);
            ++incorrect->front();
            foreign = observed; foreign.bucket_bytes = incorrect; invalid_statistics(foreign);
            incorrect = std::make_shared<std::vector<uint64_t>>(*bytes);
            incorrect->pop_back();
            foreign = observed; foreign.bucket_bytes = incorrect; invalid_statistics(foreign);
        }
        auto revised = candidate->snapshot->plan();
        const auto &read = revised.stages.back().shuffle_reads.front();
        require(read.revision == 1 && read.boundaries == std::vector<uint32_t>({0,5}),
            "read-group revision did not preserve immutable bucket boundaries");
        require(encode_plan(plan,query) == wire,"candidate mutated its input plan");
        require(encode_plan(decode_plan(encode_plan(revised,query),query),query) == encode_plan(revised,query),
            "revised read-group wire roundtrip changed");
        const auto standalone = coalesce_shuffle_reads(plan,3,source);
        require(standalone && standalone->task_groups == candidate->task_groups &&
            same_adaptive_plan(standalone->plan,revised),"standalone and snapshot candidate task bindings differ");
        require(wire.rfind("LEMO_EXECUTION_PLAN 26\n",0) == 0 && wire.find("physical_read") == std::string::npos,
            "retired read descriptor or plan version emitted");
        for (uint32_t version = 18; version <= 24; ++version) {
            auto retired = wire;
            retired.replace(0,std::string("LEMO_EXECUTION_PLAN 26").size(),
                "LEMO_EXECUTION_PLAN " + std::to_string(version));
            bool rejected = false;
            try { (void)decode_plan(retired,query); }
            catch (const std::exception &error) {
                rejected = std::string(error.what()).find("recompile saved plan") != std::string::npos;
            }
            require(rejected,"obsolete saved plan did not require recompilation");
        }
        auto retired_field = wire;
        const auto stage_header = retired_field.find("stage 3\n");
        require(stage_header != std::string::npos,"missing read fixture Stage");
        retired_field.insert(stage_header+std::string("stage 3\n").size(),"physical_read 1 1 1 0 5 6 0 1 2 3 4 5\n");
        bool refused = false;
        try { (void)decode_plan(retired_field,query); } catch (const std::exception &) { refused = true; }
        require(refused,"current wire accepted a retired read descriptor");
        AdaptiveOptimizationOptions options; options.coalesce = false;
        require(!select_adaptive_plan(plan,3,source,nullptr,options),"disabled coalesce selected candidate");
        const auto revised_source = materialization(candidate->snapshot->plan());
        require(!coalesce_shuffle_reads(candidate->snapshot->plan(),3,revised_source),"Shuffle read revised twice");
        auto stale = source; stale.generation = 0;
        bool rejected = false;
        try { (void)coalesce_shuffle_reads(plan,3,stale); } catch (const std::exception &) { rejected = true; }
        require(rejected,"Shuffle read accepted unversioned materialization");
        auto incomplete = source;
        auto partial = std::make_shared<ResultManifest>(*incomplete.blocks.producers.back());
        partial->outputs.pop_back(); incomplete.blocks.producers.back() = std::move(partial);
        rejected = false;
        try { (void)coalesce_shuffle_reads(plan,3,incomplete); } catch (const std::exception &) { rejected = true; }
        require(rejected,"Shuffle read accepted incomplete selected materialization");
        if (shared) {
            auto partial_maps = plan;
            for (auto &task : partial_maps.stages.back().tasks) {
                task.inputs.front().shuffle->map_end = 1;
                auto remainder = task.inputs.front(); remainder.producer->task_id = 1;
                remainder.shuffle->map_begin = 1; remainder.shuffle->map_end = 3;
                task.inputs.push_back(remainder); task.input_ports.front().inputs.push_back(1);
            }
            validate_plan(partial_maps);
            const auto partial_candidate = coalesce_shuffle_reads(partial_maps,3,materialization(partial_maps));
            require(partial_candidate && partial_candidate->task_groups == candidate->task_groups,
                "complete shared map spans lost read-group coalescing");
        }
    }
}

void equivalent(DuckDBExecutor &db,const fs::path &result,const fs::path &a,const fs::path &b,const fs::path &right,bool duplicate_right=false) {
    const auto right_input=duplicate_right?"["+sql_string(right.string())+","+sql_string(right.string())+"]":sql_string(right.string());
    const auto reference="SELECT l.k, SUM(l.v)::DECIMAL(38,0) total FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"]) l JOIN read_parquet("+right_input+") r ON l.k=r.k GROUP BY l.k";
    const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
    require(db.query("("+reference+" EXCEPT ALL "+actual+") UNION ALL ("+actual+" EXCEPT ALL "+reference+")").rows==0,"distributed typed bag result differs from DuckDB");
}

// Fixed runtime fixture: two ports read disjoint pieces of one selected Exchange.
// This describes one test topology and performs no planning or optimization.
ExecutionPlan diamond_plan(const fs::path &a,const fs::path &b) {
    const LogicalSchema schema{{17,"k",{},true},{18,"v",{},true}};
    const TableDefinition source({a,b},schema);
    auto query=test::scan_query_fixture("diamond_source",source);query.native_blocks[0].output_schema=schema;
    PlanStage producer;producer.id=0;producer.native_fragment=test::fixed_task_fragment(query,{{"diamond_source",source}});
    require(producer.native_fragment->partitioning.scope==NativePartitionScope::RowLocal && producer.native_fragment->sources[0].port==1,
        "diamond producer lost scan proof or mapped input port");
    producer.exchanges={{20,0,ExchangeKind::Hash,3,17}};
    for(const auto &file:{a,b}) {
        PlanTask task;task.id=producer.tasks.size();task.inputs={{"file://"+file.string(),{}}};
        task.input_ports={{1,{0},PartitionReadKind::Source,0}};
        task.output_ports={{0,OutputLayout::Hash,3,0,17}};
        producer.tasks.push_back(task);
    }
    PlanStage consumer;consumer.id=1;
    consumer.native_fragment=test::fixed_task_fragment(test::diamond_query_fixture(source),{{"diamond_left",source},{"diamond_right",source}});
    require(consumer.native_fragment->partitioning.scope==NativePartitionScope::GroupedUnionLocal &&
        consumer.native_fragment->sources.size()==2 && consumer.native_fragment->sources[0].port==1 && consumer.native_fragment->sources[1].port==2,
        "diamond normalization or mapped source ports were not proved");
    for(uint32_t bucket=0;bucket<3;++bucket) {
        PlanTask task;task.id=bucket;
        for(uint32_t port=0;port<2;++port) {
            PlanInputPort read{port+1,{},PartitionReadKind::Shuffle,20};read.read_group=0;
            read.inputs.push_back(task.inputs.size());task.inputs.push_back({{},ProducerPartition{0,port,bucket,0}});
            task.input_ports.push_back(read);
        }
        task.output_ports={{0,OutputLayout::Single,1,0,0}};consumer.tasks.push_back(task);
    }
    ExecutionPlan plan;plan.stages={producer,consumer};plan.result_stage=1;plan.result_port=0;validate_plan(plan);return plan;
}
void diamond_execution(DuckDBExecutor &db,const fs::path &root,WorkerServer &server,
    const fs::path &a,const fs::path &b) {
    const auto diamond=diamond_plan(a,b);
    auto missing_group=diamond;missing_group.stages.back().tasks.front().input_ports.back().read_group.reset();
    bool rejected=false;try{validate_plan(missing_group);}catch(const std::exception &){rejected=true;}
    require(rejected,"incomplete cloned dependency accepted");
    require(diamond.stages[0].tasks.size()==2 && diamond.stages[1].tasks.size()==3 && diamond.stages[0].exchanges[0].buckets==3,
        "diamond changed Task count or three-bucket Exchange");
    for(unsigned fault=0;fault<8;++fault) {
        auto bad=diamond;auto &task=bad.stages[1].tasks[0];
        if(fault==0)task.input_ports[1].read_group=1;
        if(fault==1)task.input_ports[1].inputs.clear();
        if(fault==2)task.inputs[1].producer->task_id=0;
        if(fault==3)task.inputs[1].producer->partition=1;
        if(fault==4)task.input_ports[1].exchange=21;
        if(fault==5)task.input_ports[1].kind=PartitionReadKind::Gather;
        if(fault==6)task.input_ports.pop_back();
        if(fault==7)bad.stages[1].tasks[1].inputs=task.inputs;
        bool refused=false;try{validate_plan(bad);}catch(const std::exception &){refused=true;}
        require(refused,"diamond admitted mixed/incomplete/repeated grouped input");
    }
    const auto shared=std::find_if(diamond.stages.begin(),diamond.stages.end(),[](const auto &s){return s.id==0;});
    require(shared!=diamond.stages.end() && shared->tasks.size()==2,"diamond lost shared producer partitions");
    const auto wire=encode_plan(diamond,"diamond");
    require(encode_plan(decode_plan(wire,"diamond"),"diamond")==wire,"diamond roundtrip changed shared dependencies");
    for(bool loss:{false,true}) {
        bool removed=false;SchedulingHooks hooks;
        hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &id) {
            if(loss && id.stage_id!=shared->id && !removed) {
                const auto key=remote_task_key({id.query_id,shared->id,0,0});
                const auto output=root/"worker"/ "tmp" / ("session-" +server.incarnation())/"tasks"/key/"output";
                const auto &port=shared->tasks[0].output_ports[0];
                bool deleted=false;
                for(uint32_t partition=0;partition<port.buckets && !deleted;++partition) {
                    const auto path=output/output_file_name(port.port,partition);
                    if(fs::is_regular_file(path)) deleted=fs::remove(path);
                }
                require(deleted,"cannot remove nonempty shared diamond output");
                removed=true;
            }
            return true;
        };
        const auto job=root/(loss?"diamond-loss":"diamond");
        std::string query;
        {
            lemo::test::RegisteredCoordinator coordinator(job,{server.endpoint()},{},hooks);query=coordinator.query_id();
            const auto result=coordinator.execute(diamond);
            const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])";
            const auto expected="SELECT * FROM "+source+" WHERE k>=1 UNION ALL SELECT * FROM "+source+" WHERE k<=2";
            const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
            require(db.query("WITH actual AS MATERIALIZED ("+actual+"), expected AS MATERIALIZED ("+expected+") "
                "(SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL "
                "(SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)").rows==0,"diamond lost branch multiplicity or NULL semantics");
            size_t original=0,repaired=0;
            for(const auto &attempt:coordinator.attempts())if(attempt.identity.stage_id==shared->id) {
                if(attempt.identity.attempt_id==0)++original;
                else {require(attempt.identity.task_id==0 && attempt.identity.attempt_id==1,"shared loss recomputed an unaffected partition");++repaired;}
            }
            require(original==2 && repaired==(loss?1u:0u) && removed==loss,"shared producer was duplicated or repaired more than once");
        }
        require(!fs::exists(job/"execution.plan") && !fs::exists(job/"plan.txt") &&
            !fs::exists(job/"execution.context") && !fs::exists(job/"tasks"),
            "live execution persisted plan or recovery state");
    }
}

}
int main() {
    const auto root=fs::temp_directory_path()/("lemo-typed-execution-"+std::to_string(getpid()));
    try {
        fs::create_directories(root);
        const auto run_contract=[](const char *name,const auto &action) {
            try { action(); }
            catch(const std::exception &error) { throw std::runtime_error(std::string(name)+": "+error.what()); }
            std::cout << "PASS " << name << '\n';
        };
        run_contract("global_ntile_range_contract",[&]{global_ntile_range_contract(root);});
        run_contract("shuffle_read_contract",[&]{shuffle_read_contract(root);});
        run_contract("source_stage_observer_contract",[&]{source_stage_observer_contract(root);});
        run_contract("source_partition_spec_contract",[&]{source_partition_spec_contract(root);});
        // A 1536-map / 256-reducer boundary has 393216 dependency references.
        // Its legal Shuffle coverage must survive snapshot and wire admission.
        {
            auto large = native_fixture({root/"large-left.parquet"}, root/"large-right.parquet", 1536, 256);
            const auto snapshot = make_plan_snapshot(large, "large-shuffle");
            const auto wire = snapshot->wire();
            require(wire.size() > 8 * 1024 * 1024, "large fixture did not exercise the old byte boundary");
            require(encode_plan(decode_plan(wire, "large-shuffle"), "large-shuffle") == wire,
                "large Shuffle snapshot/wire roundtrip changed dependencies");
            large.stages.back().tasks.front().inputs.pop_back();
            large.stages.back().tasks.front().input_ports.front().inputs.pop_back();
            bool rejected = false;
            try { (void)make_plan_snapshot(std::move(large), "missing-large-input"); }
            catch (const std::exception &) { rejected = true; }
            require(rejected, "large Shuffle admission skipped input coverage validation");
        }
        {
            const LogicalSchema schema{{1,"v",{},false}};
            const TableDefinition source({root/"coverage-0.parquet",root/"coverage-1.parquet"},schema);
            auto query=test::scan_query_fixture("coverage_input",source);query.native_blocks.front().output_schema=schema;
            PlanStage producer;producer.id=0;producer.native_fragment=test::fixed_task_fragment(query,{{"coverage_input",source}});
            require(producer.native_fragment->partitioning.scope==NativePartitionScope::RowLocal,"coverage producer lost RowLocal proof");
            const auto source_port=producer.native_fragment->sources.at(0).port;
            for(uint32_t i=0;i<2;++i){PlanTask task;task.id=i;task.inputs={{"file://"+(root/("coverage-"+std::to_string(i)+".parquet")).string(),{}}};task.input_ports={{source_port,{0},PartitionReadKind::Source,0}};task.output_ports={{0,OutputLayout::Single,1,0,0}};producer.tasks.push_back(task);}
            NativeQueryWindow count;count.function="count_star";count.type={};count.end=NativeWindowBoundary::UnboundedFollowing;
            query.native_blocks.front().windows={count};
            BoundExpression reference{ExpressionKind::Scalar,{},false};reference.name="__lemo_native_window";reference.integer=1;
            query.native_blocks.front().projections.push_back({"n",std::make_shared<const BoundExpression>(reference)});
            query.native_blocks.front().output_schema.push_back({2,"n",{},false});
            PlanStage consumer;consumer.id=1;consumer.native_fragment=test::fixed_task_fragment(query,{{"coverage_input",source}});
            require(consumer.native_fragment->partitioning.scope==NativePartitionScope::Single,"coverage window lost complete-input proof");
            PlanTask task;task.inputs={{{},ProducerPartition{0,0,0,0}},{{},ProducerPartition{0,1,0,0}}};
            task.input_ports={{consumer.native_fragment->sources.at(0).port,{0,1},PartitionReadKind::Narrow,0}};
            task.output_ports={{0,OutputLayout::Single,1,0,0}};consumer.tasks={task};
            ExecutionPlan plan;plan.stages={producer,consumer};plan.result_stage=1;plan.result_port=0;validate_plan(plan);
            for (unsigned format : {1u, 18u, 31u, 65u}) {
                auto bad = plan;
                auto &fragment = *bad.stages.front().native_fragment;
                fragment.format_version = format;
                if (format == 1) {
                    fragment.partitioning = {};
                    validate_native_task_fragment(fragment);
                }
                std::string expected = "unsupported native fragment format/engine/build";
                if (format == 1) expected = "native Stage requires a partition contract";
                // Format65 is recognized, but a RowLocal scan cannot supply its ordered Join contract.
                if (format == 65) expected = "ordered Join mixed capabilities";
                bool rejected = false;
                try {
                    validate_plan(bad);
                } catch (const std::exception &error) {
                    if (std::string(error.what()).find(expected) == std::string::npos)
                        throw std::runtime_error("unexpected Stage fragment " + std::to_string(format) +
                            " rejection: " + error.what());
                    rejected = true;
                }
                require(rejected, "unsupported Stage fragment did not reach the expected validation boundary");
            }
            const auto encoded = encode_plan(plan,"retired-read");
            require(encoded.rfind("LEMO_EXECUTION_PLAN 26\n",0)==0 &&
                encoded.find("local_plan")==std::string::npos && encoded.find("task_plan")==std::string::npos &&
                encoded.find("SELECT * FROM input")==std::string::npos &&
                encoded.find("explicit_read_sets")==std::string::npos,"retired plan placeholders emitted");
            for(unsigned version=13;version<=25;++version) {
                auto old=encoded;old.replace(0,std::string("LEMO_EXECUTION_PLAN 26").size(),
                    "LEMO_EXECUTION_PLAN "+std::to_string(version));
                bool rejected=false;
                try {(void)decode_plan(old,"retired-read");}catch(const std::exception &){rejected=true;}
                require(rejected,"retired plan version accepted");
            }
            for (unsigned kind = 5; kind <= 8; ++kind) {
                auto bad = plan;
                bad.stages.front().tasks.front().input_ports.front().kind = static_cast<PartitionReadKind>(kind);
                bool rejected = false;
                try { validate_plan(bad); } catch (const std::exception &) { rejected = true; }
                require(rejected,"retired subset read accepted in memory");
                auto text = encoded;
                const auto port = text.find("input_port ");
                const auto value = text.find(' ',port + 11) + 1;
                text.replace(value,1,std::to_string(kind));
                rejected = false;
                try { (void)decode_plan(text,"retired-read"); } catch (const std::exception &) { rejected = true; }
                require(rejected,"retired subset read accepted by decoder");
            }
            for(unsigned fault=0;fault<3;++fault){auto bad=plan;auto &read=bad.stages.back().tasks[0];
                if(fault==0)read.input_ports[0].inputs.pop_back();
                else if(fault==1)read.input_ports[0].inputs.push_back(0);
                else read.inputs[1].producer->port=1;
                bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"complete Narrow matching proof accepted missing/duplicate/foreign output");
            }
        }
        { // Stop and join Worker services before removing their storage.
        DuckDBExecutor db((root/"fixture").string());
        const auto a=root/"a.parquet",b=root/"b.parquet",r=root/"r.parquet";
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,10),(1,20),(NULL,30),(2,NULL)) t(k,v)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,40),(2,50),(3,60)) t(k,v)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
        db.query("COPY (SELECT k::BIGINT k,v::BIGINT v FROM (VALUES (1,1),(1,2),(2,3),(NULL,4)) t(k,v)) TO "+sql_string(r.string())+" (FORMAT PARQUET)");
        WorkerServer server({"127.0.0.1",0},"127.0.0.1",root/"worker"); server.start();
        const auto native_plan=native_fixture({a,b},r);
        {
            const auto ordinary_wire = encode_plan(native_plan,"cache-plan");
            require(ordinary_wire.find("LEMO_EXECUTION_PLAN 26\n")==0,
                "an ordinary plan must keep its existing wire bytes");
            auto cached = native_plan;
            auto &input = cached.stages.front().tasks.front().inputs.front();
            require(!input.uri.empty() && !input.range && !input.producer,
                "cache plan fixture needs an ordinary unsplit source");
            input.uri.clear();
            input.cache = CachedPartitionRef{UINT64_C(4294967297),7};
            const auto wire = encode_plan(cached,"cache-plan");
            const auto decoded = decode_plan(wire,"cache-plan");
            require(decoded.stages.front().tasks.front().inputs.front().cache==input.cache &&
                encode_plan(decoded,"cache-plan")==wire,"cache partition reference lost its wire identity");
            auto mapped = cached;
            mapped.stages.front().tasks.front().inputs.front().parquet_read_schema =
                native_plan.stages.front().native_fragment->sources.front().schema;
            bool mapping_rejected = false;
            try { (void)validate_plan(mapped); }
            catch (const std::invalid_argument &) { mapping_rejected = true; }
            require(mapping_rejected,"cache source accepted a foreign Parquet field mapping");
            std::shared_ptr<const ExecutionPlanValidation> definition;
            PlanValidationReuse reuse;
            validate_plan_reusing(cached,{},definition,reuse);
            mapping_rejected = false;
            std::shared_ptr<const ExecutionPlanValidation> mapped_definition;
            try { (void)validate_plan_reusing(mapped,definition,mapped_definition,reuse); }
            catch (const std::invalid_argument &) { mapping_rejected = true; }
            require(mapping_rejected,"cache source reused a proof with a foreign Parquet field mapping");
            ++input.cache->partition;
            require(!execution_plan_matches_validation(cached,definition),
                "cached partition changes must invalidate the plan proof");
        }
        for (const bool corrupt : {false, true}) {
            const auto cache_root = root / (corrupt ? "cache-corruption" : "cache-loss");
            const auto worker_root = cache_root / "worker";
            WorkerServer cache_worker({"127.0.0.1",0},"127.0.0.1",worker_root);
            cache_worker.start();
            ClusterRegistry registry(60000,500,test::polling_worker_inventory);
            test::install_polling_worker_registration(registry,cache_worker);
            auto scheduler = std::make_shared<TaskSchedulerImpl>();
            ExecutionPlan scan;
            scan.partition_count = 1;
            scan.result_stage = native_plan.stages.front().id;
            scan.stages.push_back(native_plan.stages.front());
            auto &stage = scan.stages.front();
            stage.exchanges.clear();
            stage.tasks.resize(1);
            stage.tasks.front().output_ports = {{0,OutputLayout::Single,1,0,0}};
            auto cache = std::make_shared<DiskCacheGeneration>(1);
            test::MetadataCoordinator fill(cache_root/"fill",{},registry.scheduling(),scheduler);
            require(fill.execute_cache_fill(make_plan_snapshot(scan,fill.query_id()),*cache),
                "cache-loss fixture could not seal its partition");
            require(cache->storage_schema()==stage_output_schema(stage),
                "cache generation did not seal the native output schema");
            auto &input = stage.tasks.front().inputs.front();
            input.uri.clear();
            input.cache = CachedPartitionRef{cache->identity(),0};
            const auto run = [&](const fs::path &directory) {
                NetworkOptions options;
                options.max_consecutive_stage_attempts = 1;
                test::MetadataCoordinator reader(directory,options,registry.scheduling(),scheduler);
                CompiledQuery query(scan);
                query.cache_generations = {cache};
                return reader.execute_result(std::move(query).bind_execution(reader.query_id()),
                    QueryResultDelivery::LocalFile).artifact;
            };
            const auto result = run(cache_root/"hit");
            const auto expected = "SELECT * FROM read_parquet(" + sql_string(a.string()) + ")";
            const auto actual = "SELECT * FROM read_parquet(" + sql_string(result.string()) + ")";
            require(db.query("WITH e AS (" + expected + "), a AS (" + actual + ") "
                "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows == 0,
                "cached task input changed the source result bag");
            std::vector<fs::path> cache_files;
            for (const auto &entry : fs::recursive_directory_iterator(worker_root))
                if (entry.path().filename()=="data.parquet" && entry.is_regular_file())
                    cache_files.push_back(entry.path());
            require(cache_files.size()==1,"cache fault fixture needs one published data file");
            if (corrupt) {
                const auto permissions = fs::status(cache_files.front()).permissions();
                fs::permissions(cache_files.front(), fs::perms::owner_write, fs::perm_options::add);
                std::fstream file(cache_files.front(), std::ios::in | std::ios::out | std::ios::binary);
                char byte = 0;
                require(bool(file.get(byte)),"cannot read cache file before corruption");
                file.seekp(0);
                file.put(static_cast<char>(byte ^ 1));
                file.close();
                require(bool(file),"cannot corrupt the cached file in place");
                fs::permissions(cache_files.front(), permissions);
            } else {
                require(fs::remove(cache_files.front()),"cannot remove the sole cached data file");
            }
            bool classified = false;
            try { (void)run(cache_root/"failed-read"); }
            catch (const CachePartitionUnavailable &error) {
                classified = error.dispatched && error.generation==cache->identity() && error.partition==0;
            }
            require(classified && cache->retired() && !cache->statistics() && !cache->partition(0) && !cache->storage_schema(),
                "unreadable cache partition did not retire its exact sealed generation before retry exhaustion");
            require(cache->sealed_storage_schema()==stage_output_schema(stage),
                "retirement forgot the immutable layout of an already planned cache input");
            require(cache->release(),"retired cache generation retained its Worker registration");
        }
        {
            auto mapped=native_plan;const StorageSchema ids{{7,"k",{StorageTypeId::BigInt},true},{12,"v",{StorageTypeId::BigInt},true}};
            for(auto &stage:mapped.stages)for(auto &task:stage.tasks)for(auto &input:task.inputs)if(!input.producer)input.parquet_read_schema=ids;
            const auto wire=encode_plan(mapped,"mapped-schema");
            require(encode_plan(decode_plan(wire,"mapped-schema"),"mapped-schema")==wire,"mapped plan roundtrip lost read Schema");
            const auto snapshot=make_plan_snapshot(mapped,"mapped-schema");
            require(snapshot->sha256()!=make_plan_snapshot(native_plan,"mapped-schema")->sha256(),"read Schema missing from plan identity");
            const auto &stage=mapped.stages.front();const auto &task=stage.tasks.front();
            const auto bound=snapshot->task_base(stage.id,task.native_variant)->bind(task,{snapshot->query(),stage.id,task.id,0},"/mapped");
            require(bound.inputs.front().parquet_read_schema==ids && required_task_protocol(bound)==lemo::current_task_protocol,"plan binding dropped fixed field IDs");
            // Dispatch preparation omits only inputs that the Coordinator will
            // resolve. Compare the complete contract after supplying those slots.
            for (const auto &planned_stage : mapped.stages) for (const auto &planned_task : planned_stage.tasks) {
                const auto base = snapshot->task_base(planned_stage.id, planned_task.native_variant);
                for (uint32_t attempt : {0u, 3u}) {
                    const TaskIdentity identity{snapshot->query(), planned_stage.id, planned_task.id, attempt};
                    const auto full = base->bind(planned_task, identity, "/mapped");
                    auto pending = base->bind_without_inputs(planned_task, identity, "/mapped");
                    require(pending.inputs.empty() && pending.computation_base == base->computation() &&
                        pending.identity == identity && pending.output_directory == "/mapped",
                        "dispatch preparation constructed inputs or changed its identity/base");
                    if (!pending.input_ports.empty()) {
                        bool rejected = false;
                        try { validate_task_spec(pending); }
                        catch (const std::exception &error) {
                            rejected = std::string(error.what()).find("native input coverage/overlap") != std::string::npos;
                        }
                        require(rejected, "unresolved dispatch inputs passed complete Task validation");
                    }
                    pending.inputs = full.inputs;
                    require(encode_task_spec(pending) == encode_task_spec(full),
                        "dispatch preparation changed the remaining complete Task contract");
                }
            }
            // A source range and a typed empty slot retain the original full
            // binding behavior. They are not filled into the preparation shell.
            for (bool empty : {false, true}) {
                auto selected = task;
                selected.inputs.front().empty = empty;
                selected.inputs.front().uri = empty ? std::string{} : task.inputs.front().uri;
                selected.inputs.front().range = empty ? std::optional<ParquetReadRange>{} :
                    std::optional<ParquetReadRange>{ParquetReadRange{1, 3}};
                const auto base = snapshot->task_base(stage.id, selected.native_variant);
                const TaskIdentity identity{snapshot->query(), stage.id, selected.id, 1};
                const auto full = base->bind(selected, identity, "/mapped");
                const auto pending = base->bind_without_inputs(selected, identity, "/mapped");
                require(pending.inputs.empty() && full.inputs.front().empty == empty &&
                    full.inputs.front().uri == selected.inputs.front().uri &&
                    full.inputs.front().range == selected.inputs.front().range &&
                    full.inputs.front().parquet_read_schema == ids,
                    "source range/empty/read Schema contract changed during binding");
                validate_task_spec(full);
            }
            if(task.inputs.size()>1) {auto bad=mapped;bad.stages.front().tasks.front().inputs.back().parquet_read_schema.clear();
                bool rejected=false;try{validate_plan(bad);}catch(const std::exception &){rejected=true;}require(rejected,"mixed input mapping accepted");}
        }

        {
            const auto job=root/"blocked-plan-paths";
            WorkerServer isolated({"127.0.0.1",0},"127.0.0.1",root/"blocked-plan-worker");
            isolated.start();
            test::RegisteredCoordinator coordinator(job,{isolated.endpoint()});
            fs::create_directories(job/"execution.plan");
            fs::create_directories(job/"plan.txt");
            auto definition = CompiledQuery(native_plan).bind_execution(coordinator.query_id());
            equivalent(db,coordinator.execute_result(std::move(definition),QueryResultDelivery::LocalFile).artifact,a,b,r);
            require(fs::is_directory(job/"execution.plan") && fs::is_directory(job/"plan.txt"),
                "execution depended on local diagnostic plan paths");
        }
        {
            std::shared_ptr<const ExecutionPlanValidation> compiler_proof;
            PlanValidationReuse compiler_reuse;
            (void)validate_plan_reusing(native_plan,nullptr,compiler_proof,compiler_reuse);
            CompiledQuery compiled(native_plan);
            compiled.validation = compiler_proof;
            const auto adopted = std::move(compiled).bind_execution("compiled-proof").plan;
            require(adopted->validation_reuse().checked_stages==0,
                "first snapshot repeated compiler validation");
            const auto adopted_again=make_plan_snapshot_from_validation(native_plan,"compiled-proof",compiler_proof);
            require(adopted->task_base(native_plan.stages[0].id,0)==adopted_again->task_base(native_plan.stages[0].id,0),
                "compiler evidence did not retain immutable task bases");
            auto changed_binding=native_plan;
            changed_binding.stages.back().tasks.front().output_ports.front().port=127;
            bool stale_rejected=false;
            try {(void)make_plan_snapshot_from_validation(changed_binding,"compiled-proof",compiler_proof);}
            catch(const std::exception &) {stale_rejected=true;}
            require(stale_rejected,"compiler evidence authorized a changed invalid output");
            const auto base = make_plan_snapshot(native_plan,"validation-reuse");
            require(base->sha256()==fingerprint_bytes(encode_plan(native_plan,base->query())).sha256,
                "in-memory plan identity differs from canonical plan encoding");
            const auto concurrent=make_plan_snapshot(native_plan,"concurrent-identity");
            auto first=std::async(std::launch::async,[concurrent] { return concurrent->sha256(); });
            auto second=std::async(std::launch::async,[concurrent] { return concurrent->sha256(); });
            require(first.get()==second.get() && concurrent->sha256()==
                fingerprint_bytes(encode_plan(native_plan,concurrent->query())).sha256,
                "concurrent access changed the immutable plan identity");
            require(describe_plan(*base)==describe_plan(native_plan),"shared description changed plan text");
            const auto compute=base->task_base(native_plan.stages[0].id,0);
            auto first_binding=compute->bind(native_plan.stages[0].tasks[0],
                {base->query(),native_plan.stages[0].id,0,0},"/first");
            auto second_binding=compute->bind(native_plan.stages[0].tasks[1],
                {base->query(),native_plan.stages[0].id,1,0},"/second");
            require(first_binding.computation_base==second_binding.computation_base &&
                !first_binding.native_fragment,"read-only consumers copied the computation");
            second_binding.inputs[0].uri="file:///replacement";
            require(first_binding.inputs[0].uri!=second_binding.inputs[0].uri,"Task bindings share mutable state");
            auto caller=native_plan;
            const auto isolated=make_plan_snapshot(caller,"caller-isolation");
            caller.stages[0].native_fragment->payload[0]^=1;
            require(isolated->plan().stages[0].native_fragment->payload==native_plan.stages[0].native_fragment->payload,
                "snapshot aliases caller-mutable computation");
            const auto *digest_address=&base->sha256();
            require(&base->sha256()==digest_address,"immutable plan identity was not retained");
            require(make_plan_snapshot(native_plan,"different-query")->sha256()!=base->sha256(),
                "plan identity lost its query binding");
            // Both branch producers are independently reusable. A changed
            // producer must invalidate its unchanged Join/aggregate consumers.
            auto invalid = native_plan;
            ++invalid.stages[0].exchanges[0].buckets;
            for (auto &task : invalid.stages[0].tasks) ++task.output_ports[0].buckets;
            bool rejected = false;
            try { (void)make_plan_snapshot(invalid,"validation-reuse",base); }
            catch (const std::exception &) { rejected = true; }
            require(rejected,"producer domain change reused stale consumer coverage");
            auto changed = native_plan;
            changed.stages[0].tasks[0].inputs[0].uri += ".replacement";
            const auto revised = make_plan_snapshot(changed,"validation-reuse",base);
            validate_plan(revised->plan());
            require(revised->task_base(native_plan.stages[0].id,0)==compute,
                "Task binding revision rebuilt identical computation");
            auto altered=changed;
            auto &fragment=*altered.stages[0].native_fragment;
            fragment.payload[0]^=1; // leaf payload is opaque until Worker restore.
            const auto replacement=make_plan_snapshot(altered,"validation-reuse",revised);
            require(replacement->task_base(native_plan.stages[0].id,0)!=compute &&
                task_native_fragment(first_binding)->payload==native_plan.stages[0].native_fragment->payload,
                "new computation changed an in-flight immutable base");
            require(revised->validation_reuse().reused_stages == 1 &&
                revised->validation_reuse().checked_stages == 3,
                "Stage proof invalidation did not follow the upstream closure");
            const auto survivor = make_plan_snapshot(changed,"validation-reuse",revised);
            require(survivor->validation_reuse().checked_stages == 0,
                "new valid revision did not publish reusable evidence");
            bool wrong_query = false;
            try { (void)make_plan_snapshot(changed,"another-query",base); }
            catch (const std::exception &) { wrong_query = true; }
            require(wrong_query,"validation reuse accepted another query's base");
        }

        {
            test::RegisteredCoordinator coordinator(root/"wrong-definition",{server.endpoint()});
            bool refused=false;
            try { (void)coordinator.execute_result(CompiledQuery(native_plan).bind_execution("foreign-query"),
                QueryResultDelivery::LocalFile); }
            catch (const std::exception &) { refused=true; }
            require(refused && coordinator.attempts().empty(),"foreign immutable definition reached dispatch");
        }
        {
            auto writing = native_plan;
            const auto result = std::find_if(writing.stages.begin(), writing.stages.end(),
                [&](const auto &stage) { return stage.id == writing.result_stage; });
            require(result != writing.stages.end(), "table fixture result missing");
            plan_table_output(writing, logical_scalar_schema(stage_output_schema(*result, writing.result_port)));
            auto partitioned = writing;
            auto &partitioned_stage = *std::find_if(partitioned.stages.begin(), partitioned.stages.end(),
                [&](const auto &stage) { return stage.id == partitioned.result_stage; });
            auto &output = *partitioned_stage.table_output;
            const auto field = std::find_if(output.schema.begin(), output.schema.end(),
                [](const auto &column) { return column.type.kind == LogicalTypeId::BigInt; });
            require(field != output.schema.end(), "partitioned table fixture requires a BIGINT column");
            output.destination = "/warehouse/table/data/partition-plan";
            output.partition_spec = IcebergWritePartitionSpec{7, field->id, 1000, field->name, "identity"};
            const auto encoded = encode_plan(partitioned, "partition-plan");
            const auto restored = make_plan_snapshot(decode_plan(encoded, "partition-plan"), "partition-plan");
            const auto restored_stage = std::find_if(restored->plan().stages.begin(), restored->plan().stages.end(),
                [&](const auto &stage) { return stage.id == partitioned_stage.id; });
            require(restored_stage != restored->plan().stages.end() && !restored_stage->tasks.empty(),
                    "saved plan lost the partitioned stage");
            const auto &task = restored_stage->tasks.front();
            const auto bound = restored->task_base(restored_stage->id, task.native_variant)->bind(
                task, {"partition-plan", restored_stage->id, task.id, 0}, "/partition-plan");
            require(bound.table_output && bound.table_output->partition_spec == output.partition_spec &&
                    required_task_protocol(bound) == lemo::current_task_protocol,
                    "saved plan lost the fixed partition specification before task binding");
            auto redirected = restored->plan();
            auto &redirected_output = *std::find_if(redirected.stages.begin(), redirected.stages.end(),
                [&](const auto &stage) { return stage.id == restored_stage->id; })->table_output;
            redirected_output.destination = "/warehouse/table/data/another-operation";
            const auto revised = make_plan_snapshot(std::move(redirected), "partition-plan", restored);
            const auto next_base = revised->task_base(restored_stage->id, task.native_variant);
            const auto next_task = next_base->bind(task, {"partition-plan", restored_stage->id, task.id, 0}, "/partition-plan");
            require(next_base != restored->task_base(restored_stage->id, task.native_variant) &&
                    next_task.table_output && next_task.table_output->destination == "/warehouse/table/data/another-operation" &&
                    bound.table_output->destination == "/warehouse/table/data/partition-plan",
                    "snapshot reused a stale table action or changed an in-flight binding");
            auto missing_spec = encoded;
            const auto spec_line = missing_spec.find("\npartition_spec 1 ");
            require(spec_line != std::string::npos, "saved plan did not encode its fixed specification");
            missing_spec.replace(spec_line, missing_spec.find('\n', spec_line + 1) - spec_line,
                                 "\npartition_spec 0");
            bool rejected_missing_spec = false;
            try { (void)decode_plan(missing_spec, "partition-plan"); }
            catch (const std::exception &error) {
                rejected_missing_spec = std::string_view(error.what()).find(
                    "saved plan version requires a fixed partition specification") != std::string_view::npos;
            }
            require(rejected_missing_spec, "specification-bearing plan accepted a missing specification");

            output.partition_spec.reset();
            output.identity_partition_source = field->id;
            const auto legacy = encode_plan(partitioned, "partition-plan");
            require(legacy.find("\npartition_spec ") == std::string::npos &&
                    encode_plan(decode_plan(legacy, "partition-plan"), "partition-plan") == legacy,
                    "legacy identity partition plan changed during restore");
            const auto job = root / "table-memory-handoff";
            lemo::test::RegisteredCoordinator coordinator(job, {server.endpoint()});
            const auto selected = coordinator.execute_table(make_plan_snapshot(std::move(writing),coordinator.query_id()));
            require(!selected.empty(), "memory table handoff lost outputs");
            for (const auto &manifest : selected) {
                require(is_table_output(manifest) && manifest.outputs.size() == 1,
                    "memory table handoff changed output contract");
                const auto &file = manifest.outputs.front();
                require(file.path.parent_path() == job / "table-output" &&
                    fs::file_size(file.path) == file.bytes, "memory table handoff lost data");
            }
            for (const auto *name : {"terminal.intent", "publication.receipt", "table-selected.tmp", "table-output/selected.txt"})
                require(!fs::exists(job / name), "table handoff persisted control state");
            for (const auto &entry : fs::directory_iterator(job / "table-output"))
                require(entry.path().extension() == ".parquet", "table handoff wrote a redundant manifest");
            require(!coordinator.request_cancel(), "cancel reversed completed table handoff");
            require(coordinator.request_cancel(true), "precommit cancellation no longer accepted");
            const auto cancelled_job = root / "table-cancelled-handoff";
            lemo::test::RegisteredCoordinator cancelled(cancelled_job, {server.endpoint()});
            require(cancelled.request_cancel(), "table precancel rejected");
            bool rejected = false;
            try { (void)cancelled.execute_table(writing); } catch (const Cancelled &) { rejected = true; }
            require(rejected && !fs::exists(cancelled_job / "terminal.intent") &&
                !fs::exists(cancelled_job / "table-output"), "cancelled table handoff wrote control state or data");
        }

        for (bool loss:{false,true}) {
            const auto job=root/(loss?"loss":"normal"); bool removed=false;
            SchedulingHooks hooks;
            if (loss) hooks.reserve=[&](const SchedulingWorker &,const TaskIdentity &id) {
                if(id.stage_id==2 && !removed) {
                    const auto key=remote_task_key({id.query_id,0,0,0});
                    const auto output=root/"worker"/ "tmp" / ("session-" +server.incarnation())/"tasks"/key/"output";
                    const auto &port=native_plan.stages[0].tasks[0].output_ports[0];
                    bool deleted=false;
                    for(uint32_t partition=0;partition<port.buckets && !deleted;++partition) {
                        const auto path=output/output_file_name(port.port,partition);
                        if(fs::is_regular_file(path)) deleted=fs::remove(path);
                    }
                    require(deleted,"cannot remove nonempty typed shuffle output");
                    require(!fs::exists(job/"mirror"),"typed shuffle retained a Master mirror"); removed=true;
                }
                return true;
            };
            std::string query;
            {
                lemo::test::RegisteredCoordinator coordinator(job,{server.endpoint()},{},hooks); query=coordinator.query_id();
                equivalent(db,coordinator.execute(native_plan),a,b,r);
                if(loss) {
                    bool repaired=false;
                    for(const auto &attempt:coordinator.attempts()) repaired|=attempt.identity.stage_id==0 && attempt.identity.task_id==0 && attempt.identity.attempt_id==1;
                    require(removed && repaired,"typed producer was not recomputed from the in-memory task graph");
                }
            }
            require(!fs::exists(job/"execution.plan") && !fs::exists(job/"plan.txt") &&
                !fs::exists(job/"execution.context") && !fs::exists(job/"tasks") &&
                fs::is_regular_file(job/"result.parquet"),"typed query persisted a plan or lost its result");
        }
        diamond_execution(db,root,server,a,b);
        }
        fs::remove_all(root);
        std::cout << "PASS native typed execution, missing output repair and shared diamond dependencies\n";
        return 0;
    } catch(const std::exception &e) {std::cerr<<e.what()<<" root="<<root<<'\n';return 1;}
}
