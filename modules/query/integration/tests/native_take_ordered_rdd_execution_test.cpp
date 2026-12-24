#include "../../../../tests/support/semantic_call_site.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include <cstdlib>
#include "lemo/master/task_scheduler.hpp"
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../execution/tests/native_query_services_fixture.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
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
#include <map>
#include <set>
#include <unordered_set>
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
template<class F> void rejects(F action,const std::string &message) {
    try { action(); } catch (const std::exception &error) {
        if(std::string(error.what()).find(message)!=std::string::npos)return;throw;
    }
    throw std::runtime_error("expected unsupported/invalid Limit boundary to reject");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"lemo-take-ordered-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Limit fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Limit fixture retained: "<<path<<'\n';
    }
};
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
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Limit fixture has no hints"); }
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
enum class Consumer { None, Filter, Aliases, Chain, DropKeys };
struct Case {
    int32_t upper,offset;
    bool descending=false,offset_first=false;
    int projection=0;
    Consumer consumer=Consumer::None;
};
struct Built {
    NativeRDDExecution execution;
    bool owner_closed = false;
    std::weak_ptr<NativePlanningRuntime> runtime;
    Case scenario;
    size_t source_parts;
};
Built compile(const TableDefinition &fixed,Case scenario,size_t source_parts,bool owner_call=false) {
    if (!owner_call) {
        e::PlanningHeapHost host; std::optional<Built> result;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto binding = util::ThreadContext::bind_root();
            result.emplace(compile(fixed, scenario, source_parts, true));
        });
        host.collect(); host.close(); result->owner_closed = true;
        return std::move(*result);
    }
    auto access = e::CurrentAccess::get();
    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_owner=NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_owner.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    if(scenario.consumer==Consumer::Chain)
        conf->set_conf_string("spark.sql.optimizer.excludedRules",
            conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.LimitPushDown"
            ",org.apache.spark.sql.catalyst.optimizer.CollapseProject,org.apache.spark.sql.catalyst.optimizer.RemoveRedundantAliases"
            ",org.apache.spark.sql.catalyst.optimizer.RemoveNoopOperators");
    auto session=NativeReadSession::create(access,connection_owner,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,NativeReadSessionOptions{});
    auto query=test::scan_query_fixture("orders",fixed);
    test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},NativeFixedSplitProvider::make(access,std::tuple{splits},
        [](e::PlanningOwnerAccess &,const std::tuple<Borrow<SplitCounter>> &capture,p::SourcePartitionDomain domain) {
        auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    auto logical=build_catalyst_query(*connection,query,provider);
    CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(logical->output()));
    c::SortOrder::Ordering order;
    for(const auto &attribute:logical->output())order.push_back(compiler.bind_order(make<c::SortOrder>(
        attribute,scenario.descending?c::SortDirection::descending():c::SortDirection::ascending(),
        scenario.descending?c::NullOrdering::nulls_last():c::NullOrdering::nulls_first())));
    logical=make<c::Sort>(std::move(order),true,logical);
    if(scenario.projection) {
        const auto output=logical->output();
        c::Project::ProjectList projection{make<c::Alias>(output[1],"duplicate")};
        if(scenario.projection==1)projection.push_back(make<c::Alias>(output[0],"duplicate"));
        else projection.push_back(make<c::Alias>(make<c::IsNull>(output[1]),"duplicate"));
        logical=make<c::Project>(std::move(projection),logical);
    }
    const auto integer=[](int32_t value){return make<c::Literal>(d::Value::INTEGER(value));};
    // Limit then Offset preserves the actual upper field rather than adding
    // offset for a second time. Both logical orders retain the same upper bound.
    if(scenario.offset_first) {
        logical=make<c::Offset>(integer(scenario.offset),logical);
        logical=c::Limit::apply(integer(scenario.upper-scenario.offset),logical);
    } else {
        if(scenario.upper>0)logical=c::Limit::apply(integer(scenario.upper),logical);
        if(scenario.offset>0)logical=make<c::Offset>(integer(scenario.offset),logical);
    }
    if(scenario.consumer!=Consumer::None) {
        // A real Filter remains above the Limit/Offset barrier. Project directly
        // above Limit may legally move below it and would not test a consumer.
        logical=make<c::Filter>(make<c::IsNull>(logical->output()[1]),logical);
        const auto output=logical->output();
        if(scenario.consumer==Consumer::Aliases || scenario.consumer==Consumer::Chain) {
            logical=make<c::Project>(c::Project::ProjectList{
                make<c::Alias>(output[1],"duplicate"),make<c::Alias>(output[0],"duplicate"),
                make<c::Alias>(output[0],"again")},logical);
            if(scenario.consumer==Consumer::Chain) {
                const auto first=logical->output();
                logical=make<c::Project>(c::Project::ProjectList{
                    make<c::Alias>(first[2],"duplicate"),make<c::Alias>(first[0],"duplicate"),
                    make<c::Alias>(first[1],"duplicate")},logical);
            }
        } else if(scenario.consumer==Consumer::DropKeys) {
            logical=make<c::Project>(c::Project::ProjectList{
                make<c::Alias>(output[1],"payload"),
                make<c::Alias>(make<c::IsNull>(output[1]),"nullish")},logical);
        }
    }
    auto qe=session->execute_plan(logical);
    const auto view=qe->to_rdd();
    const auto before_export = services->compilations;
    const auto wrapper=e::export_execution_rdd(view);
    check(services->compilations == before_export,
        "execution export changed the supported direct-compute owner seal count");
    const auto native=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    check(bool(wrapper),"TopK did not use QueryExecution/SQLExecutionRDD");
    auto root=native;
    check(bool(root),"TopK result is not its actual native RDD");
    NativeBatchPlanningRDD::Ptr phase=root;size_t consumers=0;
    while(const auto narrow=cast<NativeNarrowPlanningRDD>(phase)) {
        check(bool(cast<e::ProjectExec>(narrow->region())) ||
            bool(cast<e::FilterExec>(narrow->region())),"TopK consumer acquired another operator family");
        ++consumers;phase=narrow->parent();
    }
    check(scenario.consumer==Consumer::None?consumers==0:consumers>=
        (scenario.consumer==Consumer::Chain?3U:scenario.consumer==Consumer::Filter?1U:2U),
        "actual P/F consumer disappeared below TopK during optional rewriting");
    if(scenario.consumer==Consumer::DropKeys)check(root->region()->output_ordering().empty(),
        "dropped first ordering key still advertises a qualified ordering");
    else if(scenario.consumer!=Consumer::None)check(root->region()->output_ordering().size()==2,
        "ordered TopK P/F consumer lost the complete visible key ordering");
    const auto final=cast<NativeTakeOrderedPlanningRDD>(phase);
    check(final && final->phase_binding()->scope()==NativeTakeOrderedScope::Final,"SpecialLimits did not select actual TopK Final");
    const auto selected=cast<e::TakeOrderedAndProjectExec>(final->region());
    check(selected && selected->limit()==scenario.upper && selected->offset()==scenario.offset && !selected->sort_order().empty(),
        "TopK selected bounds/public ordering changed");
    final->phase_binding()->validate(*selected,*final->parent());
    check(final->get_num_partitions()==1,"TopK Final lost complete Single domain");
    NativeBatchPlanningRDD::Ptr current=final->parent();
    if(source_parts>1) {
        const auto shuffle=cast<NativeShuffledPlanningRDD>(current);
        check(shuffle && shuffle->take_ordered_origin() && shuffle->take_ordered_origin()->fast_equals(*selected) &&
            shuffle->partition_specs().size()==1 && shuffle->handle()->num_partitions()==1 &&
            !cast<e::exchange::ShuffleExchangeExec>(shuffle->region()),
            "TopK lost actual internal Single Shuffle or invented Exchange PP");
        current=shuffle->parent();
        if(scenario.upper>0) {
            const auto candidate=cast<NativeTakeOrderedPlanningRDD>(current);
            check(candidate && candidate->phase_binding()->scope()==NativeTakeOrderedScope::Candidate &&
                candidate->phase_binding()->count()==std::optional<uint64_t>(uint64_t(scenario.upper)) &&
                candidate->phase_binding()->skip()==0 && candidate->get_num_partitions()==int32_t(source_parts),
                "TopK candidate repeated offset or lost parent partitions");
            candidate->phase_binding()->validate(*selected,*candidate->parent());
            const auto layout=prepare_native_rdd_output_layout(candidate);
            for(size_t i=0;i<layout->business_attributes().size();++i)
                check(layout->business_attributes()[i]->fast_equals(*selected->child()->output()[i]),
                    "TopK Candidate changed actual child output occurrence");
            check(layout->business_attributes().size()==selected->child()->output().size() &&
                layout->business_attributes()[0]->expr_id()==selected->child()->output()[0]->expr_id() &&
                prepare_native_rdd_output_schema(*candidate)==shuffle->input_schema(),
                "TopK Candidate projected away its complete child payload/order keys");
            current=candidate->parent();
        }
    } else check(!cast<NativeTakeOrderedPlanningRDD>(current) &&
        !cast<NativeShuffledPlanningRDD>(current),"single TopK invented candidate/Shuffle");
    check(selected != final->phase_binding()->actual() && selected->child() == current->region(),
        "TopK must retain a distinct execution root over its actual detached input");
    while(const auto narrow=cast<NativeNarrowPlanningRDD>(current))current=narrow->parent();
    const auto source=cast<NativeDataSourcePlanningRDD>(current);
    check(source && size_t(source->get_num_partitions())==source_parts && splits->value==1,"TopK lost/resplit actual fixed source domain");
    const auto root_output=root->region()->output();
    StorageSchema storage{{101,"pg_key",encode_duckdb_storage_type(root_output[0]->data_type()),true},
        {109,"pg_value",encode_duckdb_storage_type(root_output[1]->data_type()),true}};
    if(root_output.size()==3)storage.push_back({117,"pg_extra",encode_duckdb_storage_type(root_output[2]->data_type()),true});
    auto execution=lower_native_rdd_execution(view,{p::PlanId(160),0},p::SessionId(161),storage);
    check(services->compilation_thread == std::this_thread::get_id(), "native EP compilation escaped the planning owner");
    const auto stages=source_parts>1?2U:1U;
    check(execution.query.validation && validate_plan(execution.query).size()==stages && execution.query.stages.size()==stages,
        "TopK candidate/final acquired ordinary-operator materialization");
    if(scenario.consumer==Consumer::None)check(execution.public_schema.fields.size()==2 && execution.output_expr_ids.size()==2 &&
        execution.public_schema.fields[0].name==(scenario.projection?"duplicate":"key") &&
        execution.public_schema.fields[1].name==(scenario.projection?"duplicate":"value") &&
        execution.output_expr_ids[0]!=execution.output_expr_ids[1],"TopK lost public duplicate labels/ExprIds");
    else {
        check(execution.public_schema.fields.size()==root_output.size() && execution.output_expr_ids.size()==root_output.size(),
            "TopK consumer lost its actual public width");
        std::unordered_set<c::ExprId,c::ExprIdHash> output_ids;
        for(size_t i=0;i<root_output.size();++i) {
            check(execution.public_schema.fields[i].name==root_output[i]->name() &&
                execution.output_expr_ids[i]==root_output[i]->expr_id(),"TopK consumer lost its actual public occurrence");
            output_ids.insert(root_output[i]->expr_id());
        }
        check(output_ids.size()==root_output.size(),"TopK consumer collapsed duplicate-value public ExprIds");
    }
    for(const auto &stage:execution.query.stages) {
        const bool final_stage=stage.id==execution.query.result_stage;
        check(stage.tasks.size()==(final_stage?1U:source_parts),"TopK changed actual Task domain");
        if(!final_stage)check(stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Gather,
            "TopK internal Gather lost its actual output port");
        for(const auto &task:stage.tasks) {
            // The Stage holds a region envelope. Resolve each Task variant's
            // actual output computation through the same port accessor as Worker.
            const auto output=native_output_fragment(plan_native_fragment(stage,task),final_stage?0:stage.exchanges[0].port);
            if(final_stage && scenario.consumer!=Consumer::None) {
                std::vector<NativeTaskFragment> topns;
                const auto collect=[&](const auto &self,const NativeTaskFragment &fragment)->void {
                    if(fragment.topn)topns.push_back(fragment);
                    if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)self(self,node.fragment);
                };
                collect(collect,plan_native_fragment(stage,task));
                check(topns.size()==1 && topns[0].topn->role==NativeTopNRole::Global &&
                    topns[0].topn->limit==uint64_t(scenario.upper-scenario.offset) &&
                    topns[0].topn->offset==uint64_t(scenario.offset) &&
                    topns[0].output_schema.size()==selected->output().size(),
                    "P/F consumer changed the unique actual Global TopN computation");
                check(output.output_schema==storage,"P/F consumer lost its actual output schema");
                continue;
            }
            check(output.topn && output.topn->role==(final_stage?NativeTopNRole::Global:NativeTopNRole::Local) &&
                output.topn->limit==uint64_t(final_stage?scenario.upper-scenario.offset:scenario.upper) &&
                output.topn->offset==uint64_t(final_stage?scenario.offset:0),
                "TopK actual fragment Role/bounds changed");
            if(!final_stage)check(output.output_schema.size()==selected->child()->output().size(),
                "TopK internal Gather lost full child Candidate output");
            else check(output.output_schema==storage,"TopK Final lost actual projection storage");
        }
    }
    return {std::move(execution),false,runtime,scenario,source_parts};
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT),(1,10),(2,NULL),(3,30),(4,40),(1,10))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (5::BIGINT,50::BIGINT),(6,NULL),(7,70),(NULL,NULL))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto single=discover_parquet_table({a}),multi=discover_parquet_table({a,b,a});
    std::vector<Built> plans;
    for(const auto &input:std::vector<std::pair<TableDefinition,size_t>>{{single,1},{multi,3}})
        for(bool descending:{false,true})for(bool offset_first:{false,true})for(int projection:{0,1,2})
            plans.push_back(compile(input.first,{6,2,descending,offset_first,projection},input.second));
    const auto original_count=plans.size();check(original_count==24,"original TopK matrix changed");
    for(const auto &input:std::vector<std::pair<TableDefinition,size_t>>{{single,1},{multi,3}})
        for(const auto &scenario:std::vector<Case>{
                {9,1,false,true,0,Consumer::Filter},
                {9,1,true,false,0,Consumer::Aliases},
                // This direct LimitAndOffset shape remains a TopK candidate
                // when the optional LimitPushDown rewrite is disabled.
                {9,1,false,false,0,Consumer::Chain},
                {9,1,false,false,0,Consumer::DropKeys},
                {110,100,false,true,0,Consumer::Filter}})
            try { plans.push_back(compile(input.first,scenario,input.second)); }
            catch(const std::exception &error) {
                throw std::runtime_error("TopK consumer construction parts="+std::to_string(input.second)+
                    " kind="+std::to_string(int(scenario.consumer))+" offset="+std::to_string(scenario.offset)+": "+error.what());
            }
    for(const auto &built:plans)check(built.owner_closed && built.runtime.expired(),
        "TopK EP retained Session/runtime/fixed-source owners");
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    std::vector<size_t> executions;
    for(size_t index=0;index<plans.size();++index)executions.push_back(index);
    executions.push_back(0);executions.push_back(original_count); // Replay both original and consumer EPs.
    for(size_t iteration=0;iteration<executions.size();++iteration) {
        const auto &built=plans.at(executions[iteration]);const auto scenario=built.scenario;
        const auto all="read_parquet(["+sql_string(a.string())+(built.source_parts>1?","+sql_string(b.string())+","+sql_string(a.string()):"")+"])";
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        const bool third=scenario.consumer==Consumer::Aliases || scenario.consumer==Consumer::Chain;
        const auto actual=std::string("SELECT pg_key AS x,pg_value AS y")+(third?",pg_extra AS z":"")+
            " FROM read_parquet("+sql_string(result.string())+")";
        const auto direction=scenario.descending?" DESC NULLS LAST":" ASC NULLS FIRST";
        const auto ordered="SELECT * FROM "+all+" ORDER BY key"+direction+",value"+direction+
            " LIMIT "+std::to_string(scenario.upper-scenario.offset)+" OFFSET "+std::to_string(scenario.offset);
        const auto projection=scenario.projection==0?"key AS x,value AS y":scenario.projection==1?
            "value AS x,key AS y":"value AS x,(value IS NULL) AS y";
        std::string expected="SELECT "+std::string(projection)+" FROM ("+ordered+")";
        if(scenario.consumer!=Consumer::None) {
            const auto selected=expected;
            const auto output=scenario.consumer==Consumer::Aliases?"t.y AS x,t.x AS y,t.x AS z":
                scenario.consumer==Consumer::Chain?"t.x AS x,t.y AS y,t.x AS z":
                scenario.consumer==Consumer::DropKeys?"t.y AS x,(t.y IS NULL) AS y":"t.x AS x,t.y AS y";
            expected="SELECT "+std::string(output)+" FROM ("+selected+")t WHERE t.y IS NULL";
        }
        // row_number() captures the published sequence before any relational
        // comparison. Equal sort ties have identical complete child payloads.
        if(scenario.consumer==Consumer::DropKeys)
            check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") "
                "SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL "
                "(SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows==0,
                "TopK consumer without declared ordering changed the exact result bag");
        else check(oracle.query("WITH e AS (SELECT row_number() OVER () AS n,* FROM ("+expected+")),"
                "a AS (SELECT row_number() OVER () AS n,* FROM ("+actual+")) "
                "SELECT * FROM e FULL JOIN a USING(n) WHERE e.n IS NULL OR a.n IS NULL OR "
                "e.x IS DISTINCT FROM a.x OR e.y IS DISTINCT FROM a.y"+
                (third?std::string(" OR e.z IS DISTINCT FROM a.z"):std::string{})).rows==0,
                "actual TopK full result/sequence differs from independent DuckDB order/slice/project");
        if(scenario.offset==100)check(oracle.query(actual).rows==0,
            "positive-domain TopK with offset beyond actual rows did not publish an empty result");
        std::map<uint32_t,std::set<uint32_t>> selected;size_t attempts=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++attempts;selected[attempt.identity.stage_id].insert(attempt.identity.task_id);
        }
        check(selected.size()==built.execution.query.stages.size() && attempts==(built.source_parts>1?4U:1U),
            "TopK selected Task/Attempt domain changed");
        for(const auto &stage:built.execution.query.stages) {
            check(selected[stage.id].size()==stage.tasks.size(),"TopK selected Task count differs");
            for(const auto &task:stage.tasks)check(selected[stage.id].count(task.id)==1,"TopK selected wrong Task identity");
        }
    }
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto binding=util::ThreadContext::bind_root();Directory directory;run(directory);directory.success=true;
        std::cout<<"Native actual TakeOrderedAndProject default Session/two-Worker phases and replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
