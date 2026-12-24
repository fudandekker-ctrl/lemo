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
        auto text=(fs::temp_directory_path()/"lemo-collect-limit-rdd-ep-XXXXXX").string();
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
struct Case {
    int32_t upper,offset;
    bool ordered=false,optimizations_off=false,duplicate_labels=false,offset_first=false;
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
    if(scenario.optimizations_off)
        conf->set_conf_string("spark.sql.optimizer.excludedRules",
            conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.LimitPushDown");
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
    if(scenario.ordered) {
        check(source_parts==1,"ordered Collect fixture requires an actual single source partition");
        CatalystExpressionCompiler compiler(*connection,c::AttributeSeq(logical->output()));
        c::SortOrder::Ordering order;
        for(const auto &attribute:logical->output())order.push_back(compiler.bind_order(make<c::SortOrder>(
            attribute,c::SortDirection::ascending(),c::NullOrdering::nulls_first())));
        logical=make<c::Sort>(std::move(order),false,logical);
    }
    if(scenario.duplicate_labels) {
        const auto output=logical->output();
        logical=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(output[0],"duplicate"),make<c::Alias>(output[1],"duplicate")},logical);
    }
    const auto integer=[](int32_t value){return make<c::Literal>(d::Value::INTEGER(value));};
    // Limit then Offset preserves the actual upper field rather than adding
    // offset for a second time. Offset-only selects CollectLimit(-1,offset).
    if(scenario.offset_first) {
        logical=make<c::Offset>(integer(scenario.offset),logical);
        logical=c::Limit::apply(integer(scenario.upper-scenario.offset),logical);
    } else {
        if(scenario.upper>0)logical=c::Limit::apply(integer(scenario.upper),logical);
        if(scenario.offset>0)logical=make<c::Offset>(integer(scenario.offset),logical);
    }
    auto qe=session->execute_plan(logical);
    const auto view=qe->to_rdd();
    const auto before_export = services->compilations;
    const auto wrapper=e::export_execution_rdd(view);
    check(services->compilations == before_export,
        "execution export changed the supported direct-compute owner seal count");
    const auto native=cast<NativeBatchPlanningRDD>(cast<e::SQLPlanningRDD>(view)->sql_rdd());
    check(bool(wrapper),"Collect did not use QueryExecution/SQLExecutionRDD");
    const auto final=cast<NativeCollectLimitPlanningRDD>(native);
    check(final && final->phase_binding()->scope()==NativeCollectLimitScope::Final,"SpecialLimits did not select actual Collect Final");
    const auto selected=cast<e::CollectLimitExec>(final->region());
    check(selected && selected->limit()==scenario.upper && selected->offset()==scenario.offset && selected->output_ordering().empty(),
        "Collect selected bounds/public ordering changed");
    final->phase_binding()->validate(*selected,*final->parent());
    check(final->get_num_partitions()==1,"Collect Final lost complete Single domain");
    NativeBatchPlanningRDD::Ptr current=final->parent();
    if(source_parts>1) {
        const auto shuffle=cast<NativeShuffledPlanningRDD>(current);
        check(shuffle && shuffle->collect_origin() && shuffle->collect_origin()->fast_equals(*selected) &&
            shuffle->partition_specs().size()==1 && shuffle->handle()->num_partitions()==1 &&
            !cast<e::exchange::ShuffleExchangeExec>(shuffle->region()),
            "Collect lost actual internal Single Shuffle or invented Exchange PP");
        current=shuffle->parent();
        if(scenario.upper>0) {
            const auto candidate=cast<NativeCollectLimitPlanningRDD>(current);
            check(candidate && candidate->phase_binding()->scope()==NativeCollectLimitScope::Candidate &&
                candidate->phase_binding()->count()==std::optional<uint64_t>(uint64_t(scenario.upper)) &&
                candidate->phase_binding()->skip()==0 && candidate->get_num_partitions()==int32_t(source_parts),
                "Collect candidate repeated offset or lost parent partitions");
            candidate->phase_binding()->validate(*selected,*candidate->parent());current=candidate->parent();
        }
    } else check(!cast<NativeCollectLimitPlanningRDD>(current) &&
        !cast<NativeShuffledPlanningRDD>(current),"single Collect invented candidate/Shuffle");
    while(const auto narrow=cast<NativeNarrowPlanningRDD>(current))current=narrow->parent();
    const auto source=cast<NativeDataSourcePlanningRDD>(current);
    check(source && size_t(source->get_num_partitions())==source_parts && splits->value==1,"Collect lost/resplit actual fixed source domain");
    StorageSchema storage{{101,"pg_key",{},true},{109,"pg_value",{},true}};
    auto execution=lower_native_rdd_execution(view,{p::PlanId(160),0},p::SessionId(161),storage);
    check(services->compilation_thread == std::this_thread::get_id(), "native EP compilation escaped the planning owner");
    const auto stages=source_parts>1?2U:1U;
    check(execution.query.validation && validate_plan(execution.query).size()==stages && execution.query.stages.size()==stages,
        "Collect candidate/final acquired ordinary-operator materialization");
    check(execution.public_schema.fields.size()==2 && execution.output_expr_ids.size()==2 &&
        execution.public_schema.fields[0].name==(scenario.duplicate_labels?"duplicate":"key") &&
        execution.public_schema.fields[1].name==(scenario.duplicate_labels?"duplicate":"value") &&
        execution.output_expr_ids[0]!=execution.output_expr_ids[1],"Collect lost public duplicate labels/ExprIds");
    for(const auto &stage:execution.query.stages) {
        check(stage.tasks.size()==(stage.id==execution.query.result_stage?1U:source_parts),"Collect changed actual Task domain");
        if(stage.id!=execution.query.result_stage)check(stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Gather,
            "Collect internal Single Shuffle writer missing");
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
    for(bool ordered:{false,true})for(const auto scenario:std::vector<Case>{{4,0,ordered},{4,2,ordered},
            {-1,2,ordered},{-1,100,ordered},{4,2,ordered,true},{4,2,ordered,false,true},{6,2,ordered,false,false,true}})
        plans.push_back(compile(single,scenario,1));
    for(const auto scenario:std::vector<Case>{{4,0},{4,2},{-1,2},{-1,100},{4,2,false,true},{4,2,false,false,true},{6,2,false,false,false,true}})
        plans.push_back(compile(multi,scenario,3));
    for(const auto &built:plans)check(built.owner_closed && built.runtime.expired(),
        "Collect EP retained Session/runtime/fixed-source owners");
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    for(size_t iteration=0;iteration<plans.size()+1;++iteration) {
        const auto &built=plans[iteration%plans.size()];const auto scenario=built.scenario;
        const auto all="read_parquet(["+sql_string(a.string())+(built.source_parts>1?","+sql_string(b.string())+","+sql_string(a.string()):"")+"])";
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        const auto actual="SELECT pg_key AS key,pg_value AS value FROM read_parquet("+sql_string(result.string())+")";
        const auto total=oracle.query("SELECT * FROM "+all).rows;
        const auto upper=scenario.upper<0?total:std::min(total,uint64_t(scenario.upper));
        const auto expected=upper>uint64_t(scenario.offset)?upper-uint64_t(scenario.offset):0;
        check(oracle.query(actual).rows==expected,"Collect row count reapplied offset or candidate bound");
        check(oracle.query("WITH a AS ("+actual+") SELECT * FROM a EXCEPT ALL SELECT * FROM "+all).rows==0,
            "Collect changed input bag membership/NULL/duplicate multiplicity");
        if(scenario.ordered) {
            auto expected_sql="SELECT * FROM "+all+" ORDER BY key ASC NULLS FIRST,value ASC NULLS FIRST LIMIT ";
            expected_sql+=scenario.upper<0?"ALL":std::to_string(scenario.upper-scenario.offset);
            expected_sql+=" OFFSET "+std::to_string(scenario.offset);
            check(oracle.query("WITH e AS ("+expected_sql+"),a AS ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
                "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "actual single ordered Collect differs from independent DuckDB slice");
        }
        std::map<uint32_t,std::set<uint32_t>> selected;size_t attempts=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++attempts;selected[attempt.identity.stage_id].insert(attempt.identity.task_id);
        }
        check(selected.size()==built.execution.query.stages.size() && attempts==(built.source_parts>1?4U:1U),
            "Collect selected Task/Attempt domain changed");
        for(const auto &stage:built.execution.query.stages) {
            check(selected[stage.id].size()==stage.tasks.size(),"Collect selected Task count differs");
            for(const auto &task:stage.tasks)check(selected[stage.id].count(task.id)==1,"Collect selected wrong Task identity");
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
        std::cout<<"Native actual CollectLimit default Session/two-Worker slices and replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
