#include <cstdlib>
#include <unistd.h>
#include "../registered_cluster_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/cli/query_planning.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/rdd/dependency.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/executor/executor.hpp"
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
using namespace cspark;
namespace c = catalyst;
namespace e = execution;
namespace p = physical;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &message) {
    try { action(); } catch (const std::exception &error) {
        if(std::string(error.what()).find(message)!=std::string::npos)return;throw;
    }
    throw std::runtime_error("expected unsupported/invalid Union boundary to reject");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"cspark-union-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Union fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Union fixture retained: "<<path<<'\n';
    }
};
// Real query runtime, each helper owns a distinct binding connection. No Task
// executor/lease provider is installed on this Master compilation path.
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(std::shared_ptr<NativePlanningRuntime> runtime)
        : runtime_(std::move(runtime)), connection_(runtime_->database()) {}
    d::Connection &connection() override { return connection_; }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    Services(std::shared_ptr<NativePlanningRuntime> runtime,std::shared_ptr<NativeSparkContext> context)
        : runtime_(std::move(runtime)), context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations;return std::make_unique<Compile>(runtime_);
    }
    mutable int compilations=0;
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    const std::shared_ptr<NativeSparkContext> context_;
};
class Hints final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) override { fail(); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { fail(); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) override { fail(); }
    void hint_overridden(const c::HintInfo &) override { fail(); }
private:
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Union fixture has no hints"); }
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
    bool repeated=false, empty_branch=false, reorder_right=false, duplicate_labels=false, duplicate_output=false;
};
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<NativeReadSession> session;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::vector<std::weak_ptr<const NativeFixedInput>> sources;
    Case scenario;
    size_t tasks;
};
Built compile(const TableDefinition &left,const TableDefinition &right,Case scenario) {
    auto runtime=std::make_shared<NativePlanningRuntime>();
    auto context=std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(runtime,context);
    auto connection=std::make_shared<d::Connection>(runtime->database());
    auto conf=std::make_shared<sql::internal::SQLConf>();configure(conf);
    auto session=NativeReadSession::create(connection,make_bound_native_read_catalog(),std::make_shared<Hints>(),conf,
        std::make_shared<sql::ExperimentalMethods>(),services,make_native_read_log_diagnostics(),
        NativeReadCachePolicy::DisabledRegistration,NativeReadSessionOptions{});
    auto splits=std::make_shared<std::atomic<int>>(0);
    const auto provider=make_native_fixed_read_builder({{"left",left},{"right",right}},[splits](p::SourcePartitionDomain domain) {
        ++*splits;return p::fixed_source_domain_partitions(domain);
    });
    const auto branch=[&](const std::string &name,const TableDefinition &table,bool empty,bool reorder) {
        auto query=test::scan_query_fixture(name,table);
        test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
        c::LogicalPlan::Ptr logical=build_catalyst_query(*connection,query,provider);
        if(empty)logical=std::make_shared<c::Filter>(std::make_shared<c::And>(
            std::make_shared<c::IsNull>(logical->output()[0]),std::make_shared<c::IsNull>(logical->output()[1])),logical);
        if(name=="left" && scenario.duplicate_output) {
            const auto key=logical->output()[0];
            logical=std::make_shared<c::Project>(c::Project::ProjectList{key,key},logical);
            check(logical->output()[0]->expr_id()==logical->output()[1]->expr_id(),
                "repeated ExprId fixture must use the same actual AttributeReference twice");
        } else if(reorder || scenario.duplicate_labels) {
            const auto output=logical->output();
            logical=std::make_shared<c::Project>(c::Project::ProjectList{
                std::make_shared<c::Alias>(output[reorder?1:0],scenario.duplicate_labels?"duplicate":"key"),
                std::make_shared<c::Alias>(output[reorder?0:1],scenario.duplicate_labels?"duplicate":"value")},logical);
        }
        return logical;
    };
    const auto first=branch("left",left,scenario.empty_branch,false);
    const auto second=branch("right",right,false,scenario.reorder_right);
    c::LogicalPlan::Children children{first,second};if(scenario.repeated)children.push_back(first);
    auto logical=std::make_shared<c::Union>(std::move(children));
    auto qe=session->execute_plan(logical);
    const auto wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(qe->to_rdd());
    check(bool(wrapper),"Union omitted actual QueryExecution/SQLExecutionRDD");
    const auto actual=std::dynamic_pointer_cast<NativeUnionRDD>(wrapper->sql_rdd);
    check(actual && actual->parents().size()==(scenario.repeated?3U:2U),"default Planner lost actual Union branch occurrences");
    actual->validate();
    const auto physical=std::dynamic_pointer_cast<const e::UnionExec>(actual->region());
    check(physical && actual->region()->output_ordering().empty() &&
        bool(std::dynamic_pointer_cast<const c::UnknownPartitioning>(physical->output_partitioning())),
        "Union acquired inherited branch ordering/partitioning");
    const auto fields=physical->output();size_t tasks=0;std::set<const NativeDataSourceRDD *> unique_sources;
    std::vector<std::weak_ptr<const NativeFixedInput>> inputs;
    const auto dependencies=actual->dependencies();check(dependencies->size()==actual->parents().size(),"Union omitted a branch RangeDependency");
    const auto partitions=actual->partitions();
    for(size_t side=0;side<actual->parents().size();++side) {
        const auto &parent=actual->parents()[side];const auto parent_parts=parent->partitions();
        check(parent_parts->size()==(side==1?right.files.size():left.files.size()),"Union changed actual source partition domain");
        const auto dependency=std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(dependencies->at(side));
        check(dependency && dependency->rdd()==parent,"Union dependency lost actual branch owner");
        for(size_t index=0;index<parent_parts->size();++index) {
            const auto part=std::dynamic_pointer_cast<const NativeUnionRDDPartition>(partitions->at(tasks+index));
            check(part && part->index()==int32_t(tasks+index) && part->parent_index()==side &&
                part->parent_partition()==parent_parts->at(index) &&
                dependency->get_parents(int32_t(tasks+index))==std::vector<int32_t>{int32_t(index)},
                "Union concatenation did not preserve actual branch occurrence/parent partition");
        }
        for(size_t other=0;other<actual->parents().size();++other)if(other!=side) {
            const auto other_dependency=std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(dependencies->at(other));
            check(other_dependency && other_dependency->get_parents(int32_t(tasks)).empty(),
                "Union branch dependencies overlap a different occurrence's partition");
        }
        tasks+=parent_parts->size();
        auto current=parent;
        while(const auto narrow=std::dynamic_pointer_cast<NativeNarrowRDD>(current))current=narrow->parent();
        const auto source=std::dynamic_pointer_cast<NativeDataSourceRDD>(current);
        check(bool(source),"Union branch escaped its actual Source/PF domain");
        if(unique_sources.insert(source.get()).second)inputs.emplace_back(source->input());
    }
    check(tasks==size_t(actual->get_num_partitions()) && tasks==partitions->size() && *splits==int(unique_sources.size()),
        "Union deduplicated occurrences or rediscovered an actual SourceRDD");
    const auto first_output=actual->parents()[0]->region()->output();
    for(size_t i=0;i<fields.size();++i) {
        bool nullable=false;for(const auto &parent:actual->parents())nullable|=parent->region()->output()[i]->nullable();
        check(fields[i]->expr_id()==first_output[i]->expr_id() && fields[i]->nullable()==nullable,
            "Union output lost first branch identity or merged nullable contract");
    }
    Schema storage{{101,"published_key",encode_duckdb_storage_type(fields[0]->data_type()),true},
        {109,"published_value",encode_duckdb_storage_type(fields[1]->data_type()),true}};
    auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(260),0},p::SessionId(261),storage);
    check(execution.query.validation && validate_plan(execution.query).size()==1 && execution.query.stages.size()==1 &&
        execution.query.stages[0].tasks.size()==tasks && execution.query.stages[0].exchanges.empty(),
        "ordinary Union acquired a Shuffle or operator materialization instead of original concatenated task domain");
    check(execution.public_schema.fields.size()==2 && execution.output_expr_ids.size()==2,
        "Union lost public output occurrences");
    if(!scenario.duplicate_output)check(execution.output_expr_ids[0]!=execution.output_expr_ids[1],
        "Union lost distinct public output occurrences");
    else {
        check(execution.result.columns.size()==2 && execution.result.columns[0].value!=execution.result.columns[1].value &&
            execution.result.bindings.size()==2 && execution.result.bindings[0].value!=execution.result.bindings[1].value,
            "Union distinct output positions collapsed through the first branch's repeated ExprId");
        // Analyzer may legally renew child outputs. Report whether the actual
        // first PP retained the repeated ExprId; the fresh physical ValueId
        // contract above is mandatory in either case.
        std::cout<<"UNION_REPEATED_EXPR_ID logical=1 actual_first="
            <<(first_output[0]->expr_id()==first_output[1]->expr_id())<<" physical_distinct=1\n";
    }
    check(execution.public_schema.fields[0].name==(scenario.duplicate_labels?"duplicate":"key") &&
        execution.public_schema.fields[1].name==(scenario.duplicate_labels?"duplicate":scenario.duplicate_output?"key":"value"),
        "Union changed requested first-side public labels");
    for(size_t i=0;i<fields.size();++i)check(execution.output_expr_ids[i]==fields[i]->expr_id() &&
        execution.public_schema.fields[i].name==fields[i]->name(),"Union changed actual public column identity/name");
    return {std::move(execution),session,runtime,std::move(inputs),scenario,tasks};
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet",cfile=directory.path/"c.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (3::BIGINT,30::BIGINT),(4,NULL),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (8::BIGINT,80::BIGINT),(8,80),(NULL,90))t(key,value)) TO "+sql_string(cfile.string())+" (FORMAT PARQUET)");
    const auto left=discover_parquet_table({a,b}),right=discover_parquet_table({cfile});
    const std::vector<Case> cases{{},{true,false,false,false},{false,true,false,false},
        {false,false,true,true},{true,true,true,true},{false,false,true,false,true}};
    std::vector<Built> plans;for(const auto &scenario:cases)plans.push_back(compile(left,right,scenario));
    for(const auto &built:plans) {
        check(built.session.expired() && built.runtime.expired(),"Union EP retained Session/runtime");
        for(const auto &source:built.sources)check(source.expired(),"Union EP retained fixed-source owners");
    }
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    for(size_t iteration=0;iteration<plans.size()+1;++iteration) {
        const auto &built=plans[iteration%plans.size()];const auto scenario=built.scenario;
        const auto l=std::string("SELECT key AS x,")+(scenario.duplicate_output?"key AS y":"value AS y")+" FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])"+
            (scenario.empty_branch?" WHERE key IS NULL AND value IS NULL":"");
        const auto r=std::string("SELECT ")+(scenario.reorder_right?"value AS x,key AS y":"key AS x,value AS y")+
            " FROM read_parquet("+sql_string(cfile.string())+")";
        const auto expected="("+l+") UNION ALL ("+r+")"+(scenario.repeated?" UNION ALL ("+l+")":"");
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        const auto actual="SELECT published_key AS x,published_value AS y FROM read_parquet("+sql_string(result.string())+")";
        check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
            "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows==0,"actual Union ALL bag differs from independent branch concatenation oracle");
        std::set<uint32_t> selected;size_t attempts=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++attempts;check(attempt.identity.stage_id==built.execution.query.result_stage,"Union selected unexpected materialized stage");
            selected.insert(attempt.identity.task_id);
        }
        check(selected.size()==built.tasks && attempts==built.tasks,"Union lost or duplicated actual task/attempt domain");
        for(const auto &task:built.execution.query.stages[0].tasks)check(selected.count(task.id)==1,"Union selected wrong actual concatenated task identity");
    }
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        auto root=util::ThreadContext::bind_root();Directory directory;run(directory);directory.success=true;
        std::cout<<"Actual Union default Session/two-Worker branch domains, duplicate bags and replay passed\n";return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
