#include <cstdlib>
#include <unistd.h>
#include "../registered_cluster_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/execution/aggregate/hash_aggregate_exec.hpp"
#include "cspark/cli/query_planning.hpp"
#include "cspark/master/planning.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/rdd/coalesced_partitioner.hpp"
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
template<class F> void rejects(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected invalid native AQE boundary to reject");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"cspark-native-aqe-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("AQE fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"AQE fixture retained: "<<path<<'\n';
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
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<NativeReadSession> session;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::weak_ptr<const NativeFixedInput> source;
    Case scenario;
};
Built compile(const TableDefinition &fixed,Case scenario) {
    auto runtime=std::make_shared<NativePlanningRuntime>();
    auto context=std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(runtime,context);
    auto connection=std::make_shared<d::Connection>(runtime->database());
    auto conf=std::make_shared<sql::internal::SQLConf>();configure(conf);
    conf->set_conf_string("spark.sql.shuffle.partitions","4");
    conf->set_conf_string("spark.sql.adaptive.enabled",scenario.sql_enabled?"true":"false");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled",scenario.sql_coalesce?"true":"false");
    conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst",scenario.parallelism_first?"true":"false");
    conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations",scenario.final_stage?"true":"false");
    NativeReadSessionOptions options;
    options.planner.join_selection.join_selection.num_shuffle_partitions=4;
    options.preparations.requirements.num_shuffle_partitions=4;
    options.preparations.requirements.default_num_shuffle_partitions=4;
    auto session=NativeReadSession::create(connection,make_bound_native_read_catalog(),std::make_shared<Hints>(),conf,
        std::make_shared<sql::ExperimentalMethods>(),services,make_native_read_log_diagnostics(),
        NativeReadCachePolicy::DisabledRegistration,options);
    auto query=test::scan_query_fixture("orders",fixed);
    test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
    auto splits=std::make_shared<std::atomic<int>>(0);
    const auto provider=make_native_fixed_read_builder({{"orders",fixed}},[splits](p::SourcePartitionDomain domain) {
        ++*splits;return p::fixed_source_domain_partitions(domain);
    });
    auto logical=build_catalyst_query(*connection,query,provider);
    const auto attributes=logical->output();
    if(scenario.explicit_number)
        logical=std::make_shared<c::RepartitionByExpression>(c::LogicalPlan::Expressions{attributes[0]},logical,4);
    else {
        const auto count=bind_native_count(*connection,attributes[1])->to_aggregate_expression();
        const auto star=bind_native_count_star(*connection)->to_aggregate_expression();
        logical=std::make_shared<c::Aggregate>(c::LogicalPlan::Expressions{attributes[0]},c::Aggregate::AggregateList{
            attributes[0],std::make_shared<c::Alias>(count,"nonnull_count"),std::make_shared<c::Alias>(star,"row_count")},logical);
    }
    const auto qe=session->execute_plan(logical);
    const auto wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(qe->to_rdd());
    check(bool(wrapper),"native AQE omitted actual QueryExecution/SQLExecutionRDD");
    const auto root=std::dynamic_pointer_cast<NativeBatchRDD>(wrapper->sql_rdd);
    check(root && root->get_num_partitions()==4 && *splits==1,"native AQE changed the original static RDD domain");
    auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(150),0},p::SessionId(151));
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
        if(const auto narrow=std::dynamic_pointer_cast<NativeNarrowRDD>(source_owner))source_owner=narrow->parent();
        else if(const auto aggregate=std::dynamic_pointer_cast<NativeAggregateRDD>(source_owner))source_owner=aggregate->parent();
        else if(const auto shuffle=std::dynamic_pointer_cast<NativeShuffledRDD>(source_owner))source_owner=shuffle->parent();
        else break;
    }
    const auto source_rdd=std::dynamic_pointer_cast<NativeDataSourceRDD>(source_owner);
    check(source_rdd && source_rdd->get_num_partitions()==3,"native AQE lost its actual fixed source owner");
    return {std::move(execution),session,runtime,source_rdd->input(),scenario};
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT),(1,10),(1,NULL),(2,NULL),(2,NULL))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,20::BIGINT),(1,10),(NULL,NULL),(2,NULL))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({a,b,a});
    const auto source="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    const std::vector<Case> cases{{},{false},{true,false},{true,true,false},{true,true,true,false},
        {true,true,true,true,true},{true,true,true,true,false,true},{true,true,true,true,false,false,false}};
    std::vector<Built> plans;
    for(const auto &scenario:cases) {
        plans.push_back(compile(fixed,scenario));
        check(plans.back().session.expired() && plans.back().runtime.expired() && plans.back().source.expired(),
            "native AQE attachment retained planning Session/runtime/source owners");
    }
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    for(size_t iteration=0;iteration<plans.size()+1;++iteration) {
        const auto &built=plans[iteration%plans.size()];const auto &scenario=built.scenario;
        NetworkOptions options;options.aqe_enabled=scenario.network_enabled;options.aqe_rules.coalesce=scenario.network_coalesce;
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()},options);
        const auto result=coordinator.execute(built.execution.query);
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
        const auto original=std::find_if(built.execution.query.stages.begin(),built.execution.query.stages.end(),
            [&](const auto &stage){return stage.id==built.execution.query.result_stage;});
        check(original!=built.execution.query.stages.end() && original->tasks.size()==4,
            "AQE mutated replayable original compiled artifact");
        std::cout<<"NATIVE_AQE sql="<<scenario.sql_enabled<<" rule="<<scenario.sql_coalesce<<" network="<<scenario.network_enabled
            <<" network_rule="<<scenario.network_coalesce<<" final_stage="<<scenario.final_stage<<" explicit="<<scenario.explicit_number<<" selected="<<maps<<'+'<<reducers<<'\n';
    }
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        auto root=util::ThreadContext::bind_root();Directory directory;run(directory);directory.success=true;
        std::cout<<"Native AQE qualified read-domain on/off/explicit-origin and artifact replay passed\n";return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
