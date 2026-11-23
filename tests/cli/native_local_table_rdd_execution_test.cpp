#include <cstdlib>
#include <unistd.h>
#include "../registered_cluster_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/duckdb/local_relation_data.hpp"
#include "cspark/duckdb/types.hpp"
#include "cspark/execution/local_table_scan_exec.hpp"
#include "cspark/cli/query_planning.hpp"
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
class FixtureFailure final : public std::runtime_error { public: using std::runtime_error::runtime_error; };
void check(bool value,const char *message) { if (!value) throw FixtureFailure(message); }
enum class Phase { Session, ToRDD, Lower };
class ObservedFailure final : public std::runtime_error {
public:
    ObservedFailure(Phase value,const std::string &message) : std::runtime_error(message),phase(value) {}
    const Phase phase;
};
template<class F> void rejects(Phase phase,const std::string &diagnostic,F action) {
    try { action(); }
    catch(const ObservedFailure &error) {
        if(error.phase!=phase)throw FixtureFailure("LocalTable rejection occurred at phase "+std::to_string(int(error.phase))+
            " instead of "+std::to_string(int(phase))+": "+error.what());
        if(std::string(error.what()).find(diagnostic)==std::string::npos)
            throw FixtureFailure("LocalTable rejection diagnostic differs: "+std::string(error.what()));
        return;
    }
    throw FixtureFailure("expected actual LocalTable capability rejection");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"cspark-local-table-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("LocalTable fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"LocalTable fixture retained: "<<path<<'\n';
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
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("LocalTable fixture has no hints"); }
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
std::shared_ptr<const NativeLocalRelationData> snapshot(const std::shared_ptr<d::Connection> &connection,const std::string &sql) {
    auto result=connection->Query(sql);if(result->HasError())throw std::runtime_error(result->GetError());
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    while(auto chunk=result->Fetch())chunks.push_back(std::move(chunk));
    for(auto &chunk:chunks)refs.emplace_back(*chunk);
    return std::make_shared<NativeLocalRelationData>(connection,result->GetTypes(),refs);
}
class ForeignData final : public c::LocalRelationData {
public:
    uint64_t row_count() const override { return 1; }
    const d::vector<d::LogicalType> &types() const override { return types_; }
    bool equals(const c::LocalRelationData &other) const override { return this==&other; }
private:
    const d::vector<d::LogicalType> types_{d::LogicalType::BIGINT,d::LogicalType::VARCHAR};
};
enum class Negative { None, Foreign, Streaming, ZeroColumns, Shuffle, Project };
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<NativeReadSession> session;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::weak_ptr<d::Connection> snapshot_connection;
    std::weak_ptr<const NativeLocalRelationData> data;
    std::weak_ptr<NativeLocalTableRDD> rdd;
    std::string oracle;
};
Built compile(const std::string &sql,std::optional<int32_t> parallelism,Negative negative=Negative::None) {
    auto runtime=std::make_shared<NativePlanningRuntime>();
    auto context=std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(runtime,context);
    auto connection=std::make_shared<d::Connection>(runtime->database());
    auto snapshot_connection=std::make_shared<d::Connection>(runtime->database());
    auto data=snapshot(snapshot_connection,sql);
    if(negative==Negative::ZeroColumns) {
        d::DataChunk zero;zero.InitializeEmpty({});zero.SetChildCardinality(3);
        data=std::make_shared<NativeLocalRelationData>(snapshot_connection,d::vector<d::LogicalType>{},
            std::vector<std::reference_wrapper<d::DataChunk>>{zero});
    }
    c::LogicalPlan::Attributes attributes;
    for(const auto &type:data->types()) {
        const auto id=c::ExprId::new_expr_id();(void)c::ExprId::new_expr_id();
        attributes.push_back(std::make_shared<c::AttributeReference>("duplicate",type,true,c::Metadata{},id));
    }
    std::shared_ptr<const c::LocalRelationData> rows=negative==Negative::Foreign?
        std::shared_ptr<const c::LocalRelationData>(std::make_shared<ForeignData>()):catalyst_local_relation_data(data);
    c::LogicalPlan::Ptr logical=std::make_shared<c::LocalRelation>(attributes,rows,negative==Negative::Streaming);
    if(negative==Negative::Shuffle)logical=std::make_shared<c::Repartition>(1,true,logical);
    if(negative==Negative::Project)logical=std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(attributes.at(0),"changed"),attributes.at(1)},logical);
    auto conf=std::make_shared<sql::internal::SQLConf>();configure(conf);
    if(negative==Negative::Project)conf->set_conf_string("spark.sql.optimizer.excludedRules",
        conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or(std::string{})+",org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation");
    NativeReadSessionOptions options;options.planner.leaf_node_default_parallelism=parallelism;
    std::shared_ptr<NativeReadSession> session;
    try {
        session=NativeReadSession::create(connection,make_bound_native_read_catalog(),std::make_shared<Hints>(),conf,
            std::make_shared<sql::ExperimentalMethods>(),services,make_native_read_log_diagnostics(),
            NativeReadCachePolicy::DisabledRegistration,options);
    } catch(const std::exception &error) { throw ObservedFailure(Phase::Session,error.what()); }
    std::shared_ptr<e::SQLExecutionRDD> wrapper;
    try { auto qe=session->execute_plan(logical);wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(qe->to_rdd()); }
    catch(const std::exception &error) { throw ObservedFailure(Phase::ToRDD,error.what()); }
    const Schema storage{{17,"stored_key",encode_duckdb_type(d::LogicalType::BIGINT),true},
        {83,"stored_value",encode_duckdb_type(d::LogicalType::VARCHAR),true}};
    if(negative==Negative::Shuffle || negative==Negative::Project) {
        try { (void)lower_native_rdd_execution(wrapper,{p::PlanId(170),0},p::SessionId(171),storage); }
        catch(const std::exception &error) { throw ObservedFailure(Phase::Lower,error.what()); }
        throw FixtureFailure("LocalTable composition was unexpectedly enabled");
    }
    check(bool(wrapper),"LocalTable did not use original QueryExecution/SQLExecutionRDD");
    auto local=std::dynamic_pointer_cast<NativeLocalTableRDD>(wrapper->sql_rdd);
    check(local && typeid(*local)==typeid(NativeLocalTableRDD) && local->region()==local->scan() &&
        local->native_data()==data && local->dependencies()->empty() && local->task_inputs().empty(),
        "LocalTable root is not its actual independent native-owned RDD");
    check(parallelism && *parallelism>0 && local->leaf_node_default_parallelism()==*parallelism &&
        local->slice_offset()==0 && local->slice_count()==data->row_count() && local->get_num_partitions()==1,
        "LocalTable changed explicit leaf parallelism or its real full slice");
    const auto parts=local->partitions();const auto part=std::dynamic_pointer_cast<const NativeLocalTableRDDPartition>(parts->at(0));
    check(parts->size()==1 && part && part->index()==0 && part->offset()==0 && part->count()==data->row_count(),
        "LocalTable RDD lost its single actual partition");
    const auto partitioning=std::dynamic_pointer_cast<const c::UnknownPartitioning>(local->scan()->output_partitioning());
    check(bool(partitioning),"single-slice adapter rewrote Spark LocalTableScan UnknownPartitioning");
    auto execution=[&] {
        try { return lower_native_rdd_execution(wrapper,{p::PlanId(170),0},p::SessionId(171),storage); }
        catch(const std::exception &error) { throw ObservedFailure(Phase::Lower,error.what()); }
    }();
    check(execution.query.validation && validate_plan(execution.query).size()==1 && execution.query.stages.size()==1,
        "independent LocalTable acquired extra Stage or failed formal validation");
    const auto &stage=execution.query.stages.front();
    check(stage.id==execution.query.result_stage && stage.tasks.size()==1 && stage.exchanges.empty() && stage.native_fragment &&
        stage.native_fragment->sources.empty() && stage.native_fragment->output_schema==storage,
        "LocalTable Values has an external source, Exchange or changed storage schema");
    const auto &task=stage.tasks.front();
    check(task.id==0 && task.partition_id==0 && task.inputs.empty() && task.input_ports.empty(),
        "LocalTable Task has dummy input/port or a false partition domain");
    check(execution.public_schema.fields.size()==2 && execution.output_expr_ids.size()==2 &&
        execution.public_schema.fields[0].name=="duplicate" && execution.public_schema.fields[1].name=="duplicate" &&
        execution.output_expr_ids[0]==attributes[0]->expr_id() && execution.output_expr_ids[1]==attributes[1]->expr_id() &&
        execution.output_expr_ids[0]!=execution.output_expr_ids[1],"LocalTable public ordinal/ExprId/duplicate labels changed");
    check(services->compilations==1,"independent LocalTable was not compiled exactly once");
    return {std::move(execution),session,runtime,snapshot_connection,data,local,sql};
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const std::string three="SELECT * FROM (VALUES (1::BIGINT,'x'::VARCHAR),(1,'x'),(NULL,NULL))t(k,v)";
    const std::string one="SELECT NULL::BIGINT AS k,'singleton'::VARCHAR AS v";
    std::vector<Built> plans;
    plans.push_back(compile(one,3)); // min(N=1,P=3)==1; no synthetic Gather.
    plans.push_back(compile(three,1)); // min(N=3,P=1)==1; full row bag in one native slice.
    for(const auto &built:plans)check(built.session.expired() && built.runtime.expired() &&
        built.snapshot_connection.expired() && built.data.expired() && built.rdd.expired(),
        "persisted LocalTable EP retained a Session/RDD/native snapshot connection owner");
    rejects(Phase::ToRDD,"native LocalTableScan requires leafNodeDefaultParallelism",[&]{(void)compile(three,{});});
    rejects(Phase::Session,"SparkPlanner partition counts must be positive",[&]{(void)compile(three,0);});
    rejects(Phase::ToRDD,"native LocalTableScan multiple slices are not yet supported",[&]{(void)compile(three,3);});
    rejects(Phase::ToRDD,"native LocalTableScan empty/zero-partition input is not yet supported",
        [&]{(void)compile("SELECT 1::BIGINT AS k,'x'::VARCHAR AS v WHERE false",1);});
    rejects(Phase::ToRDD,"native LocalTableScan zero-column output is not yet supported",[&]{(void)compile(three,1,Negative::ZeroColumns);});
    rejects(Phase::ToRDD,"unported LocalRelation data provider",[&]{(void)compile(three,1,Negative::Foreign);});
    rejects(Phase::ToRDD,"native read LocalRelation has a streaming source",[&]{(void)compile(three,1,Negative::Streaming);});
    rejects(Phase::ToRDD,"native Gather requires its actual same-query parent RDD",[&]{(void)compile(three,1,Negative::Shuffle);});
    rejects(Phase::ToRDD,"native narrow backend requires its real same-query parent RDD",[&]{(void)compile(three,1,Negative::Project);});
    rejects(Phase::ToRDD,"native LocalTableScan collection exceeds native fragment cell budget",
        [&]{(void)compile("SELECT i::BIGINT AS k,'x'::VARCHAR AS v FROM range(5001)t(i)",1);});
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    // Two complete EP replays per collection after every planning/snapshot
    // owner has expired; only the native serialized collection remains.
    for(size_t iteration=0;iteration<4;++iteration) {
        const auto &built=plans[iteration%plans.size()];
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        const auto actual="SELECT stored_key,stored_value FROM read_parquet("+sql_string(result.string())+")";
        check(oracle.query("WITH e AS ("+built.oracle+"),a AS ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
            "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "Worker restored LocalTable native collection differs from independent DuckDB row bag");
        unsigned selected=0;for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++selected;check(attempt.identity.stage_id==built.execution.query.result_stage && attempt.identity.task_id==0,
                "source-free LocalTable selected a false Task identity");
        }
        check(selected==1,"source-free LocalTable did not dispatch exactly one actual Task");
    }
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        auto binding=util::ThreadContext::bind_root();Directory directory;run(directory);directory.success=true;
        std::cout<<"Native LocalTable single-slice/default Session/Worker collection replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
