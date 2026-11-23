#include <cstdlib>
#include <unistd.h>
#include "../registered_cluster_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/duckdb/local_relation_data.hpp"
#include "cspark/duckdb/types.hpp"
#include "cspark/execution/range_exec.hpp"
#include "cspark/catalyst/plans/logical/range.hpp"
#include <limits>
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
        if(error.phase!=phase)throw FixtureFailure("Range rejection occurred at phase "+std::to_string(int(error.phase))+
            " instead of "+std::to_string(int(phase))+": "+error.what());
        if(std::string(error.what()).find(diagnostic)==std::string::npos)
            throw FixtureFailure("Range rejection diagnostic differs: "+std::string(error.what()));
        return;
    }
    throw FixtureFailure("expected actual Range capability rejection");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"cspark-range-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Range fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Range fixture retained: "<<path<<'\n';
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
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Range fixture has no hints"); }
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
struct Input {
    int64_t start,end,step;
    std::optional<int32_t> slices=1;
    bool streaming=false;
};
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<NativeReadSession> session;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::weak_ptr<Services> services;
    std::weak_ptr<NativeRangeRDD> rdd;
    std::string oracle;
};
Built compile(Input input) {
    auto runtime=std::make_shared<NativePlanningRuntime>();
    auto context=std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(runtime,context);
    auto connection=std::make_shared<d::Connection>(runtime->database());
    auto conf=std::make_shared<sql::internal::SQLConf>();configure(conf);
    auto logical=std::make_shared<c::Range>(input.start,input.end,input.step,input.slices,c::Range::get_output_attrs(),input.streaming);
    const auto attribute=logical->output().at(0);
    NativeReadSessionOptions options;options.planner.leaf_node_default_parallelism=1;
    std::shared_ptr<NativeReadSession> session;
    try {
        session=NativeReadSession::create(connection,make_bound_native_read_catalog(),std::make_shared<Hints>(),conf,
            std::make_shared<sql::ExperimentalMethods>(),services,make_native_read_log_diagnostics(),
            NativeReadCachePolicy::DisabledRegistration,options);
    } catch(const std::exception &error) { throw ObservedFailure(Phase::Session,error.what()); }
    std::shared_ptr<e::SQLExecutionRDD> wrapper;
    try {
        auto qe=session->execute_plan(logical);
        wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(qe->to_rdd());
    } catch(const std::exception &error) { throw ObservedFailure(Phase::ToRDD,error.what()); }
    check(bool(wrapper),"Range bypassed original QueryExecution/SQLExecutionRDD");
    auto range=std::dynamic_pointer_cast<NativeRangeRDD>(wrapper->sql_rdd);
    check(range && typeid(*range)==typeid(NativeRangeRDD) && range->region()==range->range() &&
        range->dependencies()->empty() && range->task_inputs().empty(),"Range root lost actual independent RDD owner");
    const auto node=range->range();
    check(node->range()->num_slices()==std::optional<int32_t>(1) && node->num_slices()==1 &&
        bool(std::dynamic_pointer_cast<const c::SinglePartition>(node->output_partitioning())) &&
        node->output_ordering().size()==1 && !node->output()[0]->nullable(),"Range lost Single or nonnull ordered output");
    const auto parts=range->partitions();
    check(parts->size()==1 && range->get_num_partitions()==1 && parts->front()->index()==0 &&
        bool(std::dynamic_pointer_cast<const NativeRangeRDDPartition>(parts->front())),"Range lost true partition zero");
    const Schema storage{{37,"stored_id",encode_duckdb_type(d::LogicalType::BIGINT),false}};
    auto execution=[&] {
        try { return lower_native_rdd_execution(wrapper,{p::PlanId(172),0},p::SessionId(173),storage); }
        catch(const std::exception &error) { throw ObservedFailure(Phase::Lower,error.what()); }
    }();
    check(execution.query.validation && validate_plan(execution.query).size()==1 && execution.query.stages.size()==1,
        "Range acquired extra Stage or failed formal validation");
    const auto &stage=execution.query.stages.front();
    check(stage.id==execution.query.result_stage && stage.tasks.size()==1 && stage.exchanges.empty() &&
        stage.native_fragment && stage.native_fragment->sources.empty() && stage.native_fragment->output_schema==storage,
        "Range has an external source, Exchange or changed storage schema");
    const auto &task=stage.tasks.front();
    check(task.id==0 && task.partition_id==0 && task.inputs.empty() && task.input_ports.empty(),
        "Range Task acquired fictitious input/port/partition");
    check(execution.public_schema.fields.size()==1 && execution.output_expr_ids==std::vector<c::ExprId>{attribute->expr_id()} &&
        execution.public_schema.fields[0].name==attribute->name() && !execution.public_schema.fields[0].nullable &&
        execution.public_schema.fields[0].data_type==d::LogicalType::BIGINT,"Range public identity/type/nullability drifted");
    check(services->compilations==1,"Range was not compiled once through original native owner");
    // DuckDB is an independent oracle; no C++ range row loop or expected-row generator.
    const auto bigint=[](int64_t value){return "CAST('"+std::to_string(value)+"' AS BIGINT)";};
    const auto oracle="SELECT range FROM range("+bigint(input.start)+","+bigint(input.end)+","+bigint(input.step)+") ORDER BY range "+
        (input.step>0?"ASC":"DESC");
    return {std::move(execution),session,runtime,services,range,oracle};
}
std::vector<int64_t> read(d::Connection &connection,const std::string &sql) {
    auto result=connection.Query(sql);if(result->HasError())throw FixtureFailure(result->GetError());
    check(result->GetTypes()==d::vector<d::LogicalType>{d::LogicalType::BIGINT},"Range Worker/oracle type changed");
    std::vector<int64_t> rows;
    while(auto chunk=result->Fetch()) for(d::idx_t row=0;row<chunk->size();++row) {
        auto value=chunk->GetValue(0,row);check(!value.IsNull(),"Range emitted NULL");rows.push_back(value.GetValue<int64_t>());
    }
    return rows;
}
void run(const Directory &directory) {
    d::DuckDB oracle_database(nullptr);d::Connection oracle(oracle_database);
    constexpr auto lo=std::numeric_limits<int64_t>::min(),hi=std::numeric_limits<int64_t>::max();
    std::vector<Built> plans;
    for(const auto input:std::vector<Input>{{0,11,3},{5,-8,-4},{-8,-4,2},{-3,-8,-2},{17,18,7},
        {hi-8,hi,3},{lo+8,lo,-3},{lo,hi,hi},{hi,lo,lo}})plans.push_back(compile(input));
    for(const auto &built:plans)check(built.session.expired() && built.runtime.expired() && built.services.expired() && built.rdd.expired(),
        "persisted Range EP retained Session/runtime/services/RDD owner");
    rejects(Phase::ToRDD,"native read Range requires explicit numSlices=1",[&]{(void)compile({0,11,3,{}});});
    rejects(Phase::ToRDD,"native read Range requires explicit numSlices=1",[&]{(void)compile({0,11,3,2});});
    rejects(Phase::ToRDD,"native read Range empty/zero-partition domain is not supported",[&]{(void)compile({5,5,1});});
    rejects(Phase::ToRDD,"native read Range empty/zero-partition domain is not supported",[&]{(void)compile({0,5,-1});});
    // The LP cardinality exceeds DuckDB's signed current_idx limit; planning
    // must refuse during actual native compilation, without scheduling a Task.
    rejects(Phase::Lower,"Native Range partition exceeds DuckDB signed ordinal capacity",[&]{(void)compile({lo,hi,1});});
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    for(size_t index=0;index<plans.size();++index) for(size_t replay=0;replay<2;++replay) {
        const auto &built=plans[index];
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(index)+"-"+std::to_string(replay)),
            {first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        // No ORDER BY on actual: compare the persisted result order directly.
        check(read(oracle,"SELECT stored_id FROM read_parquet("+sql_string(result.string())+")")==read(oracle,built.oracle),
            "Range Worker replay values/order differ from independent DuckDB");
        unsigned selected=0;for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++selected;check(attempt.identity.stage_id==built.execution.query.result_stage && attempt.identity.task_id==0,
                "Range selected a false Task identity");
        }
        check(selected==1,"Range did not dispatch exactly one actual Task");
    }
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        auto binding=util::ThreadContext::bind_root();Directory directory;run(directory);directory.success=true;
        std::cout<<"Native Range single-slice/default Session/Worker ordered replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
