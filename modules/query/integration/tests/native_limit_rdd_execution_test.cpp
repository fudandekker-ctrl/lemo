#include "../../../../tests/support/semantic_call_site.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include <cstdlib>
#include "lemo/master/task_scheduler.hpp"
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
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
#include <type_traits>
#include <string>
#include <vector>
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace p = physical;
namespace d = duckdb;
namespace fs = std::filesystem;
template<class T> using Borrow = e::PlanningBorrow<const T>;
template<class T, class... Args> Borrow<T> make(Args &&...args) {
    auto access = e::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class U> Borrow<std::remove_const_t<T>> cast(const e::PlanningBorrow<U> &value) {
    return e::CurrentAccess::get().cast<const std::remove_const_t<T>>(value);
}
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
        auto text=(fs::temp_directory_path()/"lemo-limit-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Limit fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Limit fixture retained: "<<path<<'\n';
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
    static std::shared_ptr<Services> create(std::shared_ptr<NativePlanningRuntime> runtime, std::shared_ptr<NativeSparkContext> context) {
        auto value = std::shared_ptr<Services>(new Services(std::move(runtime), std::move(context)));
        value->owner_ = value; return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if (!value) throw std::invalid_argument("missing native family fixture services");
        auto owner = value->owner_.lock();
        if (!owner || owner.get() != value.get() || owner.owner_before(value) || value.owner_before(owner) ||
            !NativePlanningRuntime::is_native_safe(value->runtime_) || !NativeSparkContext::is_native_safe(value->context_))
            throw std::invalid_argument("foreign native family fixture services backing");
    }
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
    std::weak_ptr<Services> owner_;
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::Services>> {
    static std::shared_ptr<::Services> prepare(std::shared_ptr<::Services> value) { validate(value); return value; }
    static void validate(const std::shared_ptr<::Services> &value) { ::Services::validate(value); }
};
} // namespace lemo::catalyst
namespace {
class Hints final : public c::HintErrorHandler {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<Hints>;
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
class SplitCounter final : public e::PlanningHeapObject {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<SplitCounter>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    SplitCounter(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    mutable int value = 0;
};
using SplitCapture = std::tuple<Borrow<SplitCounter>>;
void configure(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string excluded;
    for(const auto *name:{"OptimizeRand","ReorderAssociativeOperator","EliminateSerialization",
        "UnwrapCastInBinaryComparison","OptimizeCsvJsonExprs","NullPropagation","PushFoldableIntoBranches"}) {
        if(!excluded.empty())excluded+=',';
        excluded+=std::string("org.apache.spark.sql.catalyst.optimizer.")+name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
}
enum class Shape { Local, Global, OffsetOnly };
struct Case { Shape shape; bool ordered_input; int32_t count,skip; bool projected=false; bool optimizations_off=false; bool alias_before_limit=false; bool alias_chain=false; bool duplicate_alias=false; };
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<d::Connection> session_connection;
    std::weak_ptr<NativePlanningRuntime> runtime;
    bool planning_heap_closed = false;
    Case scenario;
};
c::SortOrder::Ordering orders(d::Connection &connection,const c::LogicalPlan::Attributes &attributes,bool ascending) {
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attributes));c::SortOrder::Ordering result;
    for(const auto &attribute:attributes) result.push_back(compiler.bind_order(make<c::SortOrder>(attribute,
        ascending?c::SortDirection::ascending():c::SortDirection::descending(),
        ascending?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last())));
    return result;
}
Built compile(const TableDefinition &fixed,Case scenario,bool collect_root=false) {
    std::optional<Built> built;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread_context = util::ThreadContext::bind_root();

    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_lease = NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_lease.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    if(scenario.optimizations_off)
        conf->set_conf_string("spark.sql.optimizer.excludedRules",
            conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.LimitPushDown,org.apache.spark.sql.catalyst.optimizer.EliminateLimits");
    if(scenario.alias_chain)
        conf->set_conf_string("spark.sql.optimizer.excludedRules",
            conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.CollapseProject,org.apache.spark.sql.catalyst.optimizer.RemoveRedundantAliases,org.apache.spark.sql.catalyst.optimizer.RemoveNoopOperators");
    auto session=NativeReadSession::create(access, connection_lease,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,NativeReadSessionOptions{});
    auto query=test::scan_query_fixture("orders",fixed);
    test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
    auto splits=make<SplitCounter>();
    auto provider=make_native_fixed_read_builder(access, {{"orders",fixed}}, NativeFixedSplitProvider::make(access, SplitCapture{splits},
        [](e::PlanningOwnerAccess &, const SplitCapture &capture, p::SourcePartitionDomain domain) {
            auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    auto logical=build_catalyst_query(*connection,query,provider);
    if(scenario.ordered_input) {
        logical=make<c::Repartition>(1,true,logical);
        logical=make<c::Sort>(orders(*connection,logical->output(),true),false,logical);
    }
    if(scenario.alias_before_limit) {
        const auto attributes=logical->output();
        c::Project::ProjectList aliases{make<c::Alias>(attributes[0],scenario.alias_chain?"first_alias":"renamed")};
        if(scenario.duplicate_alias)aliases.push_back(make<c::Alias>(attributes[0],"again"));
        aliases.push_back(attributes[1]);
        logical=make<c::Project>(std::move(aliases),logical);
        if(scenario.alias_chain) {
            const auto projected=logical->output();
            logical=make<c::Project>(c::Project::ProjectList{
                make<c::Alias>(projected[0],"renamed"),projected[1]},logical);
        }
    }
    const auto integer=[](int32_t value) {return make<c::Literal>(d::Value::INTEGER(value));};
    if(scenario.shape==Shape::Local) logical=make<c::LocalLimit>(integer(scenario.count),logical);
    else {
        if(scenario.skip>0)logical=make<c::Offset>(integer(scenario.skip),logical);
        if(scenario.shape==Shape::Global)logical=c::Limit::apply(integer(scenario.count),logical);
    }
    if(scenario.projected) {
        const auto attributes=logical->output();
        logical=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(attributes[0],"duplicate"),
            make<c::Alias>(attributes[1],"duplicate")},logical);
    }
    // LocalLimit preserves three source partitions. This explicit logical
    // Gather permits the outer global Sort without asking EnsureRequirements
    // to choose the unsupported Range family; it does not change local taking.
    if(scenario.shape==Shape::Local && !scenario.ordered_input)
        logical=make<c::Repartition>(1,true,logical);
    // A real outer Sort keeps SpecialLimits from choosing root CollectLimit.
    // Nested limits then use the original BasicOperators strategy.
    if(!collect_root) {
        const auto output=logical->output();
        // Sorting only v cannot independently certify the renamed k key. The
        // Limit must receive its inner Sort fact through actual alias lineage.
        const auto sorted=scenario.alias_before_limit?c::LogicalPlan::Attributes{output.back()}:output;
        logical=make<c::Sort>(orders(*connection,sorted,false),true,logical);
    }
    auto qe=session->execute_plan(logical);
    auto wrapper=cast<e::SQLPlanningRDD>(qe->to_rdd());
    check(bool(wrapper),"Limit did not use original QueryExecution/SQLExecutionRDD");
    auto root=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());check(bool(root),"Limit native root missing");
    if (scenario.shape==Shape::Local && scenario.count==0 && !scenario.optimizations_off) {
        auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(150),0},p::SessionId(151));
        built.emplace(Built{std::move(execution),connection,runtime,false,scenario});
        return;
    }
    auto current=root;unsigned local=0,global=0;bool alias_order=false,intermediate_alias=false;Borrow<NativeDataSourcePlanningRDD> source;
    while(current) {
        if(auto narrow=cast<NativeNarrowPlanningRDD>(current)) {
            if(const auto project=cast<const e::ProjectExec>(narrow->region()))
                intermediate_alias|=!project->output().empty() && project->output()[0]->name()=="first_alias";
            if(const auto node=cast<const e::BaseLimitExec>(narrow->region())) {
                const auto certificate=narrow->limit_binding();check(bool(certificate),"actual BaseLimit has no certificate");
                certificate->validate(*node,*narrow->parent());
                for(const auto &order:certificate->required_input_ordering())
                    if(const auto attribute=cast<const c::AttributeReference>(order->child()))
                        alias_order|=attribute->name()=="renamed" || (scenario.duplicate_alias && attribute->name()=="again");

                check(narrow->get_num_partitions()==narrow->parent()->get_num_partitions() &&
                    narrow->dependencies()->size()==1 && narrow->dependencies()->at(0)->rdd_node()==narrow->parent()->native_core(),
                    "Limit changed real one-to-one parent/domain");
                if(certificate->scope()==NativeLimitScope::Local)++local;
                else {++global;check(narrow->get_num_partitions()==1,"Global Limit did not consume a true singleton");
                    const auto selected=cast<const e::GlobalLimitExec>(node);
                    check(selected && certificate->upper_bound()==selected->limit() && certificate->offset()==selected->offset(),
                        "Global certificate changed the actual selected slice fields");}
            }
            current=narrow->parent();
        } else if(auto shuffle=cast<NativeShuffledPlanningRDD>(current))current=shuffle->parent();
        else {source=cast<NativeDataSourcePlanningRDD>(current);break;}
    }
    check(source && source->get_num_partitions()==3 && splits->value==1,"Limit resplit or lost fixed source partitions");
    check(scenario.shape==Shape::Local ? local>0 && global==0 : global>0,"actual selected Limit family missing");
    if(scenario.alias_before_limit)check(alias_order,"fixture lost the actual renamed Limit input ordering");
    if(scenario.alias_chain)check(intermediate_alias,"optional-off fixture collapsed the actual alias chain");
    StorageSchema storage{{101,"pg_key",{},true},{109,"pg_value",{},true}};
    if(scenario.duplicate_alias)storage.insert(storage.begin()+1,{103,"pg_again",{},true});
    const auto before_export = services->compilations;
    const auto sealed = e::export_execution_rdd(wrapper);
    const auto after_export = services->compilations;
    check(sealed == wrapper->sql_core() && e::export_execution_rdd(wrapper) == sealed &&
        services->compilations == after_export, "repeated export must preserve the same core and sealed state");
    (void)before_export; // Metadata sessions remain part of the original Limit/Sort contract.
    auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(150),0},p::SessionId(151),storage);
    check(execution.query.validation && validate_plan(execution.query).size()==2 && execution.query.stages.size()==2,
        "Limit or adjacent Sort created an ordinary-operator materialization");
    check(execution.public_schema.fields.size()==(scenario.duplicate_alias?3U:2U) &&
        execution.public_schema.fields[0].name==(scenario.projected?"duplicate":scenario.alias_before_limit?"renamed":"key") &&
        execution.public_schema.fields.back().name==(scenario.projected?"duplicate":"value") &&
        execution.output_expr_ids.size()==execution.public_schema.fields.size(),
        "Limit public attributes were replaced with storage labels");
    if(scenario.duplicate_alias)check(execution.public_schema.fields[1].name=="again" &&
        execution.output_expr_ids[0]!=execution.output_expr_ids[1],"duplicate aliases lost distinct public ExprIds/labels");
    for(const auto &stage:execution.query.stages) {
        check(stage.tasks.size()==(stage.id==execution.query.result_stage?1U:3U),"Limit changed selected map/reducer domains");
        if(scenario.shape==Shape::Local && scenario.count==0 && stage.id!=execution.query.result_stage)
            check(native_task_validation_class(*stage.native_fragment)==83,"zero LocalLimit admitted an old Worker");
        if(stage.id!=execution.query.result_stage)check(stage.exchanges.size()==1 && stage.exchanges[0].kind==ExchangeKind::Gather,
            "Limit did not retain its actual singleton Exchange writer");
    }
    built.emplace(Built{std::move(execution),connection,runtime,false,scenario});

    });
    host.collect();
    host.close();
    built->planning_heap_closed = true;
    return std::move(*built);
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT),(1,10),(2,NULL),(3,30),(4,40))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (5::BIGINT,50::BIGINT),(6,NULL),(7,70),(NULL,NULL))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({a,b,a});
    const auto all="read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+","+sql_string(a.string())+"])";
    const auto total=oracle.query("SELECT * FROM "+all).rows;
    std::vector<Built> plans;
    for(bool ordered:{false,true}) for(const auto scenario:std::vector<Case>{{Shape::Local,ordered,2,0},
            {Shape::Global,ordered,4,0},{Shape::Global,ordered,4,2},{Shape::OffsetOnly,ordered,0,2}}) {
        plans.push_back(compile(fixed,scenario));
        check(plans.back().session_connection.expired() && plans.back().runtime.expired() && plans.back().planning_heap_closed,
            "Limit EP retained Session/native runtime/fixed-input owners");
    }
    plans.push_back(compile(fixed,{Shape::Global,true,4,2,true}));
    check(plans.back().session_connection.expired() && plans.back().runtime.expired() && plans.back().planning_heap_closed,
        "above-Limit Project EP retained its planning owners");
    plans.push_back(compile(fixed,{Shape::Global,true,4,2,false,true}));
    check(plans.back().session_connection.expired() && plans.back().runtime.expired() && plans.back().planning_heap_closed,
        "optional-optimization-off Limit EP retained its planning owners");
    plans.push_back(compile(fixed,{Shape::Global,true,4,0,false,false,true,false}));
    plans.push_back(compile(fixed,{Shape::Global,true,4,0,false,false,true,true}));
    plans.push_back(compile(fixed,{Shape::Global,true,4,0,false,false,true,false,true}));
    for(size_t i=plans.size()-3;i<plans.size();++i)
        check(plans[i].session_connection.expired() && plans[i].runtime.expired() && plans[i].planning_heap_closed,
            "alias-ordered Limit EP retained its planning owners");
    plans.push_back(compile(fixed,{Shape::Local,false,0,0,false,true}));
    // Root Collect is now exercised positively by native_collect_limit_rdd_execution.
    const auto zero=compile(fixed,{Shape::Local,false,0,0});
    check(zero.execution.query.stages.back().tasks.empty(),"default LIMIT0 did not retain its zero-partition LocalTableScan");
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    for(size_t iteration=0;iteration<plans.size()+1;++iteration) {
        const auto &built=plans[iteration%plans.size()];const auto scenario=built.scenario;
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(built.execution.query);
        const auto actual="SELECT pg_key AS key,pg_value AS value FROM read_parquet("+sql_string(result.string())+")";
        if(scenario.duplicate_alias)check(oracle.query("SELECT * FROM read_parquet("+sql_string(result.string())+
            ") WHERE pg_key IS DISTINCT FROM pg_again").rows==0,"duplicate alias slots no longer contain the same actual values");
        const auto expected_count=scenario.shape==Shape::Local?uint64_t(scenario.count)*(scenario.ordered_input?1:3):
            scenario.shape==Shape::Global?uint64_t(scenario.count):total-uint64_t(scenario.skip);
        check(oracle.query(actual).rows==expected_count,"Limit row count/offset-only changed");
        check(oracle.query("WITH a AS ("+actual+") SELECT * FROM a EXCEPT ALL SELECT * FROM "+all).rows==0,
            "Limit produced values or duplicate multiplicities outside the input bag");
        // No unique bag is asserted for unordered multi-partition LIMIT. Its
        // outer Sort still promises this exact final order, including NULLs.
        const std::string order=scenario.alias_before_limit?"value DESC NULLS LAST":"key DESC NULLS LAST,value DESC NULLS LAST";
        check(oracle.query("WITH a AS MATERIALIZED ("+actual+"),e AS (SELECT *,row_number() OVER (ORDER BY "+order+") AS r FROM a),"
            "x AS (SELECT *,row_number() OVER () AS r FROM a) (SELECT * FROM e EXCEPT ALL SELECT * FROM x) "
            "UNION ALL (SELECT * FROM x EXCEPT ALL SELECT * FROM e)").rows==0,"outer Sort lost final Limit row ordering");
        // Fixed Spark EliminateSorts.scala (Optimizer.scala:1711-1715)
        // may cross LocalLimit and remove its inner local Sort under the outer
        // Sort. GlobalLimit/Offset form the barrier for a unique ordered slice.
        if(scenario.ordered_input && scenario.shape!=Shape::Local) {
            auto expected="SELECT * FROM "+all+" ORDER BY key ASC NULLS FIRST,value ASC NULLS FIRST";
            if(scenario.shape!=Shape::OffsetOnly)expected+=" LIMIT "+std::to_string(scenario.count);
            else expected+=" LIMIT ALL";
            if(scenario.skip)expected+=" OFFSET "+std::to_string(scenario.skip);
            check(oracle.query("WITH e AS ("+expected+"),a AS ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
                "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
                "singleton ordered Limit differs from independent DuckDB slice oracle");
        }
        std::map<uint32_t,std::set<uint32_t>> selected;unsigned attempts=0;
        for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++attempts;selected[attempt.identity.stage_id].insert(attempt.identity.task_id);
        }
        check(selected.size()==2 && attempts==4,"Limit did not select three maps and one reducer exactly once");
        for(const auto &stage:built.execution.query.stages) {
            check(selected[stage.id].size()==stage.tasks.size(),"Limit selected Task cardinality changed");
            for(const auto &task:stage.tasks)check(selected[stage.id].count(task.id)==1,"Limit selected Task ID differs");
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
        std::cout<<"Native BaseLimit default Session/two-Worker slices and replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
