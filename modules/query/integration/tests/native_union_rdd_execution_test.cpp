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
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/rdd/dependency.hpp"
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
    throw std::runtime_error("expected unsupported/invalid Union boundary to reject");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"lemo-union-rdd-ep-XXXXXX").string();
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
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Union fixture has no hints"); }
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
enum class Consumer { None, Aliases, Computed, Filter, Chain, Empty };
struct Case {
    bool repeated=false, empty_branch=false, reorder_right=false, duplicate_labels=false, duplicate_output=false;
    Consumer consumer=Consumer::None;
    bool nonnull_right=false;
};
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<d::Connection> session_connection;
    std::weak_ptr<NativePlanningRuntime> runtime;
    bool planning_heap_closed = false;
    Case scenario;
    size_t tasks;
};
Built compile(const TableDefinition &left,const TableDefinition &right,Case scenario) {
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
    if(scenario.consumer!=Consumer::None) {
        // CombineUnions has its own Project-through-Union implementation in
        // the early Union batch. Exclude that optional entry as well as the
        // standalone projection rule; preserve the actual consumer RDDs.
        auto excluded=conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.PushProjectionThroughUnion"
            ",org.apache.spark.sql.catalyst.optimizer.CombineUnions"
            ",org.apache.spark.sql.catalyst.optimizer.ColumnPruning";
        if(scenario.consumer==Consumer::Filter || scenario.consumer==Consumer::Chain || scenario.consumer==Consumer::Empty)
            excluded+=",org.apache.spark.sql.catalyst.optimizer.PushDownPredicates"
                ",org.apache.spark.sql.catalyst.optimizer.PushPredicateThroughNonJoin";
        if(scenario.consumer==Consumer::Chain)
            excluded+=",org.apache.spark.sql.catalyst.optimizer.CollapseProject";
        conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
    }
    auto session=NativeReadSession::create(access, connection_lease,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration,NativeReadSessionOptions{});
    auto splits=make<SplitCounter>();
    const auto provider=make_native_fixed_read_builder(access, {{"left",left},{"right",right}}, NativeFixedSplitProvider::make(access, SplitCapture{splits},
        [](e::PlanningOwnerAccess &, const SplitCapture &capture, p::SourcePartitionDomain domain) {
            auto splits=std::get<0>(capture);
        ++splits->value;return p::fixed_source_domain_partitions(domain);
    }));
    const auto branch=[&](const std::string &name,const TableDefinition &table,bool empty,bool reorder) {
        auto query=test::scan_query_fixture(name,table);
        test::query_outputs(query,{{"key",test::query_column(query,1,"key")},{"value",test::query_column(query,1,"value")}});
        c::LogicalPlan::Ptr logical=build_catalyst_query(*connection,query,provider);
        if(empty)logical=make<c::Filter>(make<c::And>(
            make<c::IsNull>(logical->output()[0]),make<c::IsNull>(logical->output()[1])),logical);
        if(name=="right" && scenario.nonnull_right)
            logical=make<c::Filter>(make<c::IsNotNull>(logical->output()[0]),logical);
        if(name=="left" && scenario.duplicate_output) {
            const auto key=logical->output()[0];
            logical=make<c::Project>(c::Project::ProjectList{key,key},logical);
            check(logical->output()[0]->expr_id()==logical->output()[1]->expr_id(),
                "repeated ExprId fixture must use the same actual AttributeReference twice");
        } else if(reorder || scenario.duplicate_labels) {
            const auto output=logical->output();
            logical=make<c::Project>(c::Project::ProjectList{
                make<c::Alias>(output[reorder?1:0],scenario.duplicate_labels?"duplicate":"key"),
                make<c::Alias>(output[reorder?0:1],scenario.duplicate_labels?"duplicate":"value")},logical);
        }
        return logical;
    };
    const auto first=branch("left",left,scenario.empty_branch,false);
    const auto second=branch("right",right,false,scenario.reorder_right);
    c::LogicalPlan::Children children{first,second};if(scenario.repeated)children.push_back(first);
    c::LogicalPlan::Ptr logical=make<c::Union>(std::move(children));
    if(scenario.consumer==Consumer::Aliases && !scenario.repeated) {
        // These real Session refusals exercise the installed LP/read profile;
        // they are not an isolated test of the later PP-only check.
        const auto copy=logical->clone();
        const auto random=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(c::Rand::from_seed(3),"random")},copy);
        // Analysis rejects non-deterministic consumers before checking the expression family.
        rejects([&]{session->execute_plan(random)->executed_plan();},
            "native read Union requires deterministic Project/Filter consumers");
        const auto limited=c::Limit::apply(make<c::Literal>(d::Value::INTEGER(1)),copy);
        const auto prepared=session->execute_plan(limited)->executed_plan();
        check(prepared && splits->value==0,
            "Union Limit preparation must remain metadata-only before the actual RDD domain is requested");
    }
    if(scenario.consumer==Consumer::Aliases) {
        const auto output=logical->output();
        logical=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(output[1],"duplicate"),make<c::Alias>(output[0],"duplicate")},logical);
    } else if(scenario.consumer==Consumer::Computed) {
        const auto output=logical->output();
        logical=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(make<c::IsNull>(output[1]),"duplicate"),
            make<c::Alias>(output[0],"duplicate")},logical);
    } else if(scenario.consumer==Consumer::Filter || scenario.consumer==Consumer::Empty) {
        const auto output=logical->output();
        const c::Expression::Ptr condition=scenario.consumer==Consumer::Empty
            ? c::Expression::Ptr(make<c::And>(make<c::IsNull>(output[0]),make<c::IsNull>(output[1])))
            : c::Expression::Ptr(make<c::IsNotNull>(output[1]));
        logical=make<c::Filter>(condition,logical);
    } else if(scenario.consumer==Consumer::Chain) {
        const auto output=logical->output();
        logical=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(output[1],"first"),make<c::Alias>(output[0],"second")},logical);
        logical=make<c::Filter>(make<c::IsNotNull>(logical->output()[0]),logical);
        const auto filtered=logical->output();
        logical=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(make<c::IsNull>(filtered[0]),"duplicate"),
            make<c::Alias>(filtered[1],"duplicate")},logical);
    }
    auto qe=session->execute_plan(logical);
    const auto wrapper=cast<e::SQLPlanningRDD>(qe->to_rdd());
    check(bool(wrapper),"Union omitted actual QueryExecution/SQLExecutionRDD");
    const auto root=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
    check(bool(root),"Union omitted its actual native RDD root");
    auto owner=root;size_t consumers=0,projects=0,filters=0;
    while(const auto narrow=cast<NativeNarrowPlanningRDD>(owner)) {
        const auto project=cast<const e::ProjectExec>(narrow->region());
        const auto filter=cast<const e::FilterExec>(narrow->region());
        check(bool(project) || bool(filter),"Union consumer escaped actual P/F");
        for(const auto &expression:narrow->region()->expressions())
            check(expression && expression->deterministic(),"Union consumer lost deterministic qualification");
        const auto dependencies=narrow->dependencies();
        const auto dependency=dependencies->size()==1
            ? std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(dependencies->front()) : nullptr;
        check(dependency && dependency->rdd()==narrow->parent()->native_core() && *narrow->partitions()==*narrow->parent()->partitions(),
            "Union consumer changed its actual one-to-one partition identity");
        ++consumers;projects+=bool(project);filters+=bool(filter);owner=narrow->parent();
    }
    const auto actual=cast<NativeUnionPlanningRDD>(owner);
    const bool retained_consumer=scenario.consumer==Consumer::None ? root==actual : consumers>0;
    if(!retained_consumer)
        std::cerr<<"UNION_CONSUMER_PLAN consumer="<<int(scenario.consumer)<<" projects="<<projects<<" filters="<<filters
            <<" excluded="<<conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")
            <<"\noptimized:\n"<<qe->optimized_plan()->tree_string()<<"physical:\n"<<qe->executed_plan()->tree_string();
    check(retained_consumer,"default chain eliminated the actual upper Union P/F consumer");
    if(scenario.consumer==Consumer::Filter || scenario.consumer==Consumer::Empty || scenario.consumer==Consumer::Chain)
        check(filters>=1,"optional predicate exclusions did not retain an actual upper Union Filter");
    if(scenario.consumer==Consumer::Chain)
        check(projects>=2 && consumers>=3,"optional Project exclusions did not retain actual upper Union P/F chain");
    if(scenario.consumer==Consumer::Filter)
        check(!root->region()->output()[1]->nullable(),"actual upper Union Filter lost nullable refinement");
    check(actual && actual->parents().size()==(scenario.repeated?3U:2U),"default Planner lost actual Union branch occurrences");
    actual->validate();
    const auto physical=cast<const e::UnionExec>(actual->region());
    check(physical && actual->region()->output_ordering().empty() &&
        bool(cast<const c::UnknownPartitioning>(physical->output_partitioning())),
        "Union acquired inherited branch ordering/partitioning");
    const auto fields=physical->output();size_t tasks=0;std::set<const NativeDataSourcePlanningRDD *> unique_sources;
    std::vector<Borrow<NativeFixedInput>> inputs;
    const auto dependencies=actual->dependencies();check(dependencies->size()==actual->parents().size(),"Union omitted a branch RangeDependency");
    const auto partitions=actual->partitions();
    for(size_t side=0;side<actual->parents().size();++side) {
        const auto parent=actual->parents()[side];const auto parent_parts=parent->partitions();
        check(parent_parts->size()==(side==1?right.files.size():left.files.size()),"Union changed actual source partition domain");
        const auto dependency=std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(dependencies->at(side));
        check(dependency && dependency->rdd()==parent->native_core(),"Union dependency lost actual branch owner");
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
        while(const auto narrow=cast<NativeNarrowPlanningRDD>(current))current=narrow->parent();
        const auto source=cast<NativeDataSourcePlanningRDD>(current);
        check(bool(source),"Union branch escaped its actual Source/PF domain");
        if(unique_sources.insert(&*source).second)inputs.emplace_back(source->input());
    }
    check(tasks==size_t(actual->get_num_partitions()) && tasks==partitions->size() && splits->value==int(unique_sources.size()),
        "Union deduplicated occurrences or rediscovered an actual SourceRDD");
    const auto first_output=actual->parents()[0]->region()->output();
    for(size_t i=0;i<fields.size();++i) {
        bool nullable=false;for(const auto &parent:actual->parents())nullable|=parent->region()->output()[i]->nullable();
        check(fields[i]->expr_id()==first_output[i]->expr_id() && fields[i]->nullable()==nullable,
            "Union output lost first branch identity or merged nullable contract");
    }
    const auto published=root->region()->output();
    check(published.size()==2,"Union consumer changed its requested two-column result");
    if(scenario.nonnull_right)
        check(actual->parents()[0]->region()->output()[0]->nullable() &&
            !actual->parents()[1]->region()->output()[0]->nullable() && fields[0]->nullable(),
            "Union common nullability did not merge actual nullable/nonnullable branch outputs");
    StorageSchema storage{{101,"published_key",encode_duckdb_storage_type(published[0]->data_type()),true},
        {109,"published_value",encode_duckdb_storage_type(published[1]->data_type()),true}};
    const auto before_export = services->compilations;
    const auto sealed = e::export_execution_rdd(wrapper);
    const auto after_export = services->compilations;
    check(sealed == wrapper->sql_core() && e::export_execution_rdd(wrapper) == sealed &&
        services->compilations == after_export, "repeated export must preserve the same core and sealed state");
    check(after_export == before_export, "refused direct-compute domain must not fabricate a Task compilation");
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
    if(scenario.consumer==Consumer::None)
        check(execution.public_schema.fields[0].name==(scenario.duplicate_labels?"duplicate":"key") &&
            execution.public_schema.fields[1].name==(scenario.duplicate_labels?"duplicate":scenario.duplicate_output?"key":"value"),
            "Union changed requested first-side public labels");
    for(size_t i=0;i<published.size();++i)check(execution.output_expr_ids[i]==published[i]->expr_id() &&
        execution.public_schema.fields[i].name==published[i]->name() &&
        execution.public_schema.fields[i].nullable==published[i]->nullable(),
        "Union consumer changed actual root public column identity/name/nullability");
    built.emplace(Built{std::move(execution),connection,runtime,false,scenario,tasks});

    });
    host.collect();
    host.close();
    built->planning_heap_closed = true;
    return std::move(*built);
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet",cfile=directory.path/"c.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (3::BIGINT,30::BIGINT),(4,NULL),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (8::BIGINT,80::BIGINT),(8,80),(NULL,90))t(key,value)) TO "+sql_string(cfile.string())+" (FORMAT PARQUET)");
    const auto left=discover_parquet_table({a,b}),right=discover_parquet_table({cfile});
    std::vector<Case> cases{{},{true,false,false,false},{false,true,false,false},
        {false,false,true,true},{true,true,true,true},{false,false,true,false,true}};
    for(bool repeated:{false,true}) {
        cases.push_back({repeated,false,false,false,false,Consumer::Aliases});
        cases.push_back({repeated,false,true,true,false,Consumer::Computed});
        cases.push_back({repeated,false,false,false,false,Consumer::Filter,true});
        cases.push_back({repeated,false,false,false,false,Consumer::Chain});
        cases.push_back({repeated,false,false,false,false,Consumer::Empty});
    }
    std::vector<Built> plans;
    for (const auto &scenario : cases) {
        try {
            plans.push_back(compile(left, right, scenario));
        } catch (const std::exception &error) {
            throw std::runtime_error("Union scenario " + std::to_string(plans.size()) +
                " consumer=" + std::to_string(int(scenario.consumer)) + ": " + error.what());
        }
    }
    for(const auto &built:plans) {
        check(built.planning_heap_closed && built.session_connection.expired() && built.runtime.expired(),"Union EP retained Session/runtime");
        check(built.planning_heap_closed,"Union EP retained fixed-source roots past heap close");
    }
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    std::vector<size_t> schedule;
    for(size_t i=0;i<plans.size();++i)schedule.push_back(i);
    schedule.push_back(0); // Original root-Union artifact replay remains mandatory.
    schedule.push_back(6); // First upper-P/F artifact must independently replay.
    size_t base_selected=0,total_selected=0;
    for(size_t iteration=0;iteration<schedule.size();++iteration) {
        const auto index=schedule[iteration];const auto &built=plans[index];const auto scenario=built.scenario;
        const auto l=std::string("SELECT key AS x,")+(scenario.duplicate_output?"key AS y":"value AS y")+" FROM read_parquet(["+sql_string(a.string())+","+sql_string(b.string())+"])"+
            (scenario.empty_branch?" WHERE key IS NULL AND value IS NULL":"");
        const auto r=std::string("SELECT ")+(scenario.reorder_right?"value AS x,key AS y":"key AS x,value AS y")+
            " FROM read_parquet("+sql_string(cfile.string())+")"+(scenario.nonnull_right?" WHERE key IS NOT NULL":"");
        const auto united="("+l+") UNION ALL ("+r+")"+(scenario.repeated?" UNION ALL ("+l+")":"");
        std::string expected=united;
        if(scenario.consumer==Consumer::Aliases)expected="SELECT u.y AS x,u.x AS y FROM ("+united+")u";
        else if(scenario.consumer==Consumer::Computed)expected="SELECT u.y IS NULL AS x,u.x AS y FROM ("+united+")u";
        else if(scenario.consumer==Consumer::Filter)expected="SELECT u.x,u.y FROM ("+united+")u WHERE u.y IS NOT NULL";
        else if(scenario.consumer==Consumer::Chain)expected="SELECT u.y IS NULL AS x,u.x AS y FROM ("+united+")u WHERE u.y IS NOT NULL";
        else if(scenario.consumer==Consumer::Empty)expected="SELECT u.x,u.y FROM ("+united+")u WHERE u.x IS NULL AND u.y IS NULL";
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
        total_selected+=attempts;if(index<6)base_selected+=attempts;
        check(built.execution.query.stages.size()==1 && built.execution.query.stages[0].tasks.size()==built.tasks,
            "Union execution mutated the replayable original artifact");
        std::cout<<"NATIVE_UNION_CONSUMER consumer="<<int(scenario.consumer)<<" repeated="<<scenario.repeated
            <<" tasks="<<attempts<<" replay="<<(iteration>=plans.size())<<'\n';
    }
    check(base_selected==25 && total_selected==68 && schedule.size()==18,
        "Union original 7 executions/25 selected or upper-consumer 18 executions/68 selected matrix changed");
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto root=util::ThreadContext::bind_root();Directory directory;run(directory);directory.success=true;
        std::cout<<"Actual Union default Session/two-Worker branch domains, duplicate bags and replay passed\n";return 0;
    } catch(const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
