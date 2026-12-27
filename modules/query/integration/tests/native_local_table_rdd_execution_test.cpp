#include "../../../../tests/support/semantic_call_site.hpp"
#include <spawn.h>
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/master/task_scheduler.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/protocol/result_journal.hpp"
#include "lemo/client/cluster.hpp"
#include "lemo/common/environment.hpp"
#include "lemo/common/durable_metadata.hpp"
#include <transport.pb.h>
#include <chrono>
#include <algorithm>
#include <sys/wait.h>
#include <cerrno>
extern char **environ;
#include <thread>
#include <cstdlib>
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/limit.hpp"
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
        auto text=(fs::temp_directory_path()/"lemo-local-table-rdd-ep-XXXXXX").string();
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
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("LocalTable fixture has no hints"); }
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
std::shared_ptr<const NativeLocalRelationData> snapshot(const NativePlanningConnection &owner,const std::string &sql) {
    auto connection=owner.get();
    auto result=connection->Query(sql);if(result->HasError())throw std::runtime_error(result->GetError());
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    std::vector<std::reference_wrapper<d::DataChunk>> refs;
    while(auto chunk=result->Fetch())chunks.push_back(std::move(chunk));
    for(auto &chunk:chunks)refs.emplace_back(*chunk);
    return std::make_shared<NativeLocalRelationData>(owner,result->GetTypes(),refs);
}
class ForeignData final : public c::LocalRelationData {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<ForeignData>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    ForeignData(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : LocalRelationData(access) {}
    uint64_t row_count() const override { return 1; }
    const d::vector<d::LogicalType> &types() const override {
        static const d::vector<d::LogicalType> types{d::LogicalType::BIGINT,d::LogicalType::VARCHAR}; return types;
    }
    bool equals(const c::LocalRelationData &other) const override { return this==&other; }
};
enum class Negative { None, Foreign, Streaming, ZeroColumns, Shuffle, Project, EmptyRelation, CollectZero, CollectEmpty, ZeroProject, ZeroFilter, ZeroLimit, ZeroBaseLimit, OneRow, OneRowNull, OneRowFalse, Filter, Pipeline, FalsePipeline, GlobalLimit, GlobalOffset, TopK, LocalSort };
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<d::Connection> session_connection;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::weak_ptr<d::Connection> snapshot_connection;
    std::weak_ptr<const NativeLocalRelationData> data;
    std::weak_ptr<NativeLocalTableRDD> rdd;
    std::string oracle;
    bool planning_heap_closed = false;
    bool local_order=false;
    bool final_order=false;
};
Built compile(const std::string &sql,std::optional<int32_t> parallelism,Negative negative=Negative::None,int32_t upper=2,bool descending=true) {
    std::optional<Built> built;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread_context = util::ThreadContext::bind_root();

    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    // Slice/ownership contracts need a diagnostic origin, not repeated symbolization.
    const auto origin = "LocalTable kind=" + std::to_string(static_cast<int>(negative))
        + " parallelism=" + (parallelism ? std::to_string(*parallelism) : "unset")
        + " upper=" + std::to_string(upper) + " descending=" + std::to_string(descending);
    context->set_call_site(util::CallSite{origin, std::string(__FILE__) + ": " + origin});
    auto services=Services::create(runtime,context);
    auto connection_lease = NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_lease.get();
    auto snapshot_owner=NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
    auto snapshot_connection=snapshot_owner.get();
    auto data=snapshot(snapshot_owner,sql);
    if(negative==Negative::ZeroColumns) {
        d::DataChunk zero;zero.InitializeEmpty({});zero.SetChildCardinality(3);
        data=std::make_shared<NativeLocalRelationData>(snapshot_owner,d::vector<d::LogicalType>{},
            std::vector<std::reference_wrapper<d::DataChunk>>{zero});
    }
    c::LogicalPlan::Attributes attributes;
    for(const auto &type:data->types()) {
        const auto id=c::ExprId::new_expr_id();(void)c::ExprId::new_expr_id();
        attributes.push_back(make<c::AttributeReference>("duplicate",type,true,c::Metadata{},id));
    }
    Borrow<c::LocalRelationData> rows=negative==Negative::Foreign?
        Borrow<c::LocalRelationData>(make<ForeignData>()):catalyst_local_relation_data(data);
    c::LogicalPlan::Ptr logical=make<c::LocalRelation>(attributes,rows,negative==Negative::Streaming);
    const bool singleton=negative==Negative::OneRow || negative==Negative::OneRowNull || negative==Negative::OneRowFalse;
    if(singleton) {
        auto seed=make<c::OneRowRelation>();
        logical=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(make<c::Literal>(negative==Negative::OneRowNull?d::Value(d::LogicalType::BIGINT):d::Value::BIGINT(7)),"duplicate"),
            make<c::Alias>(make<c::Literal>(d::Value(d::LogicalType::VARCHAR)),"duplicate")},seed);
        if(negative==Negative::OneRowFalse)
            logical=make<c::Filter>(make<c::Literal>(d::Value::BOOLEAN(false)),logical);
    }
    if(negative==Negative::Shuffle)logical=make<c::Repartition>(1,true,logical);
    if(negative==Negative::Project || negative==Negative::Pipeline || negative==Negative::FalsePipeline)logical=make<c::Project>(c::Project::ProjectList{
        make<c::Alias>(attributes.at(0),"renamed"),attributes.at(1)},logical);
    if(negative==Negative::Filter || negative==Negative::Pipeline || negative==Negative::GlobalLimit || negative==Negative::GlobalOffset)
        logical=make<c::Filter>(make<c::IsNotNull>(logical->output()[0]),logical);
    if(negative==Negative::FalsePipeline)logical=make<c::Filter>(make<c::Literal>(d::Value::BOOLEAN(false)),logical);
    if(negative==Negative::TopK || negative==Negative::LocalSort)logical=make<c::Project>(c::Project::ProjectList{logical->output()[0],logical->output()[1]},
        make<c::Filter>(make<c::Literal>(d::Value::BOOLEAN(true)),logical));
    if(negative==Negative::ZeroProject)logical=make<c::Project>(c::Project::ProjectList{make<c::Alias>(attributes[0],"changed"),attributes[1]},logical);
    if(negative==Negative::ZeroFilter)logical=make<c::Filter>(make<c::IsNotNull>(attributes[0]),logical);
    if(negative==Negative::ZeroLimit)logical=c::Limit::apply(make<c::Literal>(d::Value::INTEGER(0)),logical);
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    if(negative==Negative::ZeroProject || negative==Negative::ZeroFilter || negative==Negative::ZeroLimit)
        conf->set_conf_string("spark.sql.optimizer.excludedRules",conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation,org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation,org.apache.spark.sql.catalyst.optimizer.EliminateLimits");
    if(singleton)conf->set_conf_string("spark.sql.optimizer.excludedRules",
        conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
        ",org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation,org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation,org.apache.spark.sql.catalyst.optimizer.PruneFilters,org.apache.spark.sql.catalyst.optimizer.ConstantFolding");
    if(negative==Negative::Project || negative==Negative::Filter || negative==Negative::Pipeline || negative==Negative::FalsePipeline || negative==Negative::GlobalLimit || negative==Negative::GlobalOffset || negative==Negative::TopK || negative==Negative::LocalSort)conf->set_conf_string("spark.sql.optimizer.excludedRules",
        conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or(std::string{})+",org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation,org.apache.spark.sql.catalyst.optimizer.PruneFilters,org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation,org.apache.spark.sql.catalyst.optimizer.ConstantFolding");
    NativeReadSessionOptions options;options.planner.leaf_node_default_parallelism=parallelism;
    NativeReadSession::Ptr session;
    try {
        session=NativeReadSession::create(access, connection_lease,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
            make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
            NativeReadCachePolicy::DisabledRegistration,options);
    } catch(const std::exception &error) { throw ObservedFailure(Phase::Session,error.what()); }
    Borrow<e::SQLPlanningRDD> wrapper;
    try { auto qe=session->execute_plan(logical);wrapper=cast<e::SQLPlanningRDD>(qe->to_rdd()); }
    catch(const std::exception &error) { throw ObservedFailure(Phase::ToRDD,error.what()); }
    const StorageSchema storage{{17,"stored_key",encode_duckdb_storage_type(d::LogicalType::BIGINT),true},
        {83,"stored_value",encode_duckdb_storage_type(d::LogicalType::VARCHAR),true}};
    if(singleton) {
        const auto root=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
        check(bool(root),"OneRow native root missing");
        const auto seed=find_native_one_row_input(*root);
        if(negative==Negative::OneRow) {
            auto backend=make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)));
            auto shuffled=cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(
                make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),root->region()),root));
            check(shuffled && shuffled->parent()==root && shuffled->get_num_partitions()==1,
                "OneRow Single Shuffle lost its actual singleton producer");
            auto empty=cast<NativeEmptyPlanningRDD>(backend->collect_limit(make<e::CollectLimitExec>(0,root->region()),root));
            check(empty && empty->get_num_partitions()==1 && empty->region()->output().size()==root->region()->output().size(),
                "OneRow Collect(0) lost its empty Single output or business schema");
        }
        check(seed && seed->get_num_partitions()==1 && seed->region()->output().empty() &&
            seed->region()->output_partitioning()->num_partitions()==0 && seed->dependencies()->empty(),
            "OneRowRelation changed its zero-column/Unknown0/single-partition source contract");
        auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(170),0},p::SessionId(171),storage);
        const auto &stage=execution.query.stages.front();
        check(execution.query.stages.size()==1 && stage.tasks.size()==1 && stage.tasks[0].inputs.empty() &&
            stage.tasks[0].input_ports.empty() && stage.native_fragment->sources.empty(),
            "OneRowRelation fabricated external input or extra Tasks");
        built.emplace(Built{std::move(execution),connection,runtime,snapshot_connection,data,{},sql,false});
        return;
    }
    if(negative==Negative::EmptyRelation || negative==Negative::CollectZero || negative==Negative::CollectEmpty ||
        negative==Negative::ZeroProject || negative==Negative::ZeroFilter || negative==Negative::ZeroLimit || negative==Negative::ZeroBaseLimit) {
        if(negative==Negative::EmptyRelation || negative==Negative::CollectZero || negative==Negative::CollectEmpty || negative==Negative::ZeroBaseLimit) {
            auto backend=make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)));
            e::SparkPlan::Ptr physical;
            if(negative==Negative::EmptyRelation)physical=make<e::EmptyRelationExec>(logical);
            else if(negative==Negative::ZeroBaseLimit)physical=make<e::LocalLimitExec>(0,wrapper->sql_rdd()->region());
            else physical=make<e::CollectLimitExec>(negative==Negative::CollectZero?0:2,wrapper->sql_rdd()->region());
            physical->bind_rdd_backend(backend);
            wrapper=make<e::SQLPlanningRDD>(physical->execute(),*conf);
        }
        auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(170),0},p::SessionId(171),storage);
        const bool single=negative==Negative::CollectZero || negative==Negative::CollectEmpty || negative==Negative::ZeroLimit;
        check(execution.query.stages.size()==1 && execution.query.stages.front().tasks.size()==size_t(single?1:0),
            "empty PP/optional-off chain changed Spark partition semantics");
        built.emplace(Built{std::move(execution),connection,runtime,snapshot_connection,data,{},sql,false});
        return;
    }
    if(negative==Negative::LocalSort) {
        auto backend=make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)));
        const auto parent=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
        auto order=make<c::SortOrder>(parent->region()->output()[0],descending?c::SortDirection::descending():c::SortDirection::ascending());
        auto second=make<c::SortOrder>(parent->region()->output()[1],c::SortDirection::ascending());
        auto physical=make<e::SortExec>(c::SortOrder::Ordering{order,second},false,parent->region());
        physical->bind_rdd_backend(backend);wrapper=make<e::SQLPlanningRDD>(physical->execute(),*conf);
        auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(170),0},p::SessionId(171),storage);
        check(execution.query.stages.size()==1 && execution.query.stages.front().tasks.size()==size_t(parent->get_num_partitions()) &&
            execution.query.stages.front().exchanges.empty(),"LocalTable local Sort changed its actual narrow partition domain");
        std::string oracle="SELECT 1::BIGINT,NULL::VARCHAR WHERE FALSE";
        if(parent->get_num_partitions()) {
            oracle.clear();const auto count=data->row_count(),parts=uint64_t(parent->get_num_partitions());
            for(uint64_t i=0;i<parts;++i) {
                const auto begin=i*count/parts,end=(i+1)*count/parts;if(i)oracle+=" UNION ALL ";
                oracle+="(SELECT k,v FROM (SELECT * FROM ("+sql+") t LIMIT "+std::to_string(end-begin)+" OFFSET "+std::to_string(begin)+") p ORDER BY k "+
                    (descending?"DESC NULLS LAST":"ASC NULLS FIRST")+",v ASC NULLS FIRST)";
            }
        }
        built.emplace(Built{std::move(execution),connection,runtime,snapshot_connection,data,{},oracle,false,true});return;
    }
    if(negative==Negative::TopK) {
        auto backend=make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)));
        const auto parent=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
        auto order=make<c::SortOrder>(parent->region()->output()[0],descending?c::SortDirection::descending():c::SortDirection::ascending());
        auto second=make<c::SortOrder>(parent->region()->output()[1],c::SortDirection::ascending());
        auto physical=make<e::TakeOrderedAndProjectExec>(upper,c::SortOrder::Ordering{order,second},
            e::TakeOrderedAndProjectExec::NamedList{parent->region()->output()[0],parent->region()->output()[1]},parent->region(),1);
        physical->bind_rdd_backend(backend);wrapper=make<e::SQLPlanningRDD>(physical->execute(),*conf);
        auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(170),0},p::SessionId(171),storage);
        const bool gather=parent->get_num_partitions()>1;
        check(execution.query.stages.size()==size_t(gather?2:1) && execution.query.stages.back().tasks.size()==1,
            "LocalTable TopK changed Spark candidate/gather/final stages");
        const auto oracle="SELECT * FROM ("+sql+") t ORDER BY k "+(descending?"DESC NULLS LAST":"ASC NULLS FIRST")+",v ASC NULLS FIRST LIMIT "+std::to_string(upper-1)+" OFFSET 1";
        built.emplace(Built{std::move(execution),connection,runtime,snapshot_connection,data,{},oracle,false,false,true});return;
    }
    if(negative==Negative::GlobalLimit || negative==Negative::GlobalOffset) {
        auto backend=make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)));
        const auto parent=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
        e::SparkPlan::Ptr physical=parent->region();
        const bool offset_only=negative==Negative::GlobalOffset;
        if(!offset_only)physical=make<e::LocalLimitExec>(upper,physical);
        physical=make<e::GlobalLimitExec>(offset_only?-1:upper,physical,offset_only || upper>0?1:0);
        physical=make<e::exchange::EnsureRequirements>()->apply(physical);
        physical=make<e::FilterExec>(make<c::IsNotNull>(physical->output()[0]),physical);
        physical=make<e::ProjectExec>(c::Project::ProjectList{physical->output()[0],physical->output()[1]},physical);
        physical->bind_rdd_backend(backend);wrapper=make<e::SQLPlanningRDD>(physical->execute(),*conf);
        auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(170),0},p::SessionId(171),storage);
        check(execution.query.stages.size()==2 && execution.query.stages.front().tasks.size()==size_t(parent->get_num_partitions()) &&
            execution.query.stages.back().tasks.size()==1 && !execution.query.stages.front().exchanges.empty(),
            "LocalTable GlobalLimit omitted its actual Single Exchange or changed map/reducer counts");
        // Identical rows make the independent bag oracle exact even when
        // unordered Gather chooses an arbitrary source partition first.
        const auto oracle="SELECT * FROM ("+sql+") t WHERE k IS NOT NULL LIMIT "+
            std::to_string(offset_only?10000:std::max(0,upper-1))+" OFFSET "+std::to_string(offset_only || upper>0?1:0);
        built.emplace(Built{std::move(execution),connection,runtime,snapshot_connection,data,{},oracle,false});return;
    }
    if(negative==Negative::Shuffle) {
        try { (void)lower_native_rdd_execution(wrapper,{p::PlanId(170),0},p::SessionId(171),storage); }
        catch(const std::exception &error) { throw ObservedFailure(Phase::Lower,error.what()); }
        throw FixtureFailure("LocalTable composition was unexpectedly enabled");
    }
    check(bool(wrapper),"LocalTable did not use original QueryExecution/SQLExecutionRDD");
    auto root=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
    auto local=cast<NativeLocalTablePlanningRDD>(find_native_partition_input(*root));
    check(local && typeid(*local->typed_core())==typeid(NativeLocalTableRDD) && local->region()==local->scan() &&
        local->native_data()==native_local_relation_data(*rows) && local->native_data()->shares_backing(*data) && local->dependencies()->empty() && local->task_inputs().empty(),
        "LocalTable root is not its actual independent native-owned RDD");
    check(parallelism && *parallelism>0 && local->leaf_node_default_parallelism()==*parallelism &&
        local->slice_offset()==0 && local->slice_count()==data->row_count() && local->get_num_partitions()==int32_t(data->row_count()?std::min<uint64_t>(data->row_count(),uint64_t(*parallelism)):0),
        "LocalTable changed explicit leaf parallelism or its real full slice");
    const auto parts=local->partitions();
    for(size_t i=0;i<parts->size();++i) {
        const auto part=std::dynamic_pointer_cast<const NativeLocalTableRDDPartition>(parts->at(i));
        const auto begin=(uint64_t(i)*data->row_count())/parts->size(), end=(uint64_t(i+1)*data->row_count())/parts->size();
        check(part && part->index()==int32_t(i) && part->offset()==begin && part->count()==end-begin,
            "LocalTable RDD lost its actual Spark Partition");
    }
    const auto partitioning=cast<const c::UnknownPartitioning>(local->scan()->output_partitioning());
    check(bool(partitioning),"collection adapter rewrote Spark LocalTableScan UnknownPartitioning");
    check(services->compilations == 0, "independent planning view must not compile before export");
    auto execution=[&] {
        try {
            const auto sealed = e::export_execution_rdd(wrapper);
            check(sealed == wrapper->sql_core() && services->compilations == 1,
                "owner export must seal the same independent core exactly once");
            check(e::export_execution_rdd(wrapper) == sealed && services->compilations == 1,
                "repeated export must reuse the original sealed computation");
            return lower_native_rdd_execution(wrapper,{p::PlanId(170),0},p::SessionId(171),storage); }
        catch(const std::exception &error) { throw ObservedFailure(Phase::Lower,error.what()); }
    }();
    check(execution.query.validation && validate_plan(execution.query).size()==1 && execution.query.stages.size()==1,
        "independent LocalTable acquired extra Stage or failed formal validation");
    const auto &stage=execution.query.stages.front();
    check(stage.id==execution.query.result_stage && stage.tasks.size()==parts->size() && stage.exchanges.empty() && stage.native_fragment &&
        stage.native_fragment->sources.empty() && stage.native_fragment->output_schema==storage,
        "LocalTable Values has an external source, Exchange or changed storage schema");
    for(size_t i=0;i<stage.tasks.size();++i) {
        const auto &task=stage.tasks[i];
        check(task.id==i && task.partition_id==i && task.inputs.empty() && task.input_ports.empty() && !task.native_variant,
            "LocalTable Task has dummy input/port, variant or a false partition domain");
        auto spec=StageTaskBase(stage,task.native_variant).bind(task,{"collection",stage.id,task.id,0},"/tmp/collection-task");
        const auto decoded=decode_task_spec(encode_task_spec(spec));
        check(decoded.collection_partition==spec.collection_partition && stage.native_variants.empty(),
            "collection Task wire lost its Partition or created per-partition computation variants");
        if(stage.tasks.size()>1) {
            check(spec.collection_partition==i && required_task_protocol(spec)==lemo::current_task_protocol && !task_protocol_compatible(spec, lemo::current_task_protocol + 1),
                "collection Task dispatch admitted an old Worker or lost its real index");
            auto retry=spec;retry.identity.attempt_id=1;
            check(decode_task_spec(encode_task_spec(retry)).collection_partition==i,"retry changed collection Partition");
            auto invalid=spec;invalid.collection_partition.reset();
            bool refused=false;try{validate_task_spec(invalid);}catch(const std::runtime_error &error){
                check(std::string(error.what()).find("requires its actual Task Partition")!=std::string::npos,
                    "missing Partition failed at an unrelated boundary");refused=true;
            }
            check(refused,"collection Task without a Partition was accepted");
            invalid=spec;invalid.collection_partition=uint32_t(stage.tasks.size());refused=false;
            try{validate_task_spec(invalid);}catch(const std::runtime_error &error){
                check(std::string(error.what()).find("invalid parallel collection Task binding")!=std::string::npos,
                    "foreign Partition failed at an unrelated boundary");refused=true;
            }
            check(refused,"collection Task outside the RDD domain was accepted");
        }
    }
    if(stage.tasks.size()>1) {
        auto invalid=execution.query;invalid.validation.reset();invalid.stages.front().tasks[1].partition_id=0;
        bool refused=false;try{validate_plan(invalid);}catch(const std::invalid_argument &){refused=true;}
        check(refused,"collection Stage accepted duplicate Partition coverage");
    }
    check(execution.public_schema.fields.size()==2 && execution.output_expr_ids.size()==2 &&
        execution.public_schema.fields[0].name==root->region()->output()[0]->name() && execution.public_schema.fields[1].name==root->region()->output()[1]->name() &&
        execution.output_expr_ids[0]==root->region()->output()[0]->expr_id() && execution.output_expr_ids[1]==root->region()->output()[1]->expr_id() &&
        execution.output_expr_ids[0]!=execution.output_expr_ids[1],"LocalTable public ordinal/ExprId/duplicate labels changed");
    check(services->compilations==2,"independent LocalTable requires one owner seal and one EP encoding");
    built.emplace(Built{std::move(execution),connection,runtime,snapshot_connection,data,local->typed_core(),(negative==Negative::Filter || negative==Negative::Pipeline)?"SELECT * FROM ("+sql+")t WHERE k IS NOT NULL":negative==Negative::FalsePipeline?"SELECT * FROM ("+sql+")t WHERE FALSE":sql,false});

    });
    host.collect();
    host.close();
    built->planning_heap_closed = true;
    return std::move(*built);
}
void zero_result_service(const Directory &directory,const CompiledQuery &plan,const fs::path &cli) {
    const auto schema=logical_scalar_schema(stage_output_schema(plan.stages.back(),plan.result_port));
    const auto query=test::scan_query_fixture("orders",TableDefinition({directory.path/"unused-description.parquet"},schema));
    for(bool retained:{false,true}) {
        const auto root=directory.path/(retained?"empty-retained-service":"empty-ephemeral-service");
        const auto archive=root.parent_path()/"fixture-catalog";
        QueryConsumptionOptions consumption;
        if (retained) {
            fs::create_directories(archive);
            auto journal=std::make_shared<ResultJournal>();
            journal->catalog="127.0.0.1:9000";
            journal->storage="hdfs://zero-contract/results";
            journal->restore=[archive](const auto &,const auto &,auto &,const fs::path &session,const auto &) {
                fs::copy(archive,session/"result-history",fs::copy_options::recursive);
            };
            journal->update=[archive](const wire::ResultJournalUpdate &update) {
                check(update.key().name().rfind("q-",0)==0,"unexpected archive key");
                const auto path=archive/(update.key().name().substr(2)+".pb");
                if(update.erase()) durable_metadata::erase(path);
                else durable_metadata::write(path,update.entry().history().SerializeAsString());
            };
            consumption.journal=std::move(journal);
        }
        std::atomic<bool> entered{false};
        const auto start=[&] {
            return std::make_unique<ClusterQueryService>(Endpoint{"127.0.0.1",0},"127.0.0.1",root,NetworkOptions{},5000,
                [&](const NativeQuery &,uint32_t,const std::string &principal,const PlanningCheck &check_cancelled) {
                    if(principal=="cancel") {entered=true;for(;;){check_cancelled();std::this_thread::sleep_for(std::chrono::milliseconds(1));}}
                    return plan;
                },consumption);
        };
        auto service=start();
        const auto wait=[&](const std::string &id,const char *expected) {
            const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
            for(;;) {
                try {
                    const auto status = ClusterClient(service->endpoint(),3000).query_status(id);
                    if (status.state == expected) return;
                    check(status.state != "failed", status.message.c_str());
                } catch (const WorkerBusy &) {
                    // A status read may contend with a transition of this same query.
                }
                check(std::chrono::steady_clock::now()<deadline,"zero result service deadline");
                std::this_thread::sleep_for(std::chrono::milliseconds(2));
            }
        };
        const auto read=[&](const std::string &id,const char *cursor) {
            ClusterClient client(service->endpoint(),3000);
            auto descriptor=client.open_result(id,cursor,{2,1024});
            check(descriptor.schema==schema,"zero result lost sealed schema on open/restart");
            const auto first=client.fetch_batch(id,cursor,0),again=client.fetch_batch(id,cursor,0);
            check(first.has_batch() && first.batch().end() && !first.batch().rows_size() &&
                first.batch().columns()==schema.size() && first.SerializeAsString()==again.SerializeAsString(),
                "empty EOF lost schema or replay identity");
            client.close_result(id,cursor);
            client.open_result(id,"next-reader",{2,1024});
            client.close_result(id,"next-reader");
            bool stale_rejected=false;
            try { client.open_result(id,cursor,{2,1024}); }
            catch(const std::exception &) { stale_rejected=true; }
            check(stale_rejected,"late OpenResult stole the empty-result cursor");
            client.release_query(id);
        };
        // Pre-publication cancellation must not become an empty success.
        auto id=ClusterClient(service->endpoint(),3000).submit_plan(1,"cancel",query,true);
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!entered) {check(std::chrono::steady_clock::now()<deadline,"cancel gate not entered");std::this_thread::sleep_for(std::chrono::milliseconds(1));}
        check(ClusterClient(service->endpoint(),3000).cancel_query(id),"zero query cancellation not accepted");
        wait(id,"cancelled");ClusterClient(service->endpoint(),3000).release_query(id);
        for(bool remote:{false,true}) {
            id=ClusterClient(service->endpoint(),3000).submit_plan(1,"reader",query,remote);wait(id,"succeeded");
            if(retained) {
                const auto history=archive/(id+".pb");wire::StoredQueryResult record;
                check(record.ParseFromString(durable_metadata::read(history)) && record.committed() && record.sealed_empty() && !record.files_size(),
                    "empty archive is not an explicit durable no-file success");
                service.reset();service=start();
            }
            const auto artifact=ClusterClient(service->endpoint(),3000).query_artifact(id);
            check(artifact.sealed_empty() && artifact.has_empty_result(),"artifact API omitted explicit empty qualification");
            const auto destination=root/(remote?"remote-export.parquet":"local-export.parquet");
            std::vector<std::string> args{cli.string(),"cluster-result",service->endpoint().str(),id,destination.string()};
            std::vector<char *> argv;for(auto &arg:args)argv.push_back(arg.data());argv.push_back(nullptr);
            pid_t child=0;check(posix_spawn(&child,cli.c_str(),nullptr,nullptr,argv.data(),environ)==0,"cannot start actual CLI export");
            int status=0;while(waitpid(child,&status,0)<0)check(errno==EINTR,"cannot wait for CLI export");
            check(WIFEXITED(status) && WEXITSTATUS(status)==0,"actual CLI empty Parquet export failed");
            DuckDBExecutor oracle((root/"export-oracle").string());
            check(oracle.query("SELECT * FROM read_parquet("+sql_string(destination.string())+")").rows==0,"CLI export invented rows");
            const auto exported=discover_parquet_table({destination}).schema;
            check(exported.size()==schema.size(),"CLI export lost empty schema width");
            for(size_t i=0;i<schema.size();++i)check(exported[i].name==schema[i].name && exported[i].type==schema[i].type,"CLI export changed schema");
            read(id,retained?"restored":"empty");
            if(retained) {
                // Persisted uncertainty remains a failure; missing flags and
                // corrupted schema receipts cannot be restored as empty success.
                const auto history=archive/(id+".pb");wire::StoredQueryResult valid;
                check(valid.ParseFromString(durable_metadata::read(history)),"empty history missing after release");
                service.reset();auto pending=valid;pending.set_committed(false);durable_metadata::write(history,pending.SerializeAsString());
                service=start();
                std::string pending_state;
                try {pending_state=ClusterClient(service->endpoint(),3000).query_status(id).state;}
                catch(const std::exception &error) {
                    check(std::string(error.what()).find("unknown query")!=std::string::npos,
                        "unexpected pending-history status failure");
                }
                check(pending_state.empty() || pending_state=="failed","pending empty archive restored as success");
                bool refused=false;try{ClusterClient(service->endpoint(),3000).open_result(id,"pending",{2,1024});}catch(const std::exception &){refused=true;}
                check(refused,"pending empty archive opened a cursor");service.reset();
                for(bool missing_flag:{false,true}) {
                    auto broken=valid;
                    if(missing_flag)broken.set_sealed_empty(false);
                    else broken.set_sha256(std::string(64,'f'));
                    durable_metadata::write(history,broken.SerializeAsString());
                    refused=false;try{auto invalid=start();}catch(const std::exception &){refused=true;}
                    check(refused,"corrupt/unqualified empty history restored as success");
                }
                durable_metadata::write(history,valid.SerializeAsString());service=start();read(id,"restored-again");
            }
        }
    }
}
void run(const Directory &directory,const fs::path &cli) {
    DuckDBExecutor oracle((directory.path/"oracle").string());
    const std::string three="SELECT * FROM (VALUES (1::BIGINT,'x'::VARCHAR),(1,'x'),(NULL,NULL))t(k,v)";
    const std::string one="SELECT NULL::BIGINT AS k,'singleton'::VARCHAR AS v";
    std::vector<Built> plans;
    plans.push_back(compile(one,3)); // min(N=1,P=3)==1; no synthetic Gather.
    plans.push_back(compile(three,1)); // min(N=3,P=1)==1; full row bag in one native slice.
    for(const auto &built:plans)check(built.planning_heap_closed && built.session_connection.expired() && built.runtime.expired() &&
        built.snapshot_connection.expired() && built.data.expired() && built.rdd.expired(),
        "persisted LocalTable EP retained a Session/RDD/native snapshot connection owner");
    rejects(Phase::ToRDD,"native LocalTableScan requires leafNodeDefaultParallelism",[&]{(void)compile(three,{});});
    rejects(Phase::Session,"SparkPlanner partition counts must be positive",[&]{(void)compile(three,0);});
    plans.push_back(compile(three,3));
    plans.push_back(compile(three,8)); // P is min(N, configured parallelism).
    plans.push_back(compile("SELECT i::BIGINT k,'x'::VARCHAR v FROM range(10)t(i)",3));
    plans.push_back(compile("SELECT i::BIGINT k,'x'::VARCHAR v FROM range(130)t(i)",130)); // No variant-count partition cap.
    for(const auto &built:plans)check(built.planning_heap_closed && built.session_connection.expired() && built.runtime.expired() &&
        built.snapshot_connection.expired() && built.data.expired() && built.rdd.expired(),
        "multi-partition LocalTable EP retained a planning or collection owner");
    auto empty=compile("SELECT 1::BIGINT AS k,'x'::VARCHAR AS v WHERE false",1);
    check(empty.execution.query.stages.front().tasks.empty(),"empty LocalRelation invented a Task");
    rejects(Phase::Lower,"native RDD EP does not expose a zero-column public result",[&]{(void)compile(three,1,Negative::ZeroColumns);});
    rejects(Phase::ToRDD,"unported LocalRelation data provider",[&]{(void)compile(three,1,Negative::Foreign);});
    rejects(Phase::ToRDD,"native read LocalRelation has a streaming source",[&]{(void)compile(three,1,Negative::Streaming);});
    for(int32_t slices:{1,3,6})for(int32_t bound:{0,2,20})
        plans.push_back(compile("SELECT 1::BIGINT k,'x'::VARCHAR v FROM range(4)",slices,Negative::GlobalLimit,bound));
    plans.push_back(compile("SELECT 1::BIGINT k,'x'::VARCHAR v FROM range(4)",3,Negative::GlobalOffset));
    for(int32_t slices:{1,3,6})for(bool descending:{false,true})
        plans.push_back(compile("SELECT * FROM (VALUES (3::BIGINT,'z'::VARCHAR),(3,'a'),(NULL,NULL),(1,'a'),(2,'b'),(3,'m')) t(k,v)",slices,Negative::LocalSort,2,descending));
    plans.push_back(compile("SELECT 1::BIGINT k,'x'::VARCHAR v WHERE FALSE",3,Negative::LocalSort));
    for(int32_t slices:{1,3,6})for(int32_t bound:{4,8})for(bool descending:{false,true})
        plans.push_back(compile("SELECT * FROM (VALUES (3::BIGINT,'z'::VARCHAR),(NULL,NULL),(1,'a'),(3,'z'),(2,'b')) t(k,v)",slices,Negative::TopK,bound,descending));
    plans.push_back(compile("SELECT 1::BIGINT k,'x'::VARCHAR v WHERE FALSE",3,Negative::TopK,4));
    plans.push_back(compile("SELECT 1::BIGINT k,'x'::VARCHAR v WHERE FALSE",3,Negative::GlobalLimit));
    for(auto kind:{Negative::Project,Negative::Filter,Negative::Pipeline,Negative::FalsePipeline}) {
        plans.push_back(compile(three,1,kind));
        plans.push_back(compile(three,3,kind));
    }
    rejects(Phase::ToRDD,"native LocalTableScan collection exceeds native fragment cell budget",
        [&]{(void)compile("SELECT i::BIGINT AS k,'x'::VARCHAR AS v FROM range(5001)t(i)",1);});
    zero_result_service(directory,empty.execution.query,cli);
    std::vector<Built> singleton_plans;
    for(auto kind:{Negative::OneRow,Negative::OneRowNull,Negative::OneRowFalse})
        singleton_plans.push_back(compile(one,{},kind));
    std::vector<Built> empty_branches;
    for(auto kind:{Negative::EmptyRelation,Negative::CollectEmpty,Negative::ZeroProject,Negative::ZeroFilter,Negative::ZeroLimit,Negative::ZeroBaseLimit})
        empty_branches.push_back(compile("SELECT 1::BIGINT AS k,'x'::VARCHAR AS v WHERE false",1,kind));
    empty_branches.push_back(compile(three,1,Negative::CollectZero));
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    for(size_t i=0;i<singleton_plans.size();++i) {
        const auto &built=singleton_plans[i];
        check(built.planning_heap_closed && built.session_connection.expired() && built.runtime.expired(),
            "OneRow EP retained its planning runtime");
        test::RegisteredCoordinator coordinator(directory.path/("one-row-"+std::to_string(i)),{first.endpoint(),second.endpoint()});
        auto result=coordinator.execute_result(built.execution.query,QueryResultDelivery::LocalFile);
        const auto actual="SELECT stored_key,stored_value FROM read_parquet("+sql_string(result.artifact.string())+")";
        const auto expected=i==0?"SELECT 7::BIGINT,NULL::VARCHAR":i==1?"SELECT NULL::BIGINT,NULL::VARCHAR":"SELECT 7::BIGINT,NULL::VARCHAR WHERE FALSE";
        check(!result.sealed_empty && oracle.query("WITH e AS ("+std::string(expected)+"),a AS ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "OneRow constants/NULL/filter differ from independent DuckDB semantics");
        check(coordinator.attempts().size()==1 && coordinator.attempts()[0].state=="selected",
            "OneRowRelation did not execute its one actual Task");
    }
    for(size_t i=0;i<empty_branches.size();++i) {
        test::RegisteredCoordinator coordinator(directory.path/("empty-branch-"+std::to_string(i)),{first.endpoint(),second.endpoint()});
        const auto &query=empty_branches[i].execution.query;
        auto result=coordinator.execute_result(query,QueryResultDelivery::LocalFile);
        const auto tasks=query.stages.front().tasks.size();
        check(coordinator.attempts().size()==tasks,"empty branch fabricated or omitted an Attempt");
        if(tasks)check(!result.sealed_empty && oracle.query("SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")").rows==0,
            "Collect explicit empty partition produced rows");
        else check(result.sealed_empty && result.artifact.empty(),"zero-partition empty branch lost sealed result");
    }
    // Two complete EP replays per collection after every planning/snapshot
    // owner has expired; only the native serialized collection remains.
    for (auto delivery : {QueryResultDelivery::LocalFile, QueryResultDelivery::RemotePartitions}) {
        test::RegisteredCoordinator coordinator(directory.path/(delivery==QueryResultDelivery::LocalFile?"zero-local":"zero-remote"),{});
        auto delivered=coordinator.execute_result(empty.execution.query,delivery);
        check(delivered.sealed_empty && delivered.artifact.empty() && delivered.remote_files.empty() &&
            delivered.sha256.size()==64 && coordinator.attempts().empty() && !coordinator.request_cancel(),"zero result fabricated payload or Attempt");
    }
    for(size_t iteration=0;iteration<plans.size()*2;++iteration) {
        const auto &built=plans[iteration%plans.size()];
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(iteration)),{first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute_result(built.execution.query, QueryResultDelivery::LocalFile);
        if (result.sealed_empty) {
            check(result.artifact.empty() && result.remote_files.empty() && result.sha256.size() == 64,
                "sealed LocalTable result must have an empty payload and an artifact receipt");
        } else {
            check(!result.artifact.empty(), "non-sealed LocalTable result lacks its file");
        }
        const auto actual=result.sealed_empty ? "SELECT NULL::BIGINT, NULL::VARCHAR WHERE FALSE" :
            "SELECT stored_key,stored_value FROM read_parquet("+sql_string(result.artifact.string())+")";
        check(oracle.query("WITH e AS ("+built.oracle+"),a AS ("+actual+") (SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
            "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "Worker restored LocalTable native collection differs from independent DuckDB row bag");
        if(built.local_order || built.final_order) {
            d::DuckDB database(nullptr);d::Connection connection(database);
            const auto read=[&](const std::string &sql) {
                auto result=connection.Query(sql);check(!result->HasError(),"local Sort ordered oracle query failed");
                std::vector<std::vector<std::optional<std::string>>> rows;
                while(auto chunk=result->Fetch())for(d::idx_t row=0;row<chunk->size();++row) {
                    std::vector<std::optional<std::string>> values;
                    for(d::idx_t col=0;col<chunk->ColumnCount();++col) {
                        const auto value=chunk->GetValue(col,row);values.push_back(value.IsNull()?std::optional<std::string>{}:value.ToString());
                    }
                    rows.push_back(std::move(values));
                }
                return rows;
            };
            check(read(actual)==read(built.oracle),"LocalTable Sort/TopK changed its independently required result sequence");
        }
        unsigned selected=0;for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++selected;const auto stage=std::find_if(built.execution.query.stages.begin(),built.execution.query.stages.end(),
                [&](const auto &value){return value.id==attempt.identity.stage_id;});
            check(stage!=built.execution.query.stages.end() && attempt.identity.task_id<stage->tasks.size(),
                "source-free LocalTable selected a false Task identity");
        }
        size_t tasks=0;for(const auto &stage:built.execution.query.stages)tasks+=stage.tasks.size();
        check(selected==tasks,"source-free LocalTable did not dispatch its actual map/reducer Tasks");
    }
}
}
int main(int argc,char **argv) {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto binding=util::ThreadContext::bind_root();Directory directory;check(argc==2,"actual CLI executable argument missing");run(directory,fs::absolute(argv[1]));directory.success=true;
        std::cout<<"Native LocalTable Spark slices/default Session/Worker collection replay passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
