#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "../src/rdd_graph/region_analysis.hpp"
#include <cctype>
#include "lemo/master/task_scheduler.hpp"
#include <cstdlib>
#include <set>
#include <algorithm>
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/native_resource_fixture.hpp"
#include "lemo/native_planning/compilation_identity.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include <condition_variable>
#include <mutex>
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include <limits>
#include "lemo/cli/query_planning.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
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
        auto text=(fs::temp_directory_path()/"lemo-range-rdd-ep-XXXXXX").string();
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
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Range fixture has no hints"); }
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
struct Input {
    int64_t start,end,step;
    std::optional<int32_t> slices=1;
    bool streaming=false;
    int32_t fallback=1;
    int pipeline=0; // 1: project aliases; 2: filter false; 3: IsNotNull then aliases.
    int limit_mode=0; // 1: LocalLimit; 2: CollectLimit; 3: prepared PP GlobalLimit + upper P/F; 4: Session logical nonterminal Limit.
    int limit=2;
    int offset=0;
    bool descending=false;
};
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<d::Connection> session_connection;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::weak_ptr<Services> services;
    std::weak_ptr<NativeRangeRDD> rdd;
    std::string oracle;
    bool planning_heap_closed = false;
    std::optional<size_t> unordered_count;
};
void detached_range_region_contract() {
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto binding=util::ThreadContext::bind_root();
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(runtime,context);
        auto attachment=NativePlanningServicesAttachment::from(c::qualify_native(services));
        const auto logical=make<c::Range>(0,10,1,std::optional<int32_t>{});
        const auto leaf=make<e::RangeExec>(logical,3);
        const auto parent=make<NativeRangePlanningRDD>(leaf,attachment);
        const auto narrow=[&](Borrow<e::RangeExec> input) {
            const auto project=make<e::ProjectExec>(c::Project::ProjectList{input->output()[0]},input);
            return make<NativeNarrowPlanningRDD>(project,parent,attachment,
                NativeSortBinding::Ptr{},NativeLimitBinding::Ptr{});
        };
        const auto copied=narrow(leaf);
        check(copied->region()->children()[0]!=parent->range(),"Range fixture must cross a detached physical copy");
        check(native_rdd_execution_detail::regions(copied).size()==1,
            "detached equivalent Range must retain its one actual region");
        // Same logical Range, different resolved leaf default: logical equality
        // alone cannot prove the actual partition domain.
        const auto wrong_default=narrow(make<e::RangeExec>(logical,4));
        bool refused=false;
        try {(void)native_rdd_execution_detail::regions(wrong_default);}
        catch(const std::exception &error) {
            refused=std::string(error.what()).find("native Range EP physical leaf differs")!=std::string::npos;
        }
        check(refused,"Range region accepted a copied leaf with different resolved parallelism");
        for(int mode=0;mode<5;++mode) {
            const auto forged=make<c::Range>(mode==0?1:0,mode==1?11:10,mode==2?2:1,
                mode==3?std::optional<int32_t>{2}:std::optional<int32_t>{},
                mode==4?c::Range::get_output_attrs():logical->output());
            refused=false;
            try {(void)narrow(make<e::RangeExec>(forged,3));}
            catch(const std::invalid_argument &) {refused=true;}
            check(refused,"Range parent accepted changed bounds, step, slices or output identity");
        }
    });
    host.close();
}
Built compile(Input input) {
    std::optional<Built> built;
    e::PlanningHeapHost host;
    try { host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread_context = util::ThreadContext::bind_root();

    auto runtime=NativePlanningRuntime::create_native_safe();
    auto context=NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=Services::create(runtime,context);
    auto connection_lease = NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection=connection_lease.get();
    auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
    c::LogicalPlan::Ptr logical=make<c::Range>(input.start,input.end,input.step,input.slices,c::Range::get_output_attrs(),input.streaming);
    if(input.pipeline==2)logical=make<c::Filter>(make<c::Literal>(d::Value::BOOLEAN(false)),logical);
    if(input.pipeline==3)logical=make<c::Filter>(make<c::IsNotNull>(logical->output()[0]),logical);
    if(input.pipeline)logical=make<c::Project>(c::Project::ProjectList{make<c::Alias>(logical->output()[0],"renamed")},logical);
    if(input.limit_mode==4) {
        auto integer=[](int32_t value){return make<c::Literal>(d::Value::INTEGER(value));};
        if(input.limit<0)logical=make<c::Offset>(integer(input.offset),logical);
        else {
            logical=make<c::LocalLimit>(integer(input.limit),logical);
            if(input.offset)logical=make<c::Offset>(integer(input.offset),logical);
            logical=make<c::GlobalLimit>(integer(input.limit-input.offset),logical);
        }
        logical=make<c::Filter>(make<c::IsNotNull>(logical->output()[0]),logical);
        logical=make<c::Project>(c::Project::ProjectList{logical->output()[0]},logical);
    }
    if(input.limit_mode==6) {
        auto order=make<c::SortOrder>(logical->output()[0],input.descending?c::SortDirection::descending():c::SortDirection::ascending());
        logical=make<c::Sort>(c::SortOrder::Ordering{order},true,logical);
        logical=c::Limit::apply(make<c::Literal>(d::Value::INTEGER(input.limit)),logical);
        if(input.offset)logical=make<c::Offset>(make<c::Literal>(d::Value::INTEGER(input.offset)),logical);
    }
    if(input.limit_mode==8 || input.limit_mode==9) {
        auto order=make<c::SortOrder>(logical->output()[0],input.descending?c::SortDirection::descending():c::SortDirection::ascending());
        logical=make<c::Sort>(c::SortOrder::Ordering{order},input.limit_mode==9,logical);
    }
    const auto attribute=logical->output().at(0);
    if(input.pipeline)conf->set_conf_string("spark.sql.optimizer.excludedRules",
        conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
        ",org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation,org.apache.spark.sql.catalyst.optimizer.PruneFilters,org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation,org.apache.spark.sql.catalyst.optimizer.ConstantFolding,org.apache.spark.sql.catalyst.optimizer.EliminateLimits");
    NativeReadSessionOptions options;options.planner.leaf_node_default_parallelism=input.fallback;
    if(input.limit_mode==9) {
        options.preparations.remove_redundant_projects=false;
        options.preparations.ordering_aware_limit_offset=false;
        options.preparations.replace_hash_with_sort_aggregate=false;
        options.preparations.remove_redundant_sorts=false;
        options.preparations.remove_redundant_window_group_limits=false;
        options.preparations.optimize_out_repartition=false;
        conf->set_conf_string("spark.sql.optimizer.excludedRules",conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.EliminateSorts");
    }
    NativeReadSession::Ptr session;
    try {
        session=NativeReadSession::create(access, connection_lease,make_bound_native_read_catalog(access),make<Hints>(),c::NativeSQLConfLease::acquire(conf),
            make<sql::ExperimentalMethods>(),make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))),make_native_read_log_diagnostics(access),
            NativeReadCachePolicy::DisabledRegistration,options);
    } catch(const std::exception &error) { throw ObservedFailure(Phase::Session,error.what()); }
    Borrow<e::SQLPlanningRDD> wrapper;
    try {
        auto qe=session->execute_plan(logical);
        if(input.limit_mode==9) {
            const auto retained=cast<e::SortExec>(qe->executed_plan());
            check(retained && retained->global() && retained->child()->output_partitioning()->satisfies(
                *retained->required_child_distribution()[0]),
                "disabled optional rules must retain a legal global Sort without an unnecessary Exchange");
        }
        wrapper=cast<e::SQLPlanningRDD>(qe->to_rdd());
    } catch(const std::exception &error) { throw ObservedFailure(Phase::ToRDD,error.what()); }
    check(bool(wrapper),"Range bypassed original QueryExecution/SQLExecutionRDD");
    auto root=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
    auto range=cast<NativeRangePlanningRDD>(find_native_partition_input(*root));
    if(input.limit_mode==4 || input.limit_mode==6) {
        const auto find_range=[&](const auto &self,Borrow<NativeBatchPlanningRDD> current)->Borrow<NativeRangePlanningRDD> {
            if(auto leaf=cast<NativeRangePlanningRDD>(current))return leaf;
            for(auto child:current->inputs())if(auto found=self(self,cast<NativeBatchPlanningRDD>(child)))return found;
            return {};
        };
        range=find_range(find_range,root);
    }
    check(range && typeid(*range->typed_core())==typeid(NativeRangeRDD) && range->region()==range->range() &&
        range->dependencies()->empty() && range->task_inputs().empty(),"Range root lost actual independent RDD owner");
    const auto node=range->range();
    check(node->num_slices()==input.slices.value_or(input.fallback) &&
        node->output_ordering().size()==1 && !node->output()[0]->nullable(),"Range lost resolved parallelism or ordered output");
    const auto parts=range->partitions();
    const auto expected_parts=node->is_empty_range()?0:node->num_slices();
    check(parts->size()==size_t(expected_parts) && range->get_num_partitions()==expected_parts &&
        node->output_partitioning()->num_partitions()==expected_parts,"Range changed its actual partition domain");
    for(size_t i=0;i<parts->size();++i)check(parts->at(i)->index()==int32_t(i) &&
        bool(std::dynamic_pointer_cast<const NativeRangeRDDPartition>(parts->at(i))),"Range lost real indexed Partitions");
    const Schema storage{{37,"stored_id",encode_duckdb_type(d::LogicalType::BIGINT),false}};
    if(input.limit_mode) {
        auto backend=make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)));
        e::SparkPlan::Ptr physical=input.limit_mode==1?e::SparkPlan::Ptr(make<e::LocalLimitExec>(input.limit,root->region())):
            e::SparkPlan::Ptr(make<e::CollectLimitExec>(input.limit,root->region(),input.offset));
        if(input.limit_mode==3) {
            e::SparkPlan::Ptr child=root->region();
            if(input.limit>=0)child=make<e::LocalLimitExec>(input.limit,child);
            physical=make<e::GlobalLimitExec>(input.limit,child,input.offset);
            physical=make<e::exchange::EnsureRequirements>()->apply(physical);
            physical=make<e::FilterExec>(make<c::IsNotNull>(physical->output()[0]),physical);
            physical=make<e::ProjectExec>(c::Project::ProjectList{physical->output()[0]},physical);
        }
        if(input.limit_mode==5) {
            auto order=make<c::SortOrder>(root->region()->output()[0],input.descending?c::SortDirection::descending():c::SortDirection::ascending());
            physical=make<e::TakeOrderedAndProjectExec>(input.limit,c::SortOrder::Ordering{order},
                e::TakeOrderedAndProjectExec::NamedList{make<c::Alias>(root->region()->output()[0],"chosen")},root->region(),input.offset);
        }
        if(input.limit_mode==7) {
            auto order=make<c::SortOrder>(root->region()->output()[0],input.descending?c::SortDirection::descending():c::SortDirection::ascending());
            physical=make<e::SortExec>(c::SortOrder::Ordering{order},false,root->region());
        }
        if(input.limit_mode!=4 && input.limit_mode!=6 && input.limit_mode!=8 && input.limit_mode!=9) {physical->bind_rdd_backend(backend);wrapper=make<e::SQLPlanningRDD>(physical->execute(),*conf);}
        auto execution=lower_native_rdd_execution(wrapper,{p::PlanId(172),0},p::SessionId(173),storage);
        const bool gather=input.limit_mode>=7?false:input.limit_mode>=5?expected_parts>1:input.limit_mode>=3?expected_parts!=1:input.limit_mode==2 && expected_parts>1 && input.limit!=0;
        check(execution.query.validation && execution.query.stages.size()==size_t(gather?2:1),
            "source LIMIT acquired a materialization beyond Spark's actual Shuffle");
        const auto &first=execution.query.stages.front();
        check(first.tasks.size()==size_t((input.limit_mode==2 && (!expected_parts || !input.limit)) || ((input.limit_mode==5 || input.limit_mode==6) && !expected_parts)?1:expected_parts),
            "source LIMIT changed the actual source/empty partition domain");
        if(gather)check(execution.query.stages.back().tasks.size()==1 && !first.exchanges.empty(),
            "Collect did not gather its original source partitions into one final Task");
        for(const auto &stage:execution.query.stages)for(const auto &task:stage.tasks) {
            auto spec=StageTaskBase(stage,task.native_variant).bind(task,{"range-limit",stage.id,task.id,0},"/tmp/range-limit-task");
            const uint32_t capability=input.limit_mode>=2 && input.limit<0?(input.pipeline?87u:85u):input.limit_mode>=7?92u:input.limit_mode>=5?91u:89u;
            if(task_native_fragment(spec)->range_input)check(required_task_protocol(spec)==capability &&
                !task_protocol_compatible(spec,capability-1) && spec.range_partition==task.partition_id,
                "source LIMIT lost its actual Partition or Worker gate");
        }
        // Build an independent SQL oracle from Spark's floor(i*N/P) slice bounds.
        const auto full="SELECT range FROM range("+std::to_string(input.start)+","+std::to_string(input.end)+","+std::to_string(input.step)+") ORDER BY range";
        std::string oracle;
        if(input.pipeline==2 || !expected_parts || input.limit==0)oracle="SELECT 1::BIGINT WHERE FALSE";
        else if(input.limit_mode==1) {
            for(int32_t i=0;i<expected_parts;++i) {
                const auto bounds=node->partition_bounds(i);
                if(i)oracle+=" UNION ALL ";
                oracle+="(SELECT range FROM range("+std::to_string(bounds.start)+","+std::to_string(bounds.end)+","+std::to_string(bounds.step)+") ORDER BY range LIMIT "+std::to_string(input.limit)+")";
            }
        } else oracle=full;
        if(input.limit_mode>=5 && input.limit_mode<7 && input.descending && input.pipeline!=2 && expected_parts)
            oracle="SELECT range FROM range("+std::to_string(input.start)+","+std::to_string(input.end)+","+std::to_string(input.step)+") ORDER BY range DESC";
        std::optional<size_t> unordered_count;
        if(input.limit_mode>=2 && input.limit_mode<7) {
            // This bounded fixture uses positive steps; the oracle remains independent of RDD output.
            const int64_t rows=input.pipeline==2?0:int64_t((input.end-input.start+input.step-1)/input.step);
            const auto count=size_t(std::max<int64_t>(0,(input.limit<0?rows:std::min<int64_t>(rows,input.limit))-input.offset));
            if(gather && input.limit_mode<5)unordered_count=count;
            else oracle="SELECT * FROM ("+oracle+") t LIMIT "+std::to_string(count)+" OFFSET "+std::to_string(input.offset);
        }
        if(input.limit_mode>=7) {
            oracle="SELECT 1::BIGINT WHERE FALSE";
            if(expected_parts && input.pipeline!=2) {
                oracle.clear();
                for(int32_t i=0;i<expected_parts;++i) {
                    const auto bounds=node->partition_bounds(i);if(i)oracle+=" UNION ALL ";
                    oracle+="(SELECT range FROM range("+std::to_string(bounds.start)+","+std::to_string(bounds.end)+","+std::to_string(bounds.step)+") ORDER BY range "+
                        (input.descending?"DESC":"ASC")+")";
                }
            }
        }
        built.emplace(Built{std::move(execution),connection,runtime,services,range->typed_core(),oracle,false,unordered_count});
        return;
    }
    check(services->compilations == 0, "independent planning view must not compile before export");
    auto execution=[&] {
        try {
            const auto sealed = e::export_execution_rdd(wrapper);
            check(sealed == wrapper->sql_core() && services->compilations == 1,
                "owner export must seal the same independent core exactly once");
            check(e::export_execution_rdd(wrapper) == sealed && services->compilations == 1,
                "repeated export must reuse the original sealed computation");
            return lower_native_rdd_execution(wrapper,{p::PlanId(172),0},p::SessionId(173),storage); }
        catch(const std::exception &error) { throw ObservedFailure(Phase::Lower,error.what()); }
    }();
    check(execution.query.validation && validate_plan(execution.query).size()==1 && execution.query.stages.size()==1,
        "Range acquired extra Stage or failed formal validation");
    const auto &stage=execution.query.stages.front();
    check(stage.id==execution.query.result_stage && stage.tasks.size()==parts->size() && stage.exchanges.empty() &&
        stage.native_fragment && stage.native_fragment->sources.empty() && stage.native_fragment->output_schema==storage,
        "Range has an external source, Exchange or changed storage schema");
    for(size_t i=0;i<stage.tasks.size();++i) {
        const auto &task=stage.tasks[i];
        check(task.id==i && task.partition_id==i && task.inputs.empty() && task.input_ports.empty() && !task.native_variant,
            "Range Task acquired fictitious input/port/partition/variant");
        auto spec=StageTaskBase(stage,task.native_variant).bind(task,{"range",stage.id,task.id,0},"/tmp/range-task");
        const auto wire=encode_task_spec(spec);
        check(decode_task_spec(wire).range_partition==spec.range_partition,"Range Task wire lost Partition index zero");
        if(stage.tasks.size()>1) {
            check(required_task_protocol(spec)==(root==range?85u:87u) && !task_protocol_compatible(spec,root==range?84:86) && spec.range_partition==i,
                "Range Task admitted an old Worker or changed its Partition");
            auto retry=spec;retry.identity.attempt_id=1;
            check(decode_task_spec(encode_task_spec(retry)).range_partition==i,"Range retry changed Partition");
        }
    }
    if(stage.tasks.size()>1) {
        auto invalid=execution.query;invalid.validation.reset();invalid.stages.front().tasks[1].partition_id=0;
        bool refused=false;try{validate_plan(invalid);}catch(const std::invalid_argument &){refused=true;}
        check(refused,"Range Stage accepted duplicate Partition coverage");
    }
    check(execution.public_schema.fields.size()==1 && execution.output_expr_ids==std::vector<c::ExprId>{attribute->expr_id()} &&
        execution.public_schema.fields[0].name==attribute->name() && !execution.public_schema.fields[0].nullable &&
        execution.public_schema.fields[0].data_type==d::LogicalType::BIGINT,"Range public identity/type/nullability drifted");
    check(services->compilations==2,"Range requires one owner seal and one EP encoding; no Task compilation");
    // DuckDB is an independent oracle; no C++ range row loop or expected-row generator.
    const auto bigint=[](int64_t value){return "CAST('"+std::to_string(value)+"' AS BIGINT)";};
    const auto oracle="SELECT range FROM range("+bigint(input.start)+","+bigint(input.end)+","+bigint(input.step)+") ORDER BY range "+
        (input.step>0?"ASC":"DESC");
    built.emplace(Built{std::move(execution),connection,runtime,services,range->typed_core(),input.pipeline==2?"SELECT 1::BIGINT WHERE FALSE":oracle,false});

    }); } catch(const std::exception &) {
        std::cerr<<"Range input start="<<input.start<<" end="<<input.end<<" step="<<input.step
            <<" slices="<<input.slices.value_or(input.fallback)<<" pipeline="<<input.pipeline
            <<" limit_mode="<<input.limit_mode<<" limit="<<input.limit<<" offset="<<input.offset<<'\n';
        throw;
    }
    host.collect();
    host.close();
    built->planning_heap_closed = true;
    return std::move(*built);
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
// Test-only typed-plan ingress through the real extension hook. This does not
// advertise PG VALUES/generate_series ingress, which remains a separate scope.
class OrdinarySortInput final : public c::Rule<c::LogicalPlan> {
    using GCArgs=std::tuple<cppgc::Member<const c::LogicalPlan>>;
    friend struct c::NodeFactory<OrdinarySortInput>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::LogicalPlan::Ptr target) {return {access.member(target)};}
public:
    OrdinarySortInput(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Rule(access,"test.OrdinarySortInput"),fields_(std::move(args)) {}
    Ptr apply(const Ptr &) const override {return e::CurrentAccess::get().local(fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor) const override {Rule::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<cppgc::Member<const c::LogicalPlan>> fields_;
};
class PreparationJobs final : public PlanningJobExecutor {
public:
    PreparationJobs(fs::path root,std::vector<Endpoint> endpoints):root_(std::move(root)),endpoints_(std::move(endpoints)) {}
    DeliveredQueryResult run_job(CompiledQuery job) override {
        bool owner=false;try {(void)e::CurrentAccess::get();owner=true;}catch(const std::logic_error &) {}
        check(!owner && job.native_job && job.validation,"sampling Job must execute outside owner with real Job provenance");
        check(job.stages.size()==1 && job.stages[0].exchanges.empty(),"sampling acquired a data Shuffle");
        const auto sample=decode_native_range_sample(*job.stages[0].native_fragment).sample;
        check(!sample.resample || sample.fraction>0,"resample lost Bernoulli fraction");
        if(!sample.resample)check(sample.sample_size==(expected_budget?expected_budget:(1200u+sample.partitions-1)/sample.partitions),"SQL sample-size hint/default differs from Spark");
        if(is_native_range_external(*job.stages[0].native_fragment)) {
            for(const auto &task:job.stages[0].tasks) {
                check(task.partition_id && task.input_ports.size()==1 && task.input_ports[0].kind==PartitionReadKind::Source,
                    "external sampling lost its actual Source port");
                if(!sample.resample)source_inputs.emplace(*task.partition_id,task.inputs);
                else compare_inputs(source_inputs.at(*task.partition_id),task.inputs);
            }
        }
        auto coordinator=std::make_unique<test::RegisteredCoordinator>(root_/std::to_string(jobs_.size()),endpoints_);
        ++calls;
        auto result=coordinator->execute_result(job,QueryResultDelivery::LocalFile);
        jobs_.push_back(std::move(coordinator));return result;
    }
    static void compare_inputs(const std::vector<PlanInput> &a,const std::vector<PlanInput> &b) {
        check(a.size()==b.size(),"sampling/map changed file occurrence count");
        for(size_t i=0;i<a.size();++i)check(a[i].uri==b[i].uri && a[i].empty==b[i].empty &&
            bool(a[i].range)==bool(b[i].range) && (!a[i].range || (a[i].range->begin==b[i].range->begin && a[i].range->end==b[i].range->end)) &&
            a[i].parquet_read_schema==b[i].parquet_read_schema,"sampling/resampling/map must retain exact URI/row range/mapping");
    }
    uint32_t expected_budget=0,calls=0;
    std::map<uint32_t,std::vector<PlanInput>> source_inputs;
private:
    fs::path root_;std::vector<Endpoint> endpoints_;
    std::vector<std::unique_ptr<test::RegisteredCoordinator>> jobs_;
};
std::vector<std::vector<std::string>> values(d::Connection &connection,const std::string &sql) {
    auto result=connection.Query(sql);if(result->HasError())throw FixtureFailure(result->GetError());
    std::vector<std::vector<std::string>> output;
    while(auto chunk=result->Fetch())for(d::idx_t row=0;row<chunk->size();++row) {
        std::vector<std::string> entry;
        for(d::idx_t col=0;col<chunk->ColumnCount();++col)entry.push_back(chunk->GetValue(col,row).ToString());
        output.push_back(std::move(entry));
    }
    return output;
}
void ordinary_sort_exchange(const Directory &directory,const std::vector<Endpoint> &workers,bool local_only=false) {
    size_t serial=0;
    // Range same-direction requires no Exchange; opposite-direction must sample
    // and reshuffle. Empty Range has zero maps and one actual reducer.
    for(bool local:{false,true})for(bool descending:{false,true})for(int mode:{0,1,2,3}) {
        if(local_only && !local)continue;
        if(!local && mode==3)continue;
        const auto root=directory.path/("ordinary-sort-"+std::to_string(serial++));fs::create_directories(root);
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto host=std::make_shared<e::PlanningHeapHost>();NativeReadPlanningRoots roots;
        std::string oracle_sql;
        host->invoke([&](e::PlanningOwnerAccess &access) {
            auto thread=util::ThreadContext::bind_root();c::LogicalPlan::Ptr logical;
            if(local) {
                auto owner=NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
                const std::string sql=mode==3?"SELECT 7::BIGINT k, 'x'::VARCHAR v FROM range(6)":
                    mode==1?"SELECT 1::BIGINT k, 'x'::VARCHAR v WHERE FALSE":
                    "SELECT * FROM (VALUES (3::BIGINT,'z'),(NULL,'a'),(1,'c'),(3,'a'),(1,'c'),(NULL,'b')) t(k,v)";
                auto rows=owner.get()->Query(sql);if(rows->HasError())rows->ThrowError();
                std::vector<d::unique_ptr<d::DataChunk>> chunks;std::vector<std::reference_wrapper<d::DataChunk>> refs;
                while(auto chunk=rows->Fetch())chunks.push_back(std::move(chunk));
                for(auto &chunk:chunks)refs.emplace_back(*chunk);
                auto data=std::make_shared<NativeLocalRelationData>(owner,rows->GetTypes(),refs);
                logical=make<c::LocalRelation>(c::LogicalPlan::Attributes{
                    make<c::AttributeReference>("k",d::LogicalType::BIGINT,true),
                    make<c::AttributeReference>("v",d::LogicalType::VARCHAR,true)},catalyst_local_relation_data(data));
                oracle_sql="SELECT * FROM ("+sql+") t";
            } else {
                logical=make<c::Range>(0,mode==1?0:13,1,6);
                oracle_sql="SELECT range FROM range("+std::string(mode==1?"0":"13")+")";
            }
            if(mode==2) {logical=make<c::Filter>(make<c::Literal>(d::Value::BOOLEAN(false)),logical);oracle_sql+=" WHERE FALSE";}
            c::Project::ProjectList projects;for(auto attr:logical->output())projects.push_back(make<c::Alias>(attr,attr->name()));
            logical=make<c::Project>(projects,logical);
            c::SortOrder::Ordering order{make<c::SortOrder>(logical->output()[0],descending?c::SortDirection::descending():c::SortDirection::ascending(),(local?c::NullOrdering::nulls_last():c::NullOrdering::nulls_first()))};
            if(local)order.push_back(make<c::SortOrder>(logical->output()[1],c::SortDirection::descending(),c::NullOrdering::nulls_first()));
            // This typed test extension runs after analysis. Supply the same
            // native ordering capability required of any resolved SortOrder.
            d::Connection ordering_connection(runtime->database());
            const c::AttributeSeq attributes(logical->output());
            CatalystExpressionCompiler compiler(ordering_connection,attributes);
            for(auto &key:order)key=compiler.bind_order(key);
            logical=make<c::Sort>(order,true,logical);
            check(logical->resolved(),"ordinary Sort test extension must provide a resolved plan");
            auto experimental=make<sql::ExperimentalMethods>();experimental->set_extra_optimizations({make<OrdinarySortInput>(logical)});
            roots.catalog=access.export_root(make_bound_native_read_catalog(access));
            roots.hints=access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));roots.experimental=access.export_root(experimental);
            roots.diagnostics=access.export_root(make_native_read_log_diagnostics(access));
        });
        NativeReadPlanningApplication app(runtime,context,host,std::move(roots));
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        conf->set_conf_string("spark.sql.optimizer.excludedRules",conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation,org.apache.spark.sql.catalyst.optimizer.PruneFilters,org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation,org.apache.spark.sql.catalyst.optimizer.EliminateSorts");
        conf->set_conf_string("spark.sql.adaptive.enabled","false");
        PreparationJobs jobs(root/"preparation",workers);jobs.expected_budget=200; // ceil(3 * 100 * 4 / 6)
        auto configure_sort=[](e::PlanningOwnerAccess &) {
            NativeReadPlanningConfiguration result;auto &options=result.session;
            options.planner.leaf_node_default_parallelism=6;
            options.preparations.requirements.num_shuffle_partitions=4;
            options.preparations.requirements.default_num_shuffle_partitions=4;
            options.preparations.remove_redundant_projects=false;options.preparations.ordering_aware_limit_offset=false;
            options.preparations.replace_hash_with_sort_aggregate=false;options.preparations.remove_redundant_sorts=false;
            options.preparations.remove_redundant_window_group_limits=false;options.preparations.optimize_out_repartition=false;
            return result;
        };
        auto input=test::resource_query_fixture();
        const auto identity=p::PlanIdentity{p::PlanId(native_physical::compilation_identity()),0};
        auto compiled=app.compile(input,{},conf,configure_sort,identity,p::SessionId(native_physical::compilation_identity()),[]{},{},&jobs);
        const bool exchange=local || descending || mode==1;
        check(compiled.query.stages.size()==size_t(exchange?2:1),"ordinary Sort acquired or lost a real Shuffle boundary");
        if(exchange) {
            const auto &maps=compiled.query.stages.front();
            check(is_native_range_map(*maps.native_fragment) && maps.exchanges.size()==1 && maps.exchanges[0].kind==ExchangeKind::Range,
                "ordinary Sort lost its completed Range writer");
            const auto map=decode_native_range_map(*maps.native_fragment).map;
            check(map.buckets==map.bounds.size()+1 && map.buckets<=4 &&
                compiled.query.stages.back().tasks.size()==map.buckets,"actual reducers must follow distinct completed boundaries");
            if(mode==1 || mode==2)check(map.buckets==1,"empty sampling must collapse to one actual reducer");
            if(mode==3)check(map.buckets==2 && compiled.query.stages.back().tasks.size()==2,
                "nonempty duplicate complete keys must shrink four requested reducers to two actual reducers");
            check(jobs.calls==unsigned(mode==1?0:1),"ordinary Sort sampled the wrong source domain");
        } else check(jobs.calls==0,"already ordered Range distribution must skip sampling");
        test::RegisteredCoordinator coordinator(root/"result",workers);
        auto result=coordinator.execute_result(compiled.query,QueryResultDelivery::LocalFile);
        d::DuckDB oracle_database;
        d::Connection oracle(oracle_database);
        oracle_sql+=" ORDER BY 1 "+std::string(descending?"DESC":"ASC")+(local?" NULLS LAST":" NULLS FIRST");
        if(local)oracle_sql+=", 2 DESC NULLS FIRST";
        auto expected=values(oracle,oracle_sql);
        check(!result.artifact.empty() && values(oracle,"SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")")==expected,
            "global Sort must match the exact independent SQL sequence, including NULL/duplicate peers");
    }
}
// The production NativeQuery ingress builds the permanent LP here; no test
// logical replacement or precomputed sample/boundaries are installed.
void fixed_source_sort(const Directory &directory,const std::vector<Endpoint> &workers) {
    for(int mode:{0,1,2,3,4,5,6,7,8,9,10,11})for(bool descending:{false,true})for(int projection:{0,1,2,3,4,5})for(int slice:{0,1,2,3,4,5})for(int arithmetic:{0,1,2})for(int predicate:{0,1,2,3}) {
        if(predicate) {
            if(descending || projection!=4 || !arithmetic || slice==1)continue;
            if(predicate==2 && (mode!=0 || arithmetic!=2 || (slice!=0 && slice!=2)))continue;
            if(predicate==3 && (mode!=0 || arithmetic!=1 || (slice!=0 && slice!=2)))continue;
        }
        const bool computed=projection>=4;
        if(computed) {
            // Focus the additional output-expression dimension; preserve the
            // original provenance matrix without multiplying all its cases.
            if(!arithmetic || (slice!=0 && slice!=2 && slice!=3 && slice!=4 && slice!=5))continue;
            if(mode==0) { if(slice==5 && (descending || projection!=4))continue; if(slice==4 && (descending || arithmetic!=1 || projection!=4))continue; }
            else if(mode==2 || mode==4) { if(descending || arithmetic!=1 || projection!=4 || (slice!=0 && slice!=2 && slice!=5))continue; }
            else if(mode==8) { if(descending || arithmetic!=1 || projection!=4 || (slice!=2 && slice!=3))continue; }
            else if(mode>=9) { if(descending || projection!=4 || arithmetic!=(mode==10?2:1) || slice==4)continue; }
            else continue;
        } else {
            if(slice==5)continue;
            if(mode>=9 && (descending || projection!=2 || arithmetic!=(mode==10?2:1) || (slice!=0 && slice!=2 && slice!=3)))continue;
            if(arithmetic && (projection!=2 || (mode!=0 && mode!=2 && mode!=4 && mode<9)))continue;
            if(projection && mode!=0 && mode!=2 && mode!=4 && mode!=6 && mode!=8 && mode<9)continue;
            if(mode==8 && (!slice || projection!=2))continue;
            if(slice && !((mode==0 && (projection==1 || projection==2)) || ((mode==2 || mode==4 || mode==8 || mode>=9) && projection==2)))continue;
        }
        const bool ordered=slice!=5;
        const bool limited=slice && ordered;
        const bool topk=slice==1 || slice==2;
        const uint64_t skip=slice>=2?11:0, count=17, upper=count+skip;
        const auto root=directory.path/("fixed-sort-"+std::to_string(mode)+"-expr-"+std::to_string(arithmetic)+"-predicate-"+std::to_string(predicate)+(descending?"-desc":"-asc")+"-projection-"+std::to_string(projection)+"-slice-"+std::to_string(slice));fs::create_directories(root);
        auto runtime=NativePlanningRuntime::create_native_safe();d::Connection oracle(runtime->database());
        std::vector<fs::path> files;
        for(int part=0;part<(mode==8?1:4);++part) {
            const auto path=root/(std::to_string(part)+".parquet");files.push_back(path);
            const int count=mode==5?(part==0?5001:70):mode==4?0:mode==3?(part==0?4001:1):70;
            const auto sql=mode==1?"SELECT 7::BIGINT k, 3::BIGINT v, -3::BIGINT payload FROM range("+std::to_string(count)+")":
                "SELECT CASE WHEN range%9=0 THEN NULL ELSE range%7 END::BIGINT k, (range+"+std::to_string(part*10000)+")::BIGINT v, -(range+"+std::to_string(part*10000)+")::BIGINT payload FROM range("+std::to_string(count)+")";
            const auto boundary=mode>=9?"SELECT CASE WHEN range=0 THEN "+std::string(mode==10?"'-9223372036854775808'":"'9223372036854775807'")+"::BIGINT ELSE range END k, CASE WHEN range=0 THEN "+(mode==11?"-1":"1")+" ELSE range+"+std::to_string(part*10000)+" END::BIGINT v, range::BIGINT payload FROM range("+std::to_string(count)+")":sql;
            const auto stored=mode==6?"SELECT k AS physical_k,v AS physical_v,payload AS physical_payload FROM ("+sql+") t":boundary;
            auto result=oracle.Query("COPY ("+stored+") TO "+sql_string(path.string())+
                (mode==6?" (FORMAT PARQUET, ROW_GROUP_SIZE 2048, FIELD_IDS {physical_k:1,physical_v:2,physical_payload:3})":" (FORMAT PARQUET, ROW_GROUP_SIZE 2048)"));
            if(result->HasError())result->ThrowError();
        }
        if(mode==7)files.push_back(files.front());
        Schema schema{{1,"k",{TypeKind::BigInt},true},{2,"v",{TypeKind::BigInt},false},{3,"payload",{TypeKind::BigInt},false}};
        TableDefinition fixed(files,schema);if(mode==6)fixed.parquet_read_schema=schema;fixed.snapshot=SourceSnapshot{"fixed-sort",17,"fixed-metadata-17",19};
        auto query=test::scan_query_fixture("sort_input",fixed);auto &block=query.native_blocks.front();
        const auto key=test::query_column(query,1,"k"),value=test::query_column(query,1,"v"),payload=test::query_column(query,1,"payload");
        block.filter=mode==2?comparison_expression("<",value,integer_expression(0)):comparison_expression(">=",value,integer_expression(0));
        if(projection==0)test::query_outputs(query,{{"renamed",key},{"v",value}});
        if(projection==1)test::query_outputs(query,{{"result",value}});
        if(projection==2)test::query_outputs(query,{{"k",payload},{"again",payload}});
        if(projection==3)test::query_outputs(query,{{"result",key}});
        const auto ordering=arithmetic?arithmetic_expression(arithmetic==1?ExpressionKind::Add:ExpressionKind::Subtract,
            key,integer_expression(mode>=9?1:arithmetic==1?-1:std::numeric_limits<int64_t>::min()+8)):key;
        if(projection==4)test::query_outputs(query,{{"v",ordering},{"k",value},{"again",ordering}});
        if(projection==5) {
            const auto other=arithmetic_expression(ExpressionKind::Add,payload,integer_expression(1));
            test::query_outputs(query,{{"computed",other},{"again",other}});
        }
        block.order={{ordering,descending,true},{value,!descending,false}};
        if(projection)block.order.push_back({ordering,descending,true});
        std::string predicate_sql;
        if(predicate) {
            const auto expression=mode==11?arithmetic_expression(ExpressionKind::Add,value,integer_expression(1)):ordering;
            const int64_t threshold=mode==11?0:arithmetic==1?2:int64_t{9223372036854775802LL};
            auto comparison=predicate==2?comparison_expression("<",integer_expression(threshold),expression):
                comparison_expression(">",expression,integer_expression(threshold));
            if(predicate==3)comparison=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Or,
                {TypeKind::Boolean},true,0,0,{},{},0,{comparison,boolean_expression(ExpressionKind::IsNull,{key})}});
            block.filter=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::And,
                {TypeKind::Boolean},true,0,0,{},{},0,{block.filter,comparison}});
            const std::string sql_expression=mode==11?"(v+1)":arithmetic==1?"(k+(-1::BIGINT))":"(k-(-9223372036854775800::BIGINT))";
            predicate_sql=predicate==2?std::to_string(threshold)+" < "+sql_expression:sql_expression+" > "+std::to_string(threshold);
            if(predicate==3)predicate_sql="("+predicate_sql+" OR k IS NULL)";
            if(mode==9 || mode==10) {
                // Only the WHERE expression can overflow: output and ordering
                // are direct attributes. AND text order is not a safety guard.
                test::query_outputs(query,{{"payload",payload}});
                block.order={{value,false,false}};
            }
        }
        if(!ordered)block.order.clear();
        if(limited){block.has_slice=true;block.limit=count;block.offset=skip;}
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        conf->set_conf_string("spark.sql.adaptive.enabled","false");
        if(limited)conf->set_conf_string("spark.sql.execution.topKSortFallbackThreshold",std::to_string(topk?upper+1:slice==3?upper:0));
        conf->set_conf_string("spark.sql.optimizer.excludedRules",conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.EliminateSorts,org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation");
        auto context=NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        NativeReadPlanningApplication app(runtime,context);PreparationJobs jobs(root/"preparation",workers);
        const auto configure_source=[mode](e::PlanningOwnerAccess &access) {
            NativeReadPlanningConfiguration result;auto &options=result.session;
            options.preparations.requirements.num_shuffle_partitions=4;options.preparations.requirements.default_num_shuffle_partitions=4;
            options.preparations.remove_redundant_projects=false;options.preparations.remove_redundant_sorts=false;
            options.preparations.ordering_aware_limit_offset=false;options.preparations.replace_hash_with_sort_aggregate=false;
            options.preparations.remove_redundant_window_group_limits=false;options.preparations.optimize_out_repartition=false;
            result.split=NativeFixedSplitProvider::make(access,std::tuple<bool>{mode==5},
                +[](e::PlanningOwnerAccess &,const std::tuple<bool> &capture,p::SourcePartitionDomain domain) {
                    return std::get<0>(capture)?p::parquet_source_domain_partitions(domain,1024):p::fixed_source_domain_partitions(domain);
                });
            return result;
        };
        if(mode==9 || mode==10) {
            // Ordinary/fallback fail during sampling; TopK fails in a real Worker.
            // Either boundary must surface the native checked arithmetic error.
            bool overflow=false;
            try {
                auto failed=app.compile(query,{{"sort_input",fixed}},conf,configure_source,
                    {p::PlanId(native_physical::compilation_identity()),0},p::SessionId(native_physical::compilation_identity()),[]{},{},&jobs);
                test::RegisteredCoordinator coordinator(root/"overflow-result",workers);
                (void)coordinator.execute_result(failed.query,QueryResultDelivery::LocalFile);
            } catch(const std::exception &error) {
                std::string message=error.what();
                std::transform(message.begin(),message.end(),message.begin(),[](unsigned char ch){return char(std::tolower(ch));});
                overflow=message.find("overflow")!=std::string::npos;
                if(!overflow)throw;
            }
            check(overflow,"BIGINT sort keys must fail on overflow, never sort by the source column instead");
            continue;
        }
        auto compiled=app.compile(query,{{"sort_input",fixed}},conf,configure_source,
            {p::PlanId(native_physical::compilation_identity()),0},p::SessionId(native_physical::compilation_identity()),[]{},{},&jobs);
        if(topk) {
            check(jobs.calls==0 && compiled.query.stages.size()==unsigned(mode==8?1:2),
                "below-threshold hidden LIMIT must use TopK without Range sampling");
            std::vector<NativeTaskFragment> topns;
            const auto visit=[&](const auto &self,const NativeTaskFragment &fragment)->void {
                if(fragment.topn)topns.push_back(fragment);
                if(is_native_region(fragment))for(const auto &node:decode_native_region(fragment).nodes)self(self,node.fragment);
            };
            for(const auto &stage:compiled.query.stages)visit(visit,*stage.native_fragment);
            check(topns.size()==unsigned(mode==8?1:2),"hidden LIMIT lost actual native TopK phases");
            for(const auto &fragment:topns)check(fragment.topn->role==NativeTopNRole::Local?
                fragment.topn->limit==upper && fragment.topn->offset==0:
                fragment.topn->limit==count && fragment.topn->offset==skip,
                "TopK candidates must not apply OFFSET before the final complete input");
        } else if(!ordered) {
            check(jobs.calls==0 && compiled.query.stages.size()==1 && compiled.query.stages.back().tasks.size()==4,
                "plain computed Project must remain one parallel native Stage without sampling/Shuffle");
        } else if(mode==8) {
            check(jobs.calls==0 && compiled.query.stages.size()==1 && compiled.query.stages.back().tasks.size()==1,
                "single-source fallback must not invent Range sampling or a Collect Shuffle");
        } else {
            check(compiled.query.stages.size()==unsigned(slice && mode!=2 && mode!=4?3:2) && (mode==5?jobs.calls>=1:jobs.calls==unsigned(mode==3?2:1)),"fixed-source Sort lost its real sampling/resampling Job or Shuffle");
            const auto &maps=compiled.query.stages.front();const auto map=decode_native_range_map(*maps.native_fragment).map;
            check(maps.native_fragment->format_version==87 && maps.tasks.size()==map.input_partitions && (mode==5 || map.input_partitions==unsigned(mode==7?5:4)) &&
                (slice?compiled.query.stages.back().tasks.size()==1:compiled.query.stages.back().tasks.size()==map.buckets),"fixed-source Sort changed original partitions or actual reducers");
            bool has_range=false;
            for(const auto &task:maps.tasks) {
                PreparationJobs::compare_inputs(jobs.source_inputs.at(task.id),task.inputs);
                for(const auto &input:task.inputs)has_range|=bool(input.range);
            }
            if(mode==6)for(const auto &task:maps.tasks)for(const auto &input:task.inputs)check(!input.parquet_read_schema.empty(),
                "mapped external Range must retain a nonempty read schema");
            if(mode==5)check(has_range,"row-group sampling/map must retain nonempty actual read ranges");
            if(mode==1)check(map.buckets==2,"same complete tuple must shrink to two actual reducers");
            if(mode==2 || mode==4)check(map.buckets==1,"empty key domain must shrink to one reducer");
        }
        std::string paths="[";for(const auto &file:files){if(paths.size()>1)paths+=",";paths+=sql_string(file.string());}paths+="]";
        const auto oracle_input=mode==6?"SELECT physical_k AS k,physical_v AS v,physical_payload AS payload FROM read_parquet("+paths+")":
            "SELECT k,v,payload FROM read_parquet("+paths+")";
        const std::string oracle_key=mode==11?"(k + (1::BIGINT))":arithmetic==1?"(k + (-1::BIGINT))":arithmetic==2?"(k - (-9223372036854775800::BIGINT))":"k";
        const std::string public_columns=projection==0?"k,v":projection==1?"v":projection==2?"payload,payload":projection==3?"k":
            projection==4?oracle_key+",v,"+oracle_key:"payload+1,payload+1";
        const auto expected_sql=std::string("SELECT ")+public_columns+" FROM ("+oracle_input+") t WHERE v "+(mode==2?"<":">=")+" 0"+
            (predicate?" AND ("+predicate_sql+")":"")+
            (ordered?" ORDER BY "+oracle_key+" "+(descending?"DESC":"ASC")+" NULLS FIRST, v "+(descending?"ASC":"DESC")+" NULLS LAST":"")+
            (limited?" LIMIT "+std::to_string(count)+" OFFSET "+std::to_string(skip):"");
        const auto expected=values(oracle,ordered?expected_sql:"SELECT * FROM ("+expected_sql+") q ORDER BY ALL");
        auto unrelated=oracle.Query("COPY (SELECT -999::BIGINT k, -999::BIGINT v) TO "+sql_string((root/"later-file.parquet").string())+" (FORMAT PARQUET)");
        if(unrelated->HasError())unrelated->ThrowError();
        // A later unselected file cannot enter the fixed input domain.
        for(int replay=0;replay<2;++replay) {
            test::RegisteredCoordinator coordinator(root/("result-"+std::to_string(replay)),workers);
            const auto result=coordinator.execute_result(compiled.query,QueryResultDelivery::LocalFile);
            check(!result.artifact.empty() && values(oracle,"SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")"+(ordered?"":" ORDER BY ALL"))==expected,
                "fixed-source global Sort and final projection must preserve exact ordered rows/NULLs/duplicates and hide sort keys");
        }
    }
}
// Isolated entry/lifecycle contract fixture. The RPC service records exact
// requested versions; it is not an Iceberg transaction/GC implementation.
class ReadMetadata final : private wire::Metadata::CallbackService {
public:
    explicit ReadMetadata(const fs::path &root):server_({"127.0.0.1",0},"127.0.0.1",root) {
        server_.add_service(this);server_.start();
    }
    ~ReadMetadata(){server_.stop();server_.join();}
    Endpoint endpoint() const{return server_.endpoint();}
    std::atomic<unsigned> begins{0},commits{0},cancels{0};
    std::atomic<bool> wrong_version{false};
private:
    grpc::ServerUnaryReactor *BeginReadTransaction(grpc::CallbackServerContext *context,
            const wire::MetadataBeginReadTransactionRequest *request,wire::MetadataRead *reply) override {
        return server_.dispatch(context,[&,request,reply] {
            check(request->revision()==17 && request->expected_table_id()=="fixed-read" && request->snapshot_only(),
                "preparation must acquire the exact fixed version, never latest or another identity");
            ++begins;*reply->mutable_table()=request->table();reply->set_transaction_id(request->transaction_id());
            reply->set_table_id("fixed-read");reply->set_revision(wrong_version?18:17);reply->set_snapshot(19);
            reply->set_metadata("fixed-metadata-17");
            *reply->add_schema()=protobuf::to_wire(ColumnField{1,"k",{TypeKind::BigInt},true});
        });
    }
    grpc::ServerUnaryReactor *CommitReadTransaction(grpc::CallbackServerContext *context,
            const wire::MetadataReadTransactionRequest *,wire::Empty *) override {
        return server_.dispatch(context,[this]{++commits;});
    }
    grpc::ServerUnaryReactor *CancelReadAcquisition(grpc::CallbackServerContext *context,
            const wire::MetadataReadTransactionRequest *,wire::Empty *) override {
        return server_.dispatch(context,[this]{++cancels;});
    }
    NetworkServer server_;
};
class ReadLifecycleJobs final : public PlanningJobExecutor {
public:
    unsigned calls=0;bool fail=false;
    DeliveredQueryResult run_job(CompiledQuery job) override {
        check(bool(job.lifecycle),"managed preparation Job must own an independent read lifecycle");
        const auto name="read-preparation-"+std::to_string(++calls);
        job.lifecycle->bind(name);job.lifecycle->execution_started();
        SchedulingWorker worker;worker.endpoint={"127.0.0.1",1};worker.incarnation="fixed-reader";
        job.lifecycle->before_dispatch(worker);
        job.lifecycle->local_drained();
        if(fail) {job.lifecycle->finish(false);throw FixtureFailure("injected preparation cancellation");}
        job.lifecycle->finish(true);return {};
    }
};
void fixed_preparation_read_lifecycle(const Directory &directory) {
    const auto root=directory.path/"fixed-read-jobs";ReadMetadata metadata(root/"metadata-rpc");
    std::mutex mutex;std::vector<std::pair<std::string,std::function<void()>>> drains;
    MetadataReadManager manager(metadata.endpoint(),root/"scopes");
    manager.activate([&](const SchedulingWorker &,const std::string &query,std::function<void()> closed) {
        std::lock_guard<std::mutex> guard(mutex);drains.emplace_back(query,std::move(closed));
    });
    auto wait=[&](const std::function<bool()> &condition) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!condition() && std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(std::chrono::milliseconds(10));
        check(condition(),"read-scope fixture timed out waiting for recorded lifecycle boundary");
    };
    const auto table=resolve_metadata_table("table");
    const SourceSnapshot fixed{"fixed-read",17,"fixed-metadata-17",19};const Schema schema{{1,"k",{TypeKind::BigInt},true}};
    auto primary=manager.create();primary->acquire(table,17,fixed.table_id,{},true);primary->bind("read-main");
    ReadLifecycleJobs runner;MetadataReadPlanningJobs jobs(runner,&manager,{{table,fixed,schema}},{});
    auto job=[&] {CompiledQuery result(ExecutionPlan{});result.snapshots={fixed};return result;};
    (void)jobs.run_job(job());runner.fail=true;
    bool cancelled=false;try {(void)jobs.run_job(job());}catch(const FixtureFailure &){cancelled=true;}
    check(cancelled && runner.calls==2 && metadata.begins==3,"preparation scopes must have independent exact-version acquisitions");
    wait([&] {std::lock_guard<std::mutex> guard(mutex);return drains.size()==2;});
    check(metadata.commits==0 && metadata.cancels==0 && !manager.query_drained("read-main") &&
        !manager.query_drained("read-preparation-1") && !manager.query_drained("read-preparation-2"),
        "unknown remote exit must retain read holds despite local success or cancellation");
    std::vector<std::function<void()>> callbacks;
    {std::lock_guard<std::mutex> guard(mutex);for(auto &entry:drains)callbacks.push_back(entry.second);}
    for(auto &closed:callbacks)closed();
    wait([&] {return metadata.commits==1 && metadata.cancels==1;});
    check(!manager.query_drained("read-main"),"sampling cleanup must not release the main read hold");
    metadata.wrong_version=true;bool refused=false;
    try {(void)jobs.run_job(job());}catch(const std::runtime_error &){refused=true;}
    check(refused && runner.calls==2,"changed version must fail before any preparation dispatch");
    wait([&] {return metadata.cancels==2;});
    primary->finish(true);wait([&] {return metadata.commits==2;});manager.stop();
}
void copied_limit_execution(const Directory &directory) {
    std::vector<Built> plans;
    for(int mode:{2,5}) {
        Input input{0,4,1,1,false,1,1};input.limit_mode=mode;input.limit=2;input.offset=1;
        plans.push_back(compile(input));
    }
    d::DuckDB database(nullptr);d::Connection oracle(database);
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",directory.path/"worker");worker.start();
    for(size_t index=0;index<plans.size();++index)for(unsigned replay=0;replay<2;++replay) {
        const auto &built=plans[index];
        check(built.planning_heap_closed && built.runtime.expired() && built.services.expired(),
            "copied Limit retained its compilation owner");
        test::RegisteredCoordinator coordinator(directory.path/("copy-"+std::to_string(index)+"-"+std::to_string(replay)),
            {worker.endpoint()});
        const auto result=coordinator.execute_result(built.execution.query,QueryResultDelivery::LocalFile);
        check(!result.sealed_empty && !result.artifact.empty(),"copied Limit unexpectedly lost its result");
        check(read(oracle,"SELECT stored_id FROM read_parquet("+sql_string(result.artifact.string())+")")==read(oracle,built.oracle),
            "copied CollectLimit/TopK result differs from independent order/slice oracle");
    }
}
void run(const Directory &directory) {
    d::DuckDB oracle_database(nullptr);d::Connection oracle(oracle_database);
    detached_range_region_contract();
    constexpr auto lo=std::numeric_limits<int64_t>::min(),hi=std::numeric_limits<int64_t>::max();
    std::vector<Built> plans;
    for(const auto input:std::vector<Input>{{0,11,3},{5,-8,-4},{-8,-4,2},{-3,-8,-2},{17,18,7},
        {hi-8,hi,3},{lo+8,lo,-3},{lo,hi,hi},{hi,lo,lo}})plans.push_back(compile(input));
    for(int pipeline:{1,2,3})for(const auto input:std::vector<Input>{{0,10,1,1,false,1,pipeline},
        {0,10,1,3,false,1,pipeline},{0,4,1,6,false,1,pipeline},{5,5,1,3,false,1,pipeline}})plans.push_back(compile(input));
    for(int mode:{1,2})for(int pipeline:{1,2,3})for(int slices:{1,3,6})for(int bound:{0,2,20}) {
        Input input{0,4,1,slices,false,1,pipeline};input.limit_mode=mode;input.limit=bound;
        if(mode==2 && bound==2)input.offset=1;
        plans.push_back(compile(input));
    }
    for(int slices:{1,3,6})for(int pipeline:{1,2,3})for(int bound:{0,2,20,-1}) {
        Input input{0,4,1,slices,false,1,pipeline};input.limit_mode=3;input.limit=bound;input.offset=bound==0?0:1;plans.push_back(compile(input));
    }
    {Input input{5,5,1,3,false,1,1};input.limit_mode=3;plans.push_back(compile(input));}
    for(int slices:{1,3,6})for(int pipeline:{1,2,3})for(bool descending:{false,true}) {
        Input input{0,4,1,slices,false,1,pipeline};input.limit_mode=5;input.limit=3;input.offset=1;input.descending=descending;plans.push_back(compile(input));
    }
    {Input input{5,5,1,3,false,1,1};input.limit_mode=5;plans.push_back(compile(input));}
    for(int slices:{1,3,6})for(int pipeline:{1,2,3})for(bool descending:{false,true}) {
        Input input{0,4,1,slices,false,1,pipeline};input.limit_mode=7;input.descending=descending;plans.push_back(compile(input));
    }
    for(int slices:{1,3}) {Input input{0,10,1,slices,false,1,3};input.limit_mode=8;input.descending=true;plans.push_back(compile(input));}
    for(int slices:{1,3,6})for(int pipeline:{1,2,3}) {
        Input ascending{0,10,1,slices,false,1,pipeline};ascending.limit_mode=9;plans.push_back(compile(ascending));
        Input descending{5,-7,-2,slices,false,1,pipeline};descending.limit_mode=9;descending.descending=true;plans.push_back(compile(descending));
    }
    {Input input{5,5,1,3,false,1,1};input.limit_mode=7;input.descending=true;plans.push_back(compile(input));}
    for(int slices:{1,3})for(bool descending:{false,true}) {
        Input input{0,10,1,slices,false,1,3};input.limit_mode=6;input.limit=4;input.offset=1;input.descending=descending;plans.push_back(compile(input));
    }
    for(int slices:{1,3})for(int bound:{2,20,-1}) {
        Input input{0,4,1,slices,false,1,3};input.limit_mode=4;input.limit=bound;input.offset=1;plans.push_back(compile(input));
    }
    for(int slices:{1,6})for(int bound:{-1,2}) {Input input{0,4,1,slices,false,1,1};input.limit_mode=2;input.limit=bound;input.offset=1;plans.push_back(compile(input));}
    for(int mode:{1,2}) {Input input{5,5,1,3,false,1,1};input.limit_mode=mode;plans.push_back(compile(input));}
    for(const auto &built:plans)check(built.planning_heap_closed && built.session_connection.expired() && built.runtime.expired() && built.services.expired() && built.rdd.expired(),
        "persisted Range EP retained Session/runtime/services/RDD owner");
    for(const auto input:std::vector<Input>{{0,11,3,{},false,3},{0,10,1,3},{0,4,1,6},{1,-2,-2,6},
        {5,5,1,3},{0,5,-1,3},{0,130,1,130},{lo,hi,hi,100},{hi,lo,lo,100}})plans.push_back(compile(input));
    for(const auto &built:plans)check(built.planning_heap_closed && built.session_connection.expired() && built.runtime.expired() &&
        built.services.expired() && built.rdd.expired(),"multi/empty Range retained its planning owner");
    rejects(Phase::ToRDD,"native read Range requires a batch leaf",[&]{(void)compile({0,11,3,1,true});});
    rejects(Phase::ToRDD,"native Range requires its batch leaf and legal partition domain",[&]{(void)compile({0,11,3,0});});
    // The LP cardinality exceeds DuckDB's signed current_idx limit; planning
    // must refuse during actual native compilation, without scheduling a Task.
    rejects(Phase::Lower,"Native Range partition exceeds DuckDB signed ordinal capacity",[&]{(void)compile({lo,hi,1});});
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
    ordinary_sort_exchange(directory,{first.endpoint(),second.endpoint()});
    fixed_source_sort(directory,{first.endpoint(),second.endpoint()});
    fixed_preparation_read_lifecycle(directory);
    for(size_t index=0;index<plans.size();++index) for(size_t replay=0;replay<2;++replay) {
        const auto &built=plans[index];
        test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(index)+"-"+std::to_string(replay)),
            {first.endpoint(),second.endpoint()});
        const auto delivered=coordinator.execute_result(built.execution.query,QueryResultDelivery::LocalFile);
        const bool no_tasks=std::all_of(built.execution.query.stages.begin(),built.execution.query.stages.end(),
            [](const auto &stage){return stage.tasks.empty();});
        if(no_tasks) {
            check(delivered.sealed_empty && delivered.artifact.empty() && coordinator.attempts().empty(),
                "empty Range invented output files or Attempts");
            continue;
        }
        check(!delivered.sealed_empty,"nonempty Range became a zero-task result");
        // Spark collect follows partition order, each partition follows its step.
        const auto actual=read(oracle,"SELECT stored_id FROM read_parquet("+sql_string(delivered.artifact.string())+")");
        const auto expected=read(oracle,built.oracle);
        if(built.unordered_count) {
            check(actual.size()==*built.unordered_count,"Collect global limit/offset cardinality differs from Spark");
            std::set<int64_t> seen;
            for(auto value:actual)check(std::find(expected.begin(),expected.end(),value)!=expected.end() && seen.insert(value).second,
                "Collect emitted a row outside its actual input or duplicated an input row");
        } else check(actual==expected,"Range Worker replay values/order differ from independent DuckDB");
        unsigned selected=0;for(const auto &attempt:coordinator.attempts())if(attempt.state=="selected") {
            ++selected;const auto stage=std::find_if(built.execution.query.stages.begin(),built.execution.query.stages.end(),
                [&](const auto &value){return value.id==attempt.identity.stage_id;});
            check(stage!=built.execution.query.stages.end() && attempt.identity.task_id<stage->tasks.size(),"Range selected a false Task identity");
        }
        size_t tasks=0;for(const auto &stage:built.execution.query.stages)tasks+=stage.tasks.size();
        check(selected==tasks,"Range omitted real empty/nonempty partition Tasks");
    }
}
}
int main(int argc,char **argv) {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto binding=util::ThreadContext::bind_root();Directory directory;
        if(argc==2 && std::string(argv[1])=="--range-shuffle") {
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
            WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
            ordinary_sort_exchange(directory,{first.endpoint(),second.endpoint()},true);
        } else if(argc==2 && std::string(argv[1])=="--range-region-contract") {
            detached_range_region_contract();
        } else if(argc==2 && std::string(argv[1])=="--read-lifecycle") {
            fixed_preparation_read_lifecycle(directory);
        } else if(argc==2 && std::string(argv[1])=="--copied-limit") {
            copied_limit_execution(directory);
        } else {
            check(argc==1,"unknown Range execution fixture selection");run(directory);
        }
        directory.success=true;
        std::cout<<"Native Range selected fixture passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
