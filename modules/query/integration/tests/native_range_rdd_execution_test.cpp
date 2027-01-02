#include "gtest_runner.hpp"
#include "../../../../tests/experimental_methods_access.hpp"
#include "../../../../tests/support/semantic_call_site.hpp"
#include "../../../../tests/support/shared_worker_fixture.hpp"
#include "file_backed_aqe_fixture.hpp"
#include "native_job_running_cancel_fault.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/rpc_trace.hpp"
#include <array>
#include <chrono>
#include <future>
#include <thread>
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "../src/rdd_graph/region_analysis.hpp"
#include "../src/range_compilation_reuse.hpp"
#include <cctype>
#include "lemo/master/task_scheduler.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/query/query_error.hpp"
#include <cstdlib>
#include <set>
#include <algorithm>
#include <iterator>
#include <unistd.h>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/native_resource_fixture.hpp"
#include "lemo/native_planning/compilation_identity.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_aqe_task_plan.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include <condition_variable>
#include <mutex>
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/plan/source_inputs.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/duckdb/planning_connection.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include <limits>
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/spark_optimizer.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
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
#include <functional>
#include <iostream>
#include <sstream>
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
    fs::path path; bool success=false; bool owned=true;
    explicit Directory(fs::path borrowed) : path(std::move(borrowed)), owned(false) {}
    Directory() {
        auto text=(fs::temp_directory_path()/"lemo-range-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Range fixture directory");path=text;
    }
    ~Directory() {
        if(!owned)return;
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
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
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
        const auto project = make<e::ProjectExec>(
            c::Project::ProjectList{copied->region()->output()[0]}, copied->region());
        const auto chained = make<NativeNarrowPlanningRDD>(project, copied, attachment,
            NativeSortBinding::Ptr{}, NativeLimitBinding::Ptr{});
        check(chained->parent() == copied && chained->projection_filter_input() == parent &&
            find_native_partition_input(*chained) == parent && !find_native_one_row_input(*chained),
            "Project chain lost its immediate parent or Range input");
        const auto mapping = native_ordered_local_input_mapping(*chained);
        check(mapping && mapping->size() == 1 && mapping->front() == 0 &&
            native_ordered_local_input_mapping(*chained) == mapping,
            "Repeated Project analysis changed the ordered input ordinal");
        check(copied->region()->children()[0]!=parent->range(),"Range fixture must cross a detached physical copy");
        check(native_rdd_execution_detail::regions(copied).size()==1,
            "detached equivalent Range must retain its one actual region");
        {
            using Reuse = native_rdd_execution_detail::RangeCompilationReuse;
            Reuse exchange(Reuse::Scope::PreparedExchange);
            const auto schema = prepare_native_rdd_output_schema(*parent);
            size_t builds = 0;
            const auto build = [&] {
                ++builds;
                return compile_native_rdd_region(*parent, schema);
            };
            const auto sample = exchange.compile(parent, {}, schema, build);
            const auto shuffle = exchange.compile(parent, {}, schema, build);
            check(builds == 1 && exchange.hits() == 1 && sample.computation == shuffle.computation,
                "prepared exchange rebuilt a matching sampling computation");
            exchange.finish_preparation();
            const auto result = exchange.compile(parent, {}, schema, build);
            check(builds == 1 && exchange.hits() == 2 && sample.computation == result.computation,
                "final lowering lost the prepared computation");
            const NativeRDDRegionSelection selected{parent, {}};
            exchange.compile(parent, selected, schema, build);
            exchange.compile(parent, selected, schema, build);
            check(builds == 3 && exchange.hits() == 2,
                "final lowering ignored selection identity or populated the read-only index");
            bool propagated = false;
            try {
                exchange.compile(parent, selected, schema, []() -> NativeRDDCompiledRegion {
                    throw FixtureFailure("fresh compilation failed");
                });
            } catch (const FixtureFailure &) { propagated = true; }
            check(propagated, "cache miss masked a compilation failure");
            exchange.clear();
            check(exchange.empty() && !exchange.hits(), "reset retained prepared definitions");

            CancellationSource cancelled;
            NativePlanningCancellationScope scope(CancellationContext{}.with(cancelled.token()));
            d::Connection connection(runtime->database());
            const auto frozen = attachment.with_environment(connection, scope.cancellation());
            const auto source = make<NativeRangePlanningRDD>(leaf, frozen);
            const auto another = make<NativeRangePlanningRDD>(leaf, frozen);
            Reuse replan(Reuse::Scope::SourceReplan);
            const auto compile = [&](NativeBatchPlanningRDD::Ptr root) {
                return replan.compile(root, {}, schema, [&] {
                    ++builds;
                    return compile_native_rdd_region(*root, schema);
                });
            };
            builds = 0;
            compile(parent);
            check(replan.empty(), "unbound services entered the source replan index");
            const auto first = compile(source);
            compile(source);
            check(builds == 3 && !replan.hits(), "initial compilation consumed its own entries");
            replan.finish_preparation();
            const auto hit = compile(source);
            check(builds == 3 && replan.hits() == 1 && first.computation == hit.computation &&
                first.output_layout == hit.output_layout, "source replan lost its exact compiled input");
            compile(another);
            compile(another);
            check(builds == 5 && replan.hits() == 1, "replan reused a different RDD or extended the index");
            const auto miss = []() -> NativeRDDCompiledRegion { throw FixtureFailure("expected miss"); };
            auto different = schema;
            different.front().nullable = !different.front().nullable;
            size_t misses = 0;
            try { replan.compile(source, {}, different, miss); } catch (const FixtureFailure &) { ++misses; }
            try { replan.compile(source, NativeRDDRegionSelection{source, {}}, schema, miss); }
            catch (const FixtureFailure &) { ++misses; }
            check(misses == 2, "replan skipped compilation across a layout or input boundary change");
            cancelled.cancel();
            bool stopped = false;
            try { compile(source); } catch (const Cancelled &) { stopped = true; }
            check(stopped && builds == 5 && replan.hits() == 1, "source replan hit bypassed cancellation");
        }
        constexpr size_t depth = 64;
        NativeBatchPlanningRDD::Ptr nested = copied;
        for (size_t level = 0; level < depth; ++level) {
            const auto union_plan = make<e::UnionExec>(e::SparkPlan::Children{nested->region(), copied->region()});
            nested = make<NativeUnionPlanningRDD>(union_plan,
                std::vector<NativeBatchPlanningRDD::Ptr>{nested, copied}, attachment);
            check(nested->region()->children()[0] != union_plan->children()[0] &&
                nested->region()->children()[1] != copied->region(),
                "Union must preserve independent physical copies for Range split validation");
        }
        const auto regions = native_rdd_execution_detail::regions(nested);
        check(regions.size() == 2 * depth + 1 && regions.back().root == nested,
            "deep Union must lower all repeated source occurrences independently");
        for (size_t index = 2; index < regions.size(); index += 2) {
            check(regions[index - 1].root == copied &&
                regions[index].parents == std::vector<size_t>{index - 2, index - 1},
                "deep Union must retain child-first output order and both parent slots");
        }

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
    auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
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
    if(input.limit_mode==6 || input.limit_mode==8 || input.limit_mode==9) {
        CatalystExpressionCompiler ordering(*connection,c::AttributeSeq(logical->output()));
        const auto order=ordering.bind_order(make<c::SortOrder>(logical->output()[0],
            input.descending?c::SortDirection::descending():c::SortDirection::ascending()));
        logical=make<c::Sort>(c::SortOrder::Ordering{order},input.limit_mode!=8,logical);
    }
    if(input.limit_mode==6) {
        logical=c::Limit::apply(make<c::Literal>(d::Value::INTEGER(input.limit)),logical);
        if(input.offset)logical=make<c::Offset>(make<c::Literal>(d::Value::INTEGER(input.offset)),logical);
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
        // The constant-false Filter is still a zero-row input when PruneFilters is disabled.
        conf->set_conf_string("spark.sql.optimizer.excludedRules",conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.EliminateSorts,org.apache.spark.sql.catalyst.optimizer.OptimizeOneRowPlan");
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
            const auto physical=qe->executed_plan();
            const auto retained=cast<e::SortExec>(physical);
            if (!retained || !retained->global() || !retained->child()->output_partitioning()->satisfies(
                    *retained->required_child_distribution()[0]))
                throw FixtureFailure("disabled optional rules must retain a legal global Sort"
                    "\noptimized:\n" + qe->optimized_plan()->tree_string() + "\nphysical:\n" + physical->tree_string());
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
    const StorageSchema storage{{37,"stored_id",encode_duckdb_storage_type(d::LogicalType::BIGINT),false}};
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
            if(task_native_fragment(spec)->range_input)check(required_task_protocol(spec)==lemo::current_task_protocol &&
                !task_protocol_compatible(spec, lemo::current_task_protocol + 1) && spec.range_partition==task.partition_id,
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
            check(required_task_protocol(spec)==lemo::current_task_protocol && !task_protocol_compatible(spec, lemo::current_task_protocol + 1) && spec.range_partition==i,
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
    // Closing the owner runs its final full collection.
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
        const auto &base = job.stages.front().checked_computations.at(0);
        check(base && base->children().size() == 1 && same_native_task_fragment(base->fragment(),
            *job.stages.front().native_fragment), "sampling lost the checked action");
        const auto &input = base->children().front();
        if (sample.resample) {
            check(sample.fraction > 0, "resample lost Bernoulli fraction");
            check(sketch_input_.lock() == input, "resampling rebuilt the original sketch input");
            ++resamples;
        } else sketch_input_ = input;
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
    uint32_t expected_budget=0,calls=0,resamples=0;
    std::map<uint32_t,std::vector<PlanInput>> source_inputs;
private:
    std::weak_ptr<const TaskComputationBase> sketch_input_;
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
// Actual serial preparation actions share the SQL output owner with sampling
// and Result. Expected rows are independently computed by DuckDB below.
class PreparationReadDrain final : public ExecutionLifecycle {
public:
    void bind(const std::string &) override {}
    void before_dispatch(const SchedulingWorker &) override {}
    void execution_started() override {}
    void local_drained() override { ++drains; }
    void finish(bool) override {}
    unsigned drains = 0;
};
class PreparedJobs final : public PlanningJobExecutor {
public:
    PreparedJobs(fs::path root,const std::vector<Endpoint> &workers,bool state_replay=true)
        : root_(std::move(root)),cluster_(workers),domain_(std::make_shared<SqlExecutionDomain>()),state_replay_(state_replay) {}
    ~PreparedJobs() override { if(!jobs_.empty()) jobs_.back()->finish_shared_execution(); }
    PreparedExchangeOutputs run_exchanges(CompiledQuery query,const std::vector<uint32_t> &targets) override {
        ++prefix_calls;
        check(query.native_job && query.native_job->action == NativeJobCompilation::Action::ExchangePreparation &&
            query.native_job->preparation_stages == targets,
            "prepared compiler must publish its exact bound Exchange action");
        check(!query.adaptive && !query.result_action_factory && !query.native_job->make_result_observer,
            "prepared compiler must not publish Result/AQE attachments");
        for(const auto &stage:query.stages)for(const auto &task:stage.tasks)
            for(const auto &read:task.input_ports)pair_reads+=read.kind==PartitionReadKind::PartitionPairs;
        for(const auto &stage:query.stages) if(std::find(targets.begin(),targets.end(),stage.id)!=targets.end())
            for(const auto &exchange:stage.exchanges) {
                if(exchange.kind==ExchangeKind::Hash)hash_map_widths.push_back(stage.tasks.size());
                if(exchange.kind==ExchangeKind::Gather) {
                check(exchange.buckets==1,"Single preparation changed its original bucket domain");++gather_calls;
                }
            }
        const auto description=std::find_if(query.stages.begin(),query.stages.end(),[&](const auto &stage){return stage.id==query.result_stage;});
        check(description!=query.stages.end(),"prefix lost its unused Result description");
        const auto schema=stage_output_schema(*description,query.result_port);
        const bool broadcast=std::any_of(description->exchanges.begin(),description->exchanges.end(),
            [](const auto &exchange){return exchange.kind==ExchangeKind::Broadcast;});
        if(broadcast) {
            // This fixture broadcasts one public BIGINT Parquet column, not
            // a Shuffle's unused constant-projection Result suffix.
            check(schema.size()==1 && schema.front().type.kind==StorageTypeId::BigInt,
                "Broadcast preparation changed its public scalar build schema");
        } else check(schema.size()==1 && schema.front().type.kind==StorageTypeId::Integer,
            "Shuffle prefix Result description must never expose native aggregate carriers");
        if(prefix_calls==1 && state_replay_) for(bool snapshot:{false,true}) {
            NetworkOptions options;options.aqe_enabled=false;
            test::MetadataCoordinator replay(root_/(snapshot?"snapshot-replay":"raw-replay"),options,
                cluster_.scheduling(),cluster_.scheduler());
            const auto bytes=encode_plan(static_cast<const ExecutionPlan &>(query),replay.query_id());
            const auto plan=decode_plan(bytes,replay.query_id());
            const auto result=snapshot?replay.execute_result(make_plan_snapshot(plan,replay.query_id()),{},QueryResultDelivery::LocalFile):
                replay.execute_result(plan,QueryResultDelivery::LocalFile);
            d::DuckDB database;d::Connection oracle(database);
            const auto rows=values(oracle,"SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")");
            check(!rows.empty() && std::all_of(rows.begin(),rows.end(),[](const auto &row){return row==std::vector<std::string>{"1"};}),
                "stripped/replayed preparation description leaked internal aggregate state");
        }
        auto &coordinator=create(true);
        const bool round_robin = std::any_of(query.stages.begin(), query.stages.end(), [&](const auto &stage) {
            return std::find(targets.begin(), targets.end(), stage.id) != targets.end() &&
                std::any_of(stage.exchanges.begin(), stage.exchanges.end(), [](const auto &exchange) {
                    return exchange.kind == ExchangeKind::RoundRobin;
                });
        });
        auto result=coordinator.execute_exchanges(std::move(query).bind_execution(coordinator.query_id()));
        if (targets.size() > 1) {
            check(result.outputs.size() == targets.size(), "multi-target action lost a receipt");
            batch_outputs = result.outputs;
            // The consumer must use the Stage identity, not the position.
            std::reverse(result.outputs.begin(), result.outputs.end());
            if (duplicate_receipt) result.outputs.back() = result.outputs.front();
        }
        if (round_robin) {
            check(result.outputs.size() == 1 && result.outputs.front(), "RoundRobin prefix lost its selected output");
            round_robin_output = result.outputs.front();
        }
        for(const auto &attempt:coordinator.attempts())
            if(attempt.state=="selected") prefix_tasks.insert({attempt.identity.stage_id,attempt.identity.task_id});
        return result;
    }
    DeliveredQueryResult run_job(CompiledQuery query) override {
        if (query.subquery_preparation) {
            ++subquery_calls;
            if (query.native_job && query.native_job->source_plan_selected) ++adaptive_subquery_calls;
            check(query.subquery_preparation->matches(query.validation,query.result_stage),
                "prepared scalar lost its validated native action");
            auto &coordinator = create(true);
            auto read = std::make_shared<PreparationReadDrain>();
            coordinator.attach_lifecycle(read);
            auto definition = std::move(query).bind_execution(coordinator.query_id());
            auto factory = std::move(definition.result_action_factory);
            check(bool(factory), "prepared scalar requires its native Result action");
            auto action = factory->create();
            auto result = action->execute(coordinator, std::move(definition), QueryResultDelivery::LocalFile);
            check(read->drains == 0, "preparation read drained before its shared SQL domain");
            preparation_reads.push_back(std::move(read));
            return result;
        }
        const auto stage=std::find_if(query.stages.begin(),query.stages.end(),[&](const auto &value){return value.id==query.result_stage;});
        check(stage!=query.stages.end() && stage->native_fragment && is_native_range_sample(*stage->native_fragment),
            "prepared AQE issued an unrelated preparation action");
        sample_widths.push_back(stage->tasks.size());
        check_group_coverage(query, *stage);
        return create(true).execute_result(query,QueryResultDelivery::LocalFile);
    }
    void check_group_coverage(const CompiledQuery &query, const PlanStage &stage) {
        if(stage.tasks.size()==1 && proof_checks==0) {
            const auto &task=stage.tasks.front();
            for(size_t i=0;i<task.inputs.size();++i) {
                const auto &input=task.inputs[i];
                if(!input.shuffle || !input.producer || input.shuffle->map_end<=input.shuffle->map_begin+1 ||
                        input.shuffle->bucket_end<=input.producer->partition+1)continue;
                for(int defect:{0,1,2}) {
                    auto invalid=static_cast<const ExecutionPlan &>(query);
                    auto bad=std::find_if(invalid.stages.begin(),invalid.stages.end(),[&](const auto &value){return value.id==stage.id;});
                    auto &changed=bad->tasks.front();
                    if(defect==0)--changed.inputs[i].shuffle->map_end;
                    else if(defect==1)--changed.inputs[i].shuffle->bucket_end;
                    else {
                        const auto duplicate=uint32_t(changed.inputs.size());changed.inputs.push_back(changed.inputs[i]);
                        for(auto &port:changed.input_ports)if(std::find(port.inputs.begin(),port.inputs.end(),i)!=port.inputs.end())
                            port.inputs.push_back(duplicate);
                    }
                    bool refused=false;
                    try {(void)validate_plan(invalid);}catch(const std::invalid_argument &){refused=true;}
                    check(refused,"complete grouped input proof accepted a missing map/bucket or overlapping read");++proof_checks;
                }
                break;
            }
        }
    }
    DeliveredQueryResult result(CompiledQuery query, std::optional<uint32_t> cancel_task = {}) {
        for(const auto &stage:query.stages)for(const auto &task:stage.tasks)
            for(const auto &read:task.input_ports)pair_reads+=read.kind==PartitionReadKind::PartitionPairs;
        auto &coordinator=create(false);
        const auto result_stage = query.result_stage;
        auto definition=std::move(query).bind_execution(coordinator.query_id());
        const auto execute = [&] {
            if (auto factory=std::move(definition.result_action_factory)) {
                definition.result_action_factory.reset();
                return factory->create()->execute(coordinator,std::move(definition),QueryResultDelivery::LocalFile);
            }
            return coordinator.execute_result(std::move(definition),QueryResultDelivery::LocalFile);
        };
        if (!cancel_task) {
            auto result = execute();
            for (const auto &read : preparation_reads)
                check(read->drains == 1, "shared SQL close did not drain preparation read exactly once");
            return result;
        }
        check(bool(definition.result_action_factory), "cancellation requires the actual prepared Result action");
        const auto gate = std::make_shared<test::native_job_cancel::BatchGate>(
            TaskIdentity{coordinator.query_id(),result_stage,*cancel_task,0});
        test::native_job_cancel::GateScope scope(gate);
        auto running = std::async(std::launch::async,[&] {
            auto thread = util::ThreadContext::bind_root();
            try { (void)execute(); }
            catch (const Cancelled &) { return true; }
            return false;
        });
        // Release the Worker gate before joining the future on every exit.
        struct Release {
            std::shared_ptr<test::native_job_cancel::BatchGate> gate;
            ~Release() { gate->release(); }
        } release{gate};
        gate->wait();
        check(coordinator.request_cancel(), "running Local Read published before cancellation");
        {
            const auto context = gate->retain_context();
            check(bool(context), "running Local Read lost its Worker TaskContext");
            const auto interrupted_by = std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!context->is_interrupted()) {
                check(std::chrono::steady_clock::now() < interrupted_by,
                    "running Local Read Worker did not receive cancellation");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
        gate->release();
        check(running.get() && !gate->timed_out(), "running Local Read did not report cancellation");
        const auto workers = cluster_.scheduling().discover();
        check(!workers.empty(), "cancelled Local Read lost its registered Workers");
        coordinator.finish_shared_execution();
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        for (const auto &worker : workers) {
            NetworkClient client(worker.endpoint, 1000);
            while (client.capacity(worker.incarnation).running ||
                    !client.close_query(worker.incarnation, coordinator.query_id())) {
                check(std::chrono::steady_clock::now() < deadline, "cancelled Local Read did not drain");
                std::this_thread::sleep_for(std::chrono::milliseconds(5));
            }
        }
        check(gate->callbacks_finished(true), "cancelled Local Read retained its Worker TaskContext");
        check(!fs::exists(root_/std::to_string(jobs_.size()-1)/"result.parquet"),
            "cancelled Local Read published a Result artifact");
        return {};
    }
    std::function<void(const TaskIdentity &)> before_result_reserve;
    const auto &result_attempts() const { return jobs_.back()->attempts(); }
    std::vector<std::shared_ptr<const Materialization>> batch_outputs;
    bool duplicate_receipt = false;
    std::shared_ptr<const Materialization> round_robin_output;
    size_t prefix_calls=0,proof_checks=0,gather_calls=0,pair_reads=0,subquery_calls=0;
    size_t adaptive_subquery_calls = 0;
    std::vector<size_t> hash_map_widths;
    std::vector<size_t> sample_widths;
    std::set<std::pair<uint32_t,uint32_t>> prefix_tasks;
private:
    test::MetadataCoordinator &create(bool preparation) {
        NetworkOptions options;
        auto hooks = cluster_.scheduling();
        if (!preparation && before_result_reserve) {
            hooks.reserve = [reserve = hooks.reserve, before = before_result_reserve](
                    const SchedulingWorker &worker, const TaskIdentity &task) {
                before(task);
                return reserve(worker, task);
            };
        }
        auto next=std::make_unique<test::MetadataCoordinator>(root_/std::to_string(jobs_.size()),options,
            std::move(hooks),cluster_.scheduler(),domain_,preparation);
        auto &result=*next; jobs_.push_back(std::move(next));return result;
    }
    fs::path root_;
    test::RegisteredWorkers cluster_;
    std::shared_ptr<SqlExecutionDomain> domain_;
    std::vector<std::unique_ptr<test::MetadataCoordinator>> jobs_;
    bool state_replay_;
    std::vector<std::shared_ptr<PreparationReadDrain>> preparation_reads;
};
void reused_output_nullability() {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &access) {
        for(bool original_nullable:{false,true})for(bool visible_nullable:{false,true}) {
            const auto original=make<c::AttributeReference>("original",d::LogicalType::BIGINT,original_nullable);
            const auto visible=make<c::AttributeReference>("visible",d::LogicalType::BIGINT,visible_nullable)->with_qualifier({"reuse"});
            const auto leaf=make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{original}));
            const auto exchange=make<e::exchange::BroadcastExchangeExec>(c::IdentityBroadcastMode::instance(),leaf);
            const auto reused=make<e::exchange::ReusedExchangeExec>(e::SparkPlan::Attributes{visible},exchange);
            bool rejected=false;
            try {
                const auto adapted=native_adaptive_task_plan(access,reused);
                check(!original_nullable || visible_nullable,"reuse narrowed nullable source without rejection");
                check(adapted->output().size()==1 && adapted->output()[0]->fast_equals(*visible),
                    "reuse view must preserve visible ExprId, qualifier, name and conservative nullability");
            } catch(const e::UnsupportedQueryExecutionPath &) { rejected=true; }
            check(rejected==(original_nullable && !visible_nullable),"reuse nullability qualification changed");
        }
    });
    host.collect();host.close();
}
void prepared_independent_dpp(const Directory &directory, const std::vector<Endpoint> &workers) {
    d::DuckDB db;
    d::Connection oracle(db);
    for (const bool integer : {false, true}) {
        const std::string suffix=integer?"integer":"bigint";
        const auto first=directory.path/("dpp-"+suffix+"-match.parquet");
        const auto second=directory.path/("dpp-"+suffix+"-miss.parquet");
        const auto build=directory.path/("dpp-"+suffix+"-build.parquet");
        const auto write=[&](const fs::path &path,const std::string &source) {
            check(!oracle.Query("COPY ("+source+") TO "+sql_string(path.string())+" (FORMAT PARQUET)")->HasError(),
                "cannot create independent DPP input");
        };
        write(first,"SELECT 1::"+suffix+" AS key, range AS value FROM range(256)");
        write(second,"SELECT 2::"+suffix+" AS key, range AS value FROM range(256)");
        write(build,"SELECT * FROM (VALUES (1::"+suffix+",1::BIGINT),(2,0)) AS data(key,marker)");
        auto probe=discover_parquet_table({first,second});
        const auto dimension=discover_parquet_table({build});
        probe.snapshot=SourceSnapshot{"dpp-"+suffix,1,"file:///test/dpp-"+suffix+".metadata.json",1};
        probe.statistics=TableStatistics{512};
        auto fixed_dimension=dimension;
        fixed_dimension.statistics=TableStatistics{2};
        auto query=test::scan_query_fixture("probe",probe);
        query.relational->relations.push_back({2,"dimension","dimension",TableDefinition({},dimension.schema)});
        auto &block=query.native_blocks.front();
        block.inputs.push_back({2,0,"dimension",dimension.schema});
        block.joins.push_back({2,0,0,NativeJoinKind::Inner,{}});
        block.joins.push_back({0,1,2,NativeJoinKind::Inner,comparison_expression("=",
            test::query_column(query,1,"key"),test::query_column(query,2,"key"))});
        block.join_root=3;
        block.filter=comparison_expression("=",test::query_column(query,2,"marker"),integer_expression(1));
        test::query_outputs(query,{{"value",test::query_column(query,1,"value")}});
        const auto expected=values(oracle,"SELECT p.value FROM read_parquet(["+
            sql_string(first.string())+","+sql_string(second.string())+"]) p JOIN read_parquet("+
            sql_string(build.string())+") b USING (key) WHERE b.marker=1 ORDER BY p.value");
        for (const auto &[broadcast_only, dpp_enabled] :
                {std::pair{true, true}, std::pair{false, false}, std::pair{false, true}}) {
            const bool independent = dpp_enabled && !broadcast_only;
            NativePlanningOptions options;
            options.auto_broadcast=false;
            auto prepared=native_preparation_detail::prepare_standard_read(4,options,true,true,false,broadcast_only);
            prepared.conf->set_conf_string("spark.sql.optimizer.dynamicPartitionPruning.enabled", dpp_enabled ? "true" : "false");
            prepared.conf->set_conf_string("spark.sql.adaptive.autoBroadcastJoinThreshold","-1");
            NativeReadPlanningApplication app(NativePlanningRuntime::create_native_safe(),
                NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
                    NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{})));
            auto configure=[&](e::PlanningOwnerAccess &access) {
                auto result=prepared.configure(access);
                if (!broadcast_only)
                    result.fixed_partition_values.emplace("probe",NativeFixedPartitionValues{probe.schema.front().id,*probe.snapshot,
                        {{p::fixed_source_uri(first.string()),1},{p::fixed_source_uri(second.string()),2}}});
                return result;
            };
            PreparedJobs jobs(directory.path/("dpp-"+suffix+(broadcast_only?"-baseline":dpp_enabled?"-enabled":"-disabled")),workers);
            auto compiled=app.compile(query,{{"probe",probe},{"dimension",fixed_dimension}},prepared.conf,configure,
                prepared.identity,prepared.session,[]{},scalar_storage_schema(block.output_schema),&jobs);
            check(jobs.subquery_calls==(independent?1u:0u),
                "the independent DPP case must run exactly one real preparation Result");
            check(jobs.adaptive_subquery_calls == size_t(independent && !integer),
                "the BIGINT DPP case requires its source-selected AQE Result action");
            std::set<std::string> selected;
            for (const auto &stage : compiled.query.stages) for (const auto &task : stage.tasks)
                for (const auto &input : task.inputs) if (!input.uri.empty()) selected.insert(p::fixed_source_uri(input.uri));
            check(selected.count(p::fixed_source_uri(first.string())) &&
                selected.count(p::fixed_source_uri(second.string()))==size_t(!independent),
                "only independent DPP may exclude the nonmatching fixed-source file");
            const auto result=jobs.result(std::move(compiled.query));
            check(values(oracle,"SELECT * FROM read_parquet("+sql_string(result.artifact.string())+") ORDER BY value")==expected,
                "independent DPP changed the result bag");
        }
    }
}
const PlanStage &single_sort_result(const CompiledQuery &query, const PreparedJobs &jobs) {
    check(jobs.sample_widths.empty() && !jobs.hash_map_widths.empty(),
        "coalesced terminal Sort must retain the Hash writer and omit Range sampling");
    for (const auto &stage : query.stages)
        for (const auto &exchange : stage.exchanges)
            check(exchange.kind != ExchangeKind::Range, "coalesced terminal Sort retained a Range Exchange");
    const auto result = std::find_if(query.stages.begin(), query.stages.end(),
        [&](const auto &stage) { return stage.id == query.result_stage; });
    check(result != query.stages.end() && result->tasks.size() == 1 && query.result_action_factory,
        "coalesced terminal Sort lost its single prepared Result action");
    return *result;
}
void prepared_source_exchange(const Directory &directory,const std::vector<Endpoint> &workers) {
    const std::string parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
    std::ostringstream planning_log, timings, direct_log, direct_timings, disabled_log, disabled_timings;
    struct DirectTrace {
        int previous = lemo_query_trace_exchange(1);
        ~DirectTrace() { lemo_query_trace_exchange(previous); }
    };
    struct TraceCapture {
        std::streambuf *previous_log, *previous_timing;
        TraceCapture(std::ostream &log, std::ostream &timing) {
            drain_logging();
            previous_log = std::clog.rdbuf(log.rdbuf());
            previous_timing = std::cerr.rdbuf(timing.rdbuf());
        }
        ~TraceCapture() {
            drain_logging();
            std::clog.rdbuf(previous_log);
            std::cerr.rdbuf(previous_timing);
        }
    };
    const auto file=directory.path/"prepared-source.parquet";
    d::DuckDB db;d::Connection oracle(db);
    auto written=oracle.Query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,1::BIGINT),(1,2),(1,2),(2,NULL))t(key,value)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    check(!written->HasError(),"prepared AQE source creation failed");
    const auto fixed=discover_parquet_table({file,file,file});
    const auto source="read_parquet(["+sql_string(file.string())+","+sql_string(file.string())+","+sql_string(file.string())+"])";
    // Default, AQE off, coalescing off, final-stage optimization off, running cancellation.
    for(int mode:{0,1,2,3,4}) {
        // Only the caller has the request parent. The private planning thread
        // must not depend on a process-wide trace setting.
        std::optional<TraceCapture> capture;
        std::optional<RpcTraceContext> trace;
        std::optional<DirectTrace> direct;
        if (mode == 0) {
            capture.emplace(planning_log, timings);
            trace.emplace(parent);
        } else if (mode == 2) {
            capture.emplace(disabled_log, disabled_timings);
            trace.emplace(std::string{});
        } else if (mode == 3) {
            // A direct caller can enable tracing without an inbound RPC.
            capture.emplace(direct_log, direct_timings);
            direct.emplace();
            check(current_rpc_trace_parent().empty(), "direct trace fixture unexpectedly has an RPC parent");
        }
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        NativeReadPlanningApplication app(runtime,context);
        auto query=test::scan_query_fixture("orders",fixed);
        auto &block=query.native_blocks.front();const auto key=test::query_column(query,1,"key");
        block.aggregation=true;block.groups={key};block.aggregates={{"count_star",{LogicalTypeId::BigInt},{}}};
        test::query_outputs(query,{{"key",key},{"rows",test::aggregate_reference({LogicalTypeId::BigInt},1,false)}});
        block.order={{key,true,true}};
        NativePlanningOptions options;
        options.source_small_file_packing=false;
        const auto preparation=native_preparation_detail::prepare_standard_read(4,options,mode!=1,mode!=2,false);
        auto conf=preparation.conf;
        check(conf->num_shuffle_partitions()==4 && conf->default_num_shuffle_partitions()==4,
            "initial and AQE requirements must share the frozen query partition budget");
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.parallelismFirst","false");
        if (mode == 3) conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations","false");
        PreparedJobs jobs(directory.path/("prepared-"+std::to_string(mode)),workers);
        const auto compiled=app.compile(query,{{"orders",fixed}},conf,preparation.configure,
            preparation.identity,preparation.session,[]{},{},&jobs);
        if (mode == 0 || mode == 4) {
            const auto &result_stage = single_sort_result(compiled.query, jobs);
            check(jobs.prefix_calls == 1 && jobs.hash_map_widths == std::vector<size_t>{3},
                "complete Hash read must retain its three maps and avoid Range preparation");
            for (const auto &stage : compiled.query.stages)
                jobs.check_group_coverage(compiled.query, stage);
            if (mode == 4) {
                (void)jobs.result(compiled.query, result_stage.tasks.front().id);
                continue;
            }
        }
        const auto result=jobs.result(compiled.query);
        const auto actual=values(oracle,"SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")");
        const auto expected=values(oracle,"SELECT key,count(*) FROM "+source+" GROUP BY key ORDER BY key DESC NULLS FIRST");
        if(actual!=expected) {
            std::cerr<<"prepared AQE result mode="<<mode<<'\n';
            for(const auto &rows:{actual,expected}) {
                for(const auto &row:rows) { for(const auto &value:row)std::cerr<<value<<' ';std::cerr<<'\n'; }
                std::cerr<<"---\n";
            }
        }
        check(actual==expected,
            "prepared AQE changed grouped NULLs, duplicate-file multiplicity or global ordering");
        if (mode != 0) check(!jobs.sample_widths.empty() && jobs.sample_widths.front()==(mode==3?1U:4U),
            "Range sampled an uncoalesced child or changed the disabled-optimization domain");
        check((jobs.prefix_calls>0)==(mode!=1),"AQE disabled path acquired source preparation actions");
        if(mode==0 || mode==3)check(jobs.proof_checks==3,"coalesced grouping fixture did not exercise its malformed-domain controls");
    }
    const auto has_record = [&](const std::string &text, const std::string &field) {
        std::istringstream stream(text);
        for (std::string line; std::getline(stream, line);)
            if (line.find(field) != line.npos && line.find("\"trace_parent\":\"" + parent + "\"") != line.npos)
                return true;
        return false;
    };
    check(has_record(planning_log.str(), "\"event\":\"planning_heap_shutdown\""),
        "private planning heap lost the request parent at shutdown");
    const std::string description = "\"event\":\"computation_description_timing\"";
    check(disabled_log.str().find(description) == std::string::npos,
        "disabled query trace emitted computation description timings");
    check(has_record(planning_log.str(), description), "computation description lost the request parent");
    std::istringstream records(planning_log.str());
    for (std::string line; std::getline(records, line);) {
        if (line.find(description) == std::string::npos) continue;
        const auto number = [&](const std::string &name) {
            const auto key = "\"" + name + "\":";
            const auto pos = line.find(key);
            check(pos != line.npos, "missing computation description timing field");
            return std::stoull(line.substr(pos + key.size()));
        };
        uint64_t elapsed = 0;
        for (const auto *field : {"column_facts_ns", "boundary_ns", "layout_ns", "input_columns_ns",
                "provenance_ns", "output_columns_ns", "node_ns", "validation_ns", "partitions_ns",
                "selection_ns", "encoding_ns", "special_ns"})
            elapsed += number(field);
        check(number("completed") == 1 && number("regions_started") > 0 && elapsed == number("duration_ns"),
            "computation description trace must cover every interval exactly once");
    }
    check(has_record(timings.str(), "\"phase\":\"result.advance_final_plan\""),
        "final AQE owner turn lost the request parent");
    check(direct_timings.str().find("\"phase\":\"result.advance_final_plan\"") != std::string::npos,
        "direct caller without an RPC parent lost the final AQE owner timing");
}
class PreparedSingleInput final : public c::Rule<c::LogicalPlan> {
    using GCArgs=std::tuple<cppgc::Member<const c::LogicalPlan>>;
    friend struct c::NodeFactory<PreparedSingleInput>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::LogicalPlan::Ptr plan) { return {access.member(plan)}; }
public:
    PreparedSingleInput(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        : Rule(access,"test.PreparedSingleInput"),fields_(std::move(args)) {}
    Ptr apply(const Ptr &plan) const override {
        if(used_)return plan;
        used_=true;
        auto result=make<c::EliminateSubqueryAliases>()->apply(e::CurrentAccess::get().local(fields_.get<0>()));
        // This fixture enters after the normal scan-preparation batch. Apply
        // that same Session-owned batch to its injected fixed relations.
        const auto session=e::QueryExecutionSession::active_session();
        const auto optimizer=session?cast<e::SparkOptimizer>(session->optimizer()):Borrow<e::SparkOptimizer>{};
        check(bool(optimizer),"Single fixture requires its actual Spark optimizer");
        for(const auto &rule:optimizer->early_scan_push_down_rules())result=rule->apply(result);
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor);fields_.Trace(visitor); }
private:
    c::PlanningFields<cppgc::Member<const c::LogicalPlan>> fields_;
    mutable bool used_=false;
};
using SentFiles = std::map<std::string, uint64_t>;
SentFiles sent_files(const std::vector<Endpoint> &workers) {
    SentFiles files;
    for (const auto &worker : workers) files.emplace(worker.str(), NetworkClient(worker, 3000).stats().files_sent);
    return files;
}

void check_local_transfers(const PlanStage &producer, const PlanStage &result,
        const std::vector<RemoteAttempt> &attempts,
        const SentFiles &before, const SentFiles &after, bool local, bool borrow) {
    // These two stages run on dedicated Workers without retries. Each map has
    // one nonempty block per bucket, and each Result task returns one file.
    // Preparation and Result share the SqlExecutionDomain's scheduler history.
    check(attempts.size() == producer.tasks.size() + result.tasks.size(), "unexpected Local Read attempt count");
    const auto placement = [&](const PlanStage &stage) {
        std::map<uint32_t, std::pair<std::string, std::string>> owners;
        for (const auto &attempt : attempts) {
            if (attempt.identity.stage_id != stage.id) continue;
            check(attempt.state == "selected" && !attempt.incarnation.empty(),
                "unexpected attempt in Local Read transfer sample");
            check(owners.emplace(attempt.identity.task_id,
                std::make_pair(attempt.worker.str(), attempt.incarnation)).second, "repeated task placement");
        }
        check(owners.size() == stage.tasks.size(), "missing Local Read task placement");
        return owners;
    };
    const auto sources = placement(producer);
    const auto targets = placement(result);
    auto expected = before;
    std::set<std::pair<uint32_t, uint32_t>> cells;
    size_t remote = 0, same = 0;
    for (const auto &task : result.tasks) {
        const auto &target = targets.at(task.id);
        ++expected.at(target.first); // LocalFile delivery to the coordinator.
        const auto &input = task.inputs.front();
        const auto &range = *input.shuffle;
        for (auto index = range.map_begin; index < range.map_end; ++index) {
            const auto id = producer.tasks.at(index).id;
            const auto &source = sources.at(id);
            for (auto bucket = input.producer->partition; bucket < range.bucket_end; ++bucket) {
                check(bucket < 4 && cells.emplace(id, bucket).second, "duplicate or foreign Local Read block");
                if (source == target) ++same;
                else ++remote;
                if (source != target || !borrow) ++expected.at(source.first);
            }
        }
    }
    check(cells.size() == producer.tasks.size() * 4, "Local Read omitted a block");
    uint64_t sent = 0;
    for (const auto &[worker, start] : before) sent += after.at(worker) - start;
    std::cout << "LOCAL_READ maps=" << producer.tasks.size() << " local=" << local << " borrow=" << borrow
              << " tasks=" << result.tasks.size() << " same=" << same << " remote=" << remote
              << " sent=" << sent << " result_files=" << result.tasks.size() << '\n';
    check(after == expected, "Worker transfer count disagrees with selected placements and local borrowing");
}

void prepared_round_robin_local_read(const Directory &directory, bool scalar_only = false, bool borrow = true) {
    const auto first_root = directory.path / "local-read-worker-a";
    const auto second_root = directory.path / "local-read-worker-b";
    test::FileBackedShuffleFixture file_outputs(borrow);
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",first_root);
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",second_root);
    file_outputs.restore();
    first.start();
    second.start();
    const std::vector<Endpoint> workers{first.endpoint(),second.endpoint()};
    const std::vector<std::pair<fs::path,std::string>> locations{
        {first_root,first.incarnation()}, {second_root,second.incarnation()}};
    const auto file = directory.path / "local-read-source.parquet";
    d::DuckDB database;
    d::Connection oracle(database);
    const auto written = oracle.Query("COPY (SELECT * FROM (VALUES (NULL::BIGINT),(1),(1),(2)) t(value)) TO " +
        sql_string(file.string()) + " (FORMAT PARQUET)");
    check(!written->HasError(), "Local Shuffle Read fixture source creation failed");
    enum class Scenario { Ordinary, Local, Loss, Cancel, Rebalance, KeyedRebalance, FilteredRebalance, ScalarReuse, ScalarNoReuse, HashScalarReuse, HashScalarNoReuse, HashScalarTooManyRows, HashWriter };
    for (const auto &[maps,scenario] : std::vector<std::pair<int,Scenario>>{
            {3,Scenario::Ordinary},{5,Scenario::Ordinary},
            {3,Scenario::Local},{5,Scenario::Local},
            {3,Scenario::Loss},{5,Scenario::Loss},{5,Scenario::Cancel},
            {3,Scenario::Rebalance},{3,Scenario::KeyedRebalance},{3,Scenario::FilteredRebalance},
            {3,Scenario::ScalarReuse},{3,Scenario::ScalarNoReuse},{3,Scenario::HashScalarReuse},
            {3,Scenario::HashScalarNoReuse},{3,Scenario::HashScalarTooManyRows},{3,Scenario::HashWriter}}) {
        const bool keyed = scenario == Scenario::KeyedRebalance;
        const bool filtered = scenario == Scenario::FilteredRebalance;
        const bool scalar_too_many_rows = scenario == Scenario::HashScalarTooManyRows;
        const bool hash_scalar = scenario == Scenario::HashScalarReuse || scenario == Scenario::HashScalarNoReuse ||
            scalar_too_many_rows;
        const bool reuse_scalar = scenario == Scenario::ScalarReuse || scenario == Scenario::HashScalarReuse ||
            scalar_too_many_rows;
        const bool scalar = hash_scalar || reuse_scalar || scenario == Scenario::ScalarNoReuse;
        if (scalar_only && !scalar) continue;
        const bool measure = scenario == Scenario::Ordinary || scenario == Scenario::Local;
        if (!borrow && !measure) continue;
        const bool writer = scenario == Scenario::HashWriter;
        const bool split = keyed || filtered || (scalar && !hash_scalar) || writer || scenario == Scenario::Rebalance;
        const bool local = !split && !hash_scalar && scenario != Scenario::Ordinary;
        const auto fixed = discover_parquet_table(std::vector<fs::path>(size_t(maps),file));
        auto runtime = NativePlanningRuntime::create_native_safe();
        auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto host = std::make_shared<e::PlanningHeapHost>();
        NativeReadPlanningRoots roots;
        host->invoke([&](e::PlanningOwnerAccess &access) {
            auto thread = util::ThreadContext::bind_root();
            auto connection = NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
            const auto split = NativeFixedSplitProvider::make(access,std::tuple<>{},
                +[](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain) {
                    return p::fixed_source_domain_partitions(domain);
                });
            const auto provider = make_native_fixed_read_builder(access,{{"local_input",fixed}},split);
            const auto input = build_catalyst_query(connection,test::scan_query_fixture("local_input",fixed),provider);
            c::LogicalPlan::Ptr repartition = keyed || filtered ?
                c::LogicalPlan::Ptr(make<c::RebalancePartitions>(
                    keyed ? c::LogicalPlan::Expressions{input->output()[0]} : c::LogicalPlan::Expressions{}, input,
                    std::optional<int32_t>{},std::optional<int64_t>{1},c::PartitionExpressionOptions{4})) :
                c::LogicalPlan::Ptr(make<c::RepartitionByExpression>(
                    hash_scalar ? c::LogicalPlan::Expressions{input->output()[0]} : c::LogicalPlan::Expressions{}, input,
                    hash_scalar ? std::optional<int32_t>{4} : std::nullopt,
                    std::optional<int64_t>{},c::PartitionExpressionOptions{4}));
            if (filtered) repartition=make<c::Filter>(make<c::IsNotNull>(input->output()[0]),repartition);
            if (writer) {
                repartition=make<c::Filter>(make<c::IsNotNull>(input->output()[0]),repartition);
                repartition=make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{input->output()[0]},
                    repartition,std::optional<int32_t>{4},std::optional<int64_t>{},c::PartitionExpressionOptions{4});
            }
            if (scalar) {
                c::Project::ProjectList columns{input->output()[0]};
                for (const auto *name : {"first_value","second_value"})
                    columns.push_back(make<c::Alias>(make<c::ScalarSubquery>(make<c::Range>(7,scalar_too_many_rows?10:8,1,1)),name));
                repartition=make<c::Project>(std::move(columns),repartition);
            }
            auto experimental = make<sql::ExperimentalMethods>();
            lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {make<PreparedSingleInput>(repartition)});
            roots.catalog = access.export_root(make_bound_native_read_catalog(access));
            roots.hints = access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));
            roots.experimental = access.export_root(experimental);
            roots.diagnostics = access.export_root(make_native_read_log_diagnostics(access));
        });
        NativeReadPlanningApplication app(runtime,context,host,std::move(roots));
        auto conf = sql::internal::SQLConf::create_native_safe();
        configure(conf);
        conf->set_conf_string("spark.sql.adaptive.enabled","true");
        conf->set_conf_string("spark.sql.shuffle.partitions","4");
        conf->set_conf_string("spark.sql.adaptive.coalescePartitions.enabled","false");
        conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations","true");
        conf->set_conf_string("spark.sql.adaptive.localShuffleReader.enabled",local?"true":"false");
        conf->set_conf_string("spark.sql.adaptive.optimizeSkewsInRebalancePartitions.enabled",split?"true":"false");
        if (scalar) conf->set_conf_string("spark.sql.execution.reuseSubquery",reuse_scalar?"true":"false");
        // Each map emits one row per reducer. All nonempty Parquet blocks
        // exceed one byte, so the source rule keeps each mapper separate.
        conf->set_conf_string("spark.sql.adaptive.advisoryPartitionSizeInBytes",keyed || filtered?"64MB":"1");
        const auto configuration = [](e::PlanningOwnerAccess &) {
            NativeReadPlanningConfiguration value;
            value.source_preparation_aqe = true;
            value.session.preparations.optimize_out_repartition = false;
            return value;
        };
        PreparedJobs jobs(directory.path/("local-read-"+std::to_string(maps)+"-"+std::to_string(int(scenario))),workers,false);
        const auto compile = [&] {
            return app.compile(test::resource_query_fixture(),{},conf,configuration,
                {p::PlanId(native_physical::compilation_identity()),0},p::SessionId(native_physical::compilation_identity()),[]{},{},&jobs);
        };
        if (scalar_too_many_rows) {
            bool cardinality_error=false;
            try { (void)compile(); }
            catch (const ClusterQueryError &error) { cardinality_error=error.sqlstate=="21000"; }
            check(cardinality_error && jobs.prefix_calls==1 && jobs.subquery_calls==1,
                "reused Hash scalar must report SQLSTATE 21000 after a single preparation and before Result");
            continue;
        }
        const auto compiled = compile();
        if (scalar) check(jobs.subquery_calls==(reuse_scalar?1U:2U),
            "source AQE scalar reuse must publish one shared result only when enabled");
        if (writer) {
            const auto &plan=compiled.query;
            const auto upstream=std::find_if(plan.stages.begin(),plan.stages.end(),[](const auto &stage) {
                return stage.exchanges.size()==1 && stage.exchanges.front().kind==ExchangeKind::RoundRobin;
            });
            const auto downstream=std::find_if(plan.stages.begin(),plan.stages.end(),[](const auto &stage) {
                return stage.exchanges.size()==1 && stage.exchanges.front().kind==ExchangeKind::Hash;
            });
            check(jobs.prefix_calls==2 && upstream!=plan.stages.end() && downstream!=plan.stages.end() &&
                upstream->tasks.size()==size_t(maps) && downstream->tasks.size()==4*size_t(maps) &&
                jobs.hash_map_widths==std::vector<size_t>{4*size_t(maps)},
                "fresh Hash writer did not use the selected Rebalance partition domain");
            for (const auto &task : downstream->tasks)
                check(task.input_ports.size()==1 && task.input_ports.front().kind==PartitionReadKind::MapRange &&
                    task.inputs.size()==1 && task.inputs.front().producer && task.inputs.front().shuffle &&
                    task.inputs.front().producer->stage_id==upstream->id,
                    "fresh Hash writer lost the original mapper rectangle");
            auto invalid=static_cast<const ExecutionPlan &>(plan);
            auto &broken=invalid.stages.at(size_t(downstream-plan.stages.begin()));
            --broken.tasks.front().inputs.front().shuffle->bucket_end;
            bool rejected=false;
            try { (void)validate_plan(invalid); } catch (const std::invalid_argument &) { rejected=true; }
            check(rejected,"fresh Hash writer accepted an incomplete input rectangle");
            const auto delivered=jobs.result(plan);
            const auto actual="SELECT value FROM read_parquet("+sql_string(delivered.artifact.string())+") AS result(value)";
            const auto expected="SELECT value FROM read_parquet("+sql_string(file.string())+") CROSS JOIN range("+
                std::to_string(maps)+") WHERE value IS NOT NULL";
            const auto compared=oracle.Query("("+actual+" EXCEPT ALL "+expected+") UNION ALL ("+
                expected+" EXCEPT ALL "+actual+")");
            if (compared->HasError()) compared->ThrowError();
            check(compared->RowCount()==0,"fresh Hash writer changed the filtered result bag");
            continue;
        }
        check(jobs.prefix_calls == 1, "RoundRobin did not publish an actual Exchange preparation");
        const auto &plan = compiled.query;
        const auto result = std::find_if(plan.stages.begin(), plan.stages.end(),
            [&](const auto &stage) { return stage.id == plan.result_stage; });
        const auto producer = std::find_if(plan.stages.begin(), plan.stages.end(),
            [&](const auto &stage) { return stage.id != plan.result_stage; });
        check(result != plan.stages.end() && producer != plan.stages.end() && producer->tasks.size() == size_t(maps) &&
            producer->exchanges.size() == 1 &&
            producer->exchanges.front().kind == (keyed || hash_scalar ? ExchangeKind::Hash : ExchangeKind::RoundRobin),
            "Rebalance changed its original producer");
        const size_t expected_tasks = split ? 4 * size_t(maps) : local && maps < 4 ? size_t(maps) : 4U;
        check(keyed ? result->tasks.size() > 4 : result->tasks.size() == expected_tasks,
            "Rebalance or Local Read changed selected spec cardinality");
        size_t partial_reducers = 0;
        for (const auto &task : result->tasks) {
            check(task.inputs.size() == 1 && task.input_ports.size() == 1 && task.inputs.front().shuffle &&
                task.inputs.front().producer &&
                task.input_ports.front().kind == (local || split ? PartitionReadKind::MapRange : PartitionReadKind::Shuffle),
                "Local Read did not lower the selected mapper read kind");
            const auto &range = *task.inputs.front().shuffle;
            check(task.inputs.front().producer->task_id == producer->tasks.at(range.map_begin).id,
                "Local Read treated a mapper slot as a Task ID");
            if (local) check(task.inputs.front().producer->partition == 0 && range.bucket_end == 4 &&
                (maps < 4 ? range.map_end == range.map_begin + 1 : range.map_end > range.map_begin),
                "Local Read did not preserve full-reducer mapper coverage");
            if (split) {
                check(range.bucket_end == task.inputs.front().producer->partition + 1,
                    "Rebalance did not split within its original reducer bucket");
                if (range.map_begin || range.map_end != uint32_t(maps)) ++partial_reducers;
            }
        }
        if (split) check(partial_reducers != 0,"Rebalance did not use any partial reducer");
        if (local || split) {
            auto invalid = static_cast<const ExecutionPlan &>(plan);
            auto broken = std::find_if(invalid.stages.begin(), invalid.stages.end(),
                [&](const auto &stage) { return stage.id == invalid.result_stage; });
            --broken->tasks.front().inputs.front().shuffle->bucket_end;
            bool rejected = false;
            try { (void)validate_plan(invalid); } catch (const std::invalid_argument &) { rejected = true; }
            check(rejected, "Local Read accepted a missing mapper/reducer cell");
        }
        const auto &consumer = result->tasks.front();
        std::optional<TaskIdentity> lost;
        if (scenario == Scenario::Loss) {
            check(jobs.round_robin_output && jobs.round_robin_output->statistics.stage_id == producer->id,
                "Local Read loss fixture did not retain the selected RoundRobin source");
            const auto &read = *consumer.inputs.front().shuffle;
            const auto &ref = *consumer.inputs.front().producer;
            // Use the last mapper consumed by this Result partition. For a
            // coalesced mapper read this intentionally differs from its anchor.
            const auto map_id = producer->tasks.at(read.map_end - 1).id;
            for (const auto &manifest : jobs.round_robin_output->blocks.producers) {
                if (manifest->identity.task_id != map_id) continue;
                for (const auto &file : manifest->outputs) {
                    if (file.port != ref.port || !file.rows || !file.bytes ||
                            file.partition < ref.partition || file.partition >= read.bucket_end) continue;
                    for (const auto &[root,incarnation] : locations) {
                        const auto path = root / "tmp" / ("session-" + incarnation) / "tasks" /
                            remote_task_key(manifest->identity) / "output" / output_file_name(file.port,file.partition);
                        if (!fs::is_regular_file(path)) continue;
                        check(!lost && fs::remove(path), "could not remove one exact selected mapper block");
                        lost = manifest->identity;
                        break;
                    }
                    if (lost) break;
                }
                if (lost) break;
            }
            check(lost.has_value(), "Local Read recovery fixture removed no consumed block");
        }
        if (scenario == Scenario::Cancel) {
            (void)jobs.result(plan,consumer.id);
            continue;
        }
        const auto before = measure ? sent_files(workers) : SentFiles{};
        const auto delivered = jobs.result(plan);
        if (measure) check_local_transfers(*producer, *result, jobs.result_attempts(),
            before, sent_files(workers), local, borrow);
        if (lost) {
            size_t replacements = 0;
            bool fetch_failed = false, consumer_retried = false;
            for (const auto &attempt : jobs.result_attempts()) {
                if (attempt.identity.stage_id == producer->id && attempt.identity.attempt_id > 0 &&
                        attempt.state == "selected") {
                    check(attempt.identity.task_id == lost->task_id &&
                        attempt.identity.attempt_id > lost->attempt_id,
                        "Local Read recomputed an unrelated mapper");
                    ++replacements;
                }
                if (attempt.identity.stage_id == result->id && attempt.identity.task_id == consumer.id) {
                    fetch_failed |= attempt.state == "fetch_failed" && attempt.failure &&
                        attempt.failure->category == TaskFailureCategory::Fetch;
                    consumer_retried |= attempt.state == "selected" && attempt.identity.attempt_id > 0;
                }
            }
            check(fetch_failed && replacements == 1 && consumer_retried,
                "Local Read did not recover its exact mapper and retry the same Result partition");
        }
        const auto columns = scalar ? "value, first_value, second_value" : "value";
        const auto expected_columns = scalar ? "value, 7::BIGINT, 7::BIGINT" : "value";
        const auto actual = std::string("SELECT ")+columns+" FROM read_parquet(" +
            sql_string(delivered.artifact.string()) + ") AS result(" + columns + ")";
        const auto expect = std::string("SELECT ")+expected_columns+" FROM read_parquet(" + sql_string(file.string()) + ") CROSS JOIN range(" +
            std::to_string(maps) + ")" + (filtered ? " WHERE value IS NOT NULL" : "");
        const auto compared = oracle.Query("(" + actual + " EXCEPT ALL " + expect + ") UNION ALL (" +
            expect + " EXCEPT ALL " + actual + ")");
        if (compared->HasError()) compared->ThrowError();
        check(compared->RowCount() == 0, "Local Read changed the result multiset including NULL and duplicate values");
    }
}

void prepared_single_exchange(const Directory &directory,const std::vector<Endpoint> &workers,unsigned single_mode=0,bool source_preparation=true) {
    const bool reused_hash=single_mode==10;
    const bool reused_single=single_mode==8 || reused_hash;
    const bool broadcast_join=single_mode!=0 && !reused_single;
    const bool cartesian=(single_mode&4U)!=0;
    for(unsigned empty_mode:{0U,1U,2U,3U})for(bool aqe:{false,true})for (bool final_shuffle : {true, false}) {
        if (!final_shuffle && (broadcast_join || !aqe || !source_preparation)) continue;
        if (!broadcast_join && empty_mode>=2) continue;
        const bool empty=empty_mode&1U,empty_build=empty_mode&2U;
        const auto root=directory.path/("prepared-single-"+std::to_string(single_mode)+"-"+std::to_string(empty_mode)+"-"+std::to_string(aqe)+(final_shuffle?"":"-final-off")+(reused_hash?"-source-"+std::to_string(source_preparation):""));
        fs::create_directories(root);
        std::cerr<<"prepared_single_case mode="<<single_mode<<" empty="<<empty_mode<<" aqe="<<aqe<<'\n';
        const auto left_file=root/"left.parquet",right_file=root/"right.parquet";
        d::DuckDB db;d::Connection oracle(db);
        const auto written_left=oracle.Query("COPY (SELECT range AS value FROM range("+std::string(empty?"0":"13")+
            ")"+std::string(reused_single && !empty?" UNION ALL SELECT NULL::BIGINT":"")+") TO "+sql_string(left_file.string())+" (FORMAT PARQUET)");
        const auto written_right=oracle.Query("COPY (SELECT range AS value FROM range("+std::string(broadcast_join?(empty_build?"0,0":"0,7"):"13,20")+")) TO "+
            sql_string(right_file.string())+" (FORMAT PARQUET)");
        check(!written_left->HasError() && !written_right->HasError(),"Single fixture Parquet creation failed");
        const auto left=discover_parquet_table({left_file,left_file,left_file});
        const auto right=discover_parquet_table({right_file});
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto host=std::make_shared<e::PlanningHeapHost>();NativeReadPlanningRoots roots;
        host->invoke([&](e::PlanningOwnerAccess &access) {
            auto thread=util::ThreadContext::bind_root();
            auto connection=NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
            auto split=NativeFixedSplitProvider::make(access,std::tuple<>{},
                +[](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain) {
                    return p::fixed_source_domain_partitions(domain);
                });
            const auto left_builder=make_native_fixed_read_builder(access,{{"left",left}},split,reused_single);
            const auto input=build_catalyst_query(connection,test::scan_query_fixture("left",left),left_builder);
            const c::LogicalPlan::Ptr single=reused_hash?c::LogicalPlan::Ptr(make<c::Aggregate>(
                c::LogicalPlan::Expressions{input->output()[0]},c::Aggregate::AggregateList{input->output()[0]},input)):
                c::LogicalPlan::Ptr(make<c::Repartition>(1,true,input));
            c::LogicalPlan::Ptr other=build_catalyst_query(connection,test::scan_query_fixture("right",right),
                make_native_fixed_read_builder(access,{{"right",right}}));
            c::LogicalPlan::Ptr combined;
            if (reused_single) {
                // The ordinary case shares a real Single writer with fresh
                // ExprIds. Nested DISTINCT checks refusal of incompatible reuse.
                other=build_catalyst_query(connection,test::scan_query_fixture("left",left),left_builder);
                check(input->output()[0]->expr_id()!=other->output()[0]->expr_id(),
                    "shared Batch must retain independently bound output identities");
                other=reused_hash?c::LogicalPlan::Ptr(make<c::Aggregate>(
                    c::LogicalPlan::Expressions{other->output()[0]},c::Aggregate::AggregateList{other->output()[0]},other)):
                    c::LogicalPlan::Ptr(make<c::Repartition>(1,true,other));
                CatalystExpressionCompiler ordering(*connection.get(),c::AttributeSeq(other->output()));
                const auto key=ordering.bind_order(make<c::SortOrder>(other->output()[0],
                    c::SortDirection::ascending(),c::NullOrdering::nulls_first()));
                other=make<c::Sort>(c::SortOrder::Ordering{key},false,other);
            }
            if (broadcast_join) {
                const c::LogicalPlan::Ptr stream=(single_mode&1U)?single:input;
                if (single_mode&2U) other=make<c::Repartition>(1,true,other);
                c::AttributeSeq scope(c::LogicalPlan::Attributes{stream->output()[0],other->output()[0]});
                CatalystExpressionCompiler join_compiler(*connection.get(),scope);
                const auto condition=join_compiler.bind_equality(make<c::EqualTo>(stream->output()[0],other->output()[0]));
                const auto join=make<c::Join>(stream,other,make<c::Inner>(),condition,c::JoinHint{{},c::HintInfo{cartesian?c::SHUFFLE_REPLICATE_NL:c::BROADCAST}});
                combined=make<c::Project>(c::Project::ProjectList{stream->output()[0]},join);
            } else combined=make<c::Union>(c::LogicalPlan::Children{single,other});
            // Preserve a real grouped-aggregate suffix, as in Q2. A bare
            // Shuffle-to-Range recipe is a separate, unsupported input family.
            // Explicit four-bucket input keeps Range/source preparation reachable
            // even when the Broadcast stream itself is SinglePartition.
            if (broadcast_join) combined=make<c::RepartitionByExpression>(
                c::LogicalPlan::Expressions{combined->output()[0]},combined,std::optional<int32_t>(4));
            const auto hashed=make<c::Aggregate>(c::LogicalPlan::Expressions{combined->output()[0]},
                c::Aggregate::AggregateList{combined->output()[0]},combined);
            CatalystExpressionCompiler compiler(*connection.get(),c::AttributeSeq(combined->output()));
            const auto order=compiler.bind_order(make<c::SortOrder>(combined->output()[0],
                c::SortDirection::descending(),c::NullOrdering::nulls_first()));
            const auto logical=make<c::Sort>(c::SortOrder::Ordering{order},true,hashed);
            check(logical->resolved(),"Single/Union/Hash/Range fixture must be resolved");
            auto experimental=make<sql::ExperimentalMethods>();
            lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {make<PreparedSingleInput>(logical)});
            roots.catalog=access.export_root(make_bound_native_read_catalog(access));
            roots.hints=access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));
            roots.experimental=access.export_root(experimental);
            roots.diagnostics=access.export_root(make_native_read_log_diagnostics(access));
        });
        NativeReadPlanningApplication app(runtime,context,host,std::move(roots));
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        conf->set_conf_string("spark.sql.adaptive.enabled",aqe?"true":"false");
        if (!final_shuffle) conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations", "false");
        conf->set_conf_string("spark.sql.shuffle.partitions","4");
        conf->set_conf_string("spark.sql.optimizer.excludedRules",conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("")+
            ",org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation,org.apache.spark.sql.catalyst.optimizer.PropagateEmptyRelation");
        conf->set_conf_string("spark.sql.adaptive.optimizer.excludedRules",
            "org.apache.spark.sql.execution.adaptive.AQEPropagateEmptyRelation");
        const auto configuration=[reused_single,source_preparation](e::PlanningOwnerAccess &) {
            NativeReadPlanningConfiguration value;value.source_preparation_aqe=source_preparation;
            value.session.preparations.requirements.num_shuffle_partitions=4;
            value.session.preparations.requirements.default_num_shuffle_partitions=4;
            value.session.preparations.optimize_out_repartition=false;
            value.session.preparations.exchange_reuse=reused_single;
            return value;
        };
        PreparedJobs jobs(root,workers,false);
        const auto compiled=app.compile(test::resource_query_fixture(),{},conf,configuration,
            {p::PlanId(native_physical::compilation_identity()),0},p::SessionId(native_physical::compilation_identity()),[]{},{},&jobs);
        const auto result=jobs.result(compiled.query);
        const auto left_source="read_parquet(["+sql_string(left_file.string())+","+sql_string(left_file.string())+","+
            sql_string(left_file.string())+"])";
        const auto expected=reused_single?"SELECT DISTINCT value FROM "+left_source+" ORDER BY value DESC NULLS FIRST":broadcast_join?
            "SELECT DISTINCT l.value FROM "+left_source+" l JOIN read_parquet("+sql_string(right_file.string())+
                ") r ON l.value=r.value ORDER BY l.value DESC NULLS FIRST":
            "SELECT DISTINCT value FROM read_parquet(["+sql_string(left_file.string())+","+
                sql_string(left_file.string())+","+sql_string(left_file.string())+","+sql_string(right_file.string())+
                "]) ORDER BY value DESC NULLS FIRST";
        const auto expected_rows=values(oracle,expected);
        check(values(oracle,"SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")")==expected_rows,
            "Single preparation changed empty/nonempty Union/Broadcast rows or global ordering");
        if(broadcast_join && !expected_rows.empty())check((jobs.pair_reads>0)==cartesian,
            "fixture must execute its selected Broadcast or Cartesian input recipe");
        check((jobs.gather_calls>0)==(aqe && !reused_hash),"Single preparation must follow the AQE switch");
        if (reused_hash) {
            check((jobs.prefix_calls>0)==(source_preparation && aqe),
                "nested DISTINCT must continue preparation when enabled");
            if(source_preparation && aqe)check(std::count(jobs.hash_map_widths.begin(),jobs.hash_map_widths.end(),3U)==2,
                "renamed local-key producers must retain two independently certified Hash writers");
        }
        if (reused_single && !reused_hash && aqe) check(jobs.gather_calls==1,
            "fresh-output Single occurrences must share one actual prepared writer");
        // CoalesceShufflePartitions excludes REPARTITION_BY_NUM: explicit
        // four-bucket Hash stays four; the ordinary Union fixture may coalesce.
        const auto expected_width=!broadcast_join && aqe && source_preparation?1U:4U;
        if (expected_width == 1 && final_shuffle && !(reused_single && expected_rows.empty())) {
            single_sort_result(compiled.query, jobs);
            continue;
        }
        // Runtime empty-Join propagation may eliminate the complete Range
        // subtree after preparation. Only an independently verified empty
        // result may omit sampling; any retained sampler keeps its exact domain.
        const bool empty_pruned=(broadcast_join || reused_single) && aqe && expected_rows.empty() && jobs.sample_widths.empty();
        if (!empty_pruned && (jobs.sample_widths.empty() || jobs.sample_widths.front()!=expected_width)) {
            std::string widths;
            for (const auto width:jobs.sample_widths) widths+=std::to_string(width)+",";
            throw std::runtime_error("Single/Broadcast/Union sampling domain: mode="+std::to_string(single_mode)+
                " empty_mode="+std::to_string(empty_mode)+" aqe="+std::to_string(aqe)+" expected="+
                std::to_string(expected_width)+" actual=["+widths+"] gathers="+std::to_string(jobs.gather_calls));
        }
    }
}
enum class GroupedBuild { Plain, Grouped, Loss, DuplicateReceipt, Cancel };
void grouped_broadcast_stream(bool final_shuffle, bool build_left, GroupedBuild mode = GroupedBuild::Plain) {
    const bool group_build = mode != GroupedBuild::Plain;
    Directory directory;
    std::optional<test::FileBackedShuffleFixture> files;
    if (mode == GroupedBuild::Loss) files.emplace();
    WorkerServer first({"127.0.0.1", 0}, "127.0.0.1", directory.path / "worker-a");
    WorkerServer second({"127.0.0.1", 0}, "127.0.0.1", directory.path / "worker-b");
    if (files) files->restore();
    first.start();
    second.start();
    const std::vector<Endpoint> workers{first.endpoint(), second.endpoint()};
    d::DuckDB database;
    d::Connection oracle(database);
    const auto stream_file = directory.path / "stream.parquet";
    const auto build_file = directory.path / "build.parquet";
    ASSERT_FALSE(oracle.Query("COPY (SELECT * FROM (VALUES (NULL::BIGINT),(1),(2),(2),(3)) t(value)) TO " +
        sql_string(stream_file.string()) + " (FORMAT PARQUET)")->HasError());
    ASSERT_FALSE(oracle.Query("COPY (SELECT * FROM (VALUES (NULL::BIGINT),(2),(1),(2),(4)) t(value)) TO " +
        sql_string(build_file.string()) + " (FORMAT PARQUET)")->HasError());
    const auto stream = discover_parquet_table({stream_file, stream_file, stream_file});
    const auto build = group_build ? discover_parquet_table({build_file, build_file, build_file}) :
        discover_parquet_table({build_file});
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    auto host = std::make_shared<e::PlanningHeapHost>();
    NativeReadPlanningRoots roots;
    host->invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = util::ThreadContext::bind_root();
        auto connection = NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
        auto split = NativeFixedSplitProvider::make(access, std::tuple<>{},
            +[](e::PlanningOwnerAccess &, const std::tuple<> &, p::SourcePartitionDomain domain) {
                return p::fixed_source_domain_partitions(domain);
            });
        const auto input = build_catalyst_query(connection, test::scan_query_fixture("stream", stream),
            make_native_fixed_read_builder(access, {{"stream", stream}}, split));
        const auto key = input->output()[0];
        const auto grouped = make<c::Aggregate>(c::LogicalPlan::Expressions{key}, c::Aggregate::AggregateList{key}, input);
        c::LogicalPlan::Ptr other = build_catalyst_query(connection, test::scan_query_fixture("build", build),
            make_native_fixed_read_builder(access, {{"build", build}}, split));
        if (group_build) {
            const auto build_key = other->output()[0];
            other = make<c::Aggregate>(c::LogicalPlan::Expressions{build_key}, c::Aggregate::AggregateList{build_key}, other);
        }
        CatalystExpressionCompiler compiler(*connection.get(), c::AttributeSeq(c::LogicalPlan::Attributes{key, other->output()[0]}));
        auto condition = compiler.bind_equality(make<c::EqualTo>(key, other->output()[0]));
        const auto hint = c::HintInfo{c::BROADCAST};
        const auto join = build_left ?
            make<c::Join>(other, grouped, make<c::Inner>(), condition, c::JoinHint{hint, {}}) :
            make<c::Join>(grouped, other, make<c::Inner>(), condition, c::JoinHint{{}, hint});
        const auto project = make<c::Project>(c::Project::ProjectList{key}, join);
        const auto order = compiler.bind_order(make<c::SortOrder>(key,
            c::SortDirection::descending(), c::NullOrdering::nulls_first()));
        const auto logical = make<c::Sort>(c::SortOrder::Ordering{order}, true, project);
        auto experimental = make<sql::ExperimentalMethods>();
        lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {make<PreparedSingleInput>(logical)});
        roots.catalog = access.export_root(make_bound_native_read_catalog(access));
        roots.hints = access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));
        roots.experimental = access.export_root(experimental);
        roots.diagnostics = access.export_root(make_native_read_log_diagnostics(access));
    });
    NativeReadPlanningApplication app(runtime, context, host, std::move(roots));
    auto conf = sql::internal::SQLConf::create_native_safe();
    configure(conf);
    conf->set_conf_string("spark.sql.adaptive.enabled", "true");
    conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations", final_shuffle ? "true" : "false");
    conf->set_conf_string("spark.sql.shuffle.partitions", "4");
    auto configure_query = [](e::PlanningOwnerAccess &) {
        NativeReadPlanningConfiguration value;
        value.source_preparation_aqe = true;
        value.session.preparations.requirements.num_shuffle_partitions = 4;
        value.session.preparations.requirements.default_num_shuffle_partitions = 4;
        return value;
    };
    PreparedJobs jobs(directory.path, workers, false);
    const auto check_cancelled = [&] {
        if (mode == GroupedBuild::Cancel && !jobs.batch_outputs.empty()) throw Cancelled();
    };
    auto compile = [&] {
        return app.compile(test::resource_query_fixture(), {}, conf, configure_query,
            {p::PlanId(native_physical::compilation_identity()), 0}, p::SessionId(native_physical::compilation_identity()), check_cancelled, {}, &jobs);
    };
    if (mode == GroupedBuild::Cancel) {
        EXPECT_THROW((void)compile(), Cancelled);
        EXPECT_EQ(jobs.batch_outputs.size(), 2U);
        EXPECT_EQ(jobs.prefix_calls, 1U);
        directory.success = !::testing::Test::HasFailure();
        return;
    }
    if (mode == GroupedBuild::DuplicateReceipt) {
        jobs.duplicate_receipt = true;
        try {
            (void)compile();
            FAIL() << "duplicate receipt admitted";
        } catch (const ClusterQueryError &error) {
            EXPECT_EQ(error.sqlstate, "0A000");
            EXPECT_STREQ(error.what(), "prepared completion differs from its actual native action");
        }
        EXPECT_EQ(jobs.batch_outputs.size(), 2U);
        EXPECT_EQ(jobs.prefix_calls, 1U);
        directory.success = !::testing::Test::HasFailure();
        return;
    }
    const auto compiled = compile();
    std::optional<TaskIdentity> lost;
    if (group_build) {
        ASSERT_EQ(jobs.batch_outputs.size(), 2U);
        EXPECT_NE(jobs.batch_outputs.front()->statistics.stage_id, jobs.batch_outputs.back()->statistics.stage_id);
        for (const auto &output : jobs.batch_outputs) EXPECT_EQ(output->blocks.producers.size(), 3U);
    } else {
        // The independent stream Shuffle and build Broadcast enter the same
        // scheduler. Match the selected producer domains in either receipt order.
        ASSERT_EQ(jobs.batch_outputs.size(), 2U);
        std::set<size_t> widths;
        for (const auto &output : jobs.batch_outputs) {
            widths.insert(output->blocks.producers.size());
            for (const auto &producer : output->blocks.producers)
                EXPECT_EQ(jobs.prefix_tasks.count({output->statistics.stage_id, producer->identity.task_id}), 1U);
        }
        EXPECT_EQ(widths, (std::set<size_t>{1, 3}));
        // With the final optimization off, the shared scheduler also records
        // the Range sample and its subsequent writer in the prefix history.
        EXPECT_EQ(jobs.prefix_tasks.size(), final_shuffle ? 4U : 6U);
    }
    if (mode == GroupedBuild::Loss) {
        const auto &stages = compiled.query.stages;
        const auto result = std::find_if(stages.begin(), stages.end(),
            [&](const auto &stage) { return stage.id == compiled.query.result_stage; });
        ASSERT_NE(result, stages.end());
        ASSERT_EQ(result->tasks.size(), 1U);
        const std::vector<std::pair<fs::path, std::string>> locations{
            {directory.path / "worker-a", first.incarnation()}, {directory.path / "worker-b", second.incarnation()}};
        for (const auto &input : result->tasks.front().inputs) {
            if (!input.producer || !input.shuffle) continue;
            for (const auto &output : jobs.batch_outputs) {
                if (output->statistics.stage_id != input.producer->stage_id) continue;
                for (const auto &manifest : output->blocks.producers) for (const auto &file : manifest->outputs) {
                    if (lost || !file.rows || !file.bytes || file.port != input.producer->port) continue;
                    for (const auto &[root, incarnation] : locations) {
                        const auto block = root / "tmp" / ("session-" + incarnation) / "tasks" / remote_task_key(manifest->identity) /
                            "output" / output_file_name(file.port, file.partition);
                        if (!fs::is_regular_file(block)) continue;
                        ASSERT_TRUE(fs::remove(block));
                        lost = manifest->identity;
                        break;
                    }
                }
            }
        }
        ASSERT_TRUE(lost);
    }
    const auto result = jobs.result(compiled.query);
    // Grouping removes input duplicates. Both matches for 2 survive only on an ungrouped build.
    using Rows = std::vector<std::vector<std::string>>;
    const auto expected = group_build ? Rows{{"2"}, {"1"}} : Rows{{"2"}, {"2"}, {"1"}};
    EXPECT_EQ(values(oracle, "SELECT * FROM read_parquet(" + sql_string(result.artifact.string()) + ")"), expected);
    const std::vector<size_t> widths(group_build ? 2 : 1, 3);
    EXPECT_EQ(jobs.hash_map_widths, widths);
    if (final_shuffle) {
        single_sort_result(compiled.query, jobs);
        EXPECT_EQ(jobs.prefix_calls, group_build ? 2U : 1U);
        if (lost) {
            size_t failures = 0, retries = 0, repairs = 0;
            for (const auto &attempt : jobs.result_attempts()) {
                if (attempt.identity.stage_id == compiled.query.result_stage) {
                    if (attempt.state == "fetch_failed" && attempt.failure &&
                            attempt.failure->category == TaskFailureCategory::Fetch) ++failures;
                    if (attempt.identity.attempt_id && attempt.state == "selected") ++retries;
                } else if (attempt.identity.attempt_id && attempt.state == "selected") {
                    EXPECT_EQ(attempt.identity.stage_id, lost->stage_id);
                    EXPECT_EQ(attempt.identity.task_id, lost->task_id);
                    ++repairs;
                }
            }
            EXPECT_EQ(failures, 1U);
            EXPECT_EQ(retries, 1U);
            EXPECT_EQ(repairs, 1U);
            directory.success = !::testing::Test::HasFailure();
            return;
        }
        if (group_build) {
            // Two three-map Hash stages and their one-task broadcast are already selected.
            EXPECT_EQ(jobs.prefix_tasks.size(), 7U);
            // The scheduler retains the whole SQL history, including preparation Jobs.
            auto remaining = jobs.prefix_tasks;
            ASSERT_TRUE(remaining.emplace(compiled.query.result_stage, 0U).second);
            for (const auto &attempt : jobs.result_attempts()) {
                EXPECT_EQ(attempt.state, "selected");
                EXPECT_EQ(attempt.identity.attempt_id, 0U);
                EXPECT_EQ(remaining.erase({attempt.identity.stage_id, attempt.identity.task_id}), 1U);
            }
            EXPECT_TRUE(remaining.empty());
        }
    } else {
        EXPECT_EQ(jobs.sample_widths, std::vector<size_t>{1});
    }
    directory.success = !::testing::Test::HasFailure();
}
TEST(GroupedSort, MaterializedBuildRight) { grouped_broadcast_stream(true, false); }
TEST(GroupedSort, MaterializedBuildLeft) { grouped_broadcast_stream(true, true); }
TEST(GroupedSort, MaterializedBuildFinalOptimizationOff) { grouped_broadcast_stream(false, false); }
TEST(GroupedSort, ReuseGroupedBuildAcrossJobs) { grouped_broadcast_stream(true, false, GroupedBuild::Grouped); }
TEST(GroupedSort, PreparedHashBatchLoss) { grouped_broadcast_stream(true, false, GroupedBuild::Loss); }
TEST(GroupedSort, PreparedHashBatchCancelBeforeDelivery) { grouped_broadcast_stream(true, false, GroupedBuild::Cancel); }
TEST(GroupedSort, PreparedHashBatchDuplicateReceipt) { grouped_broadcast_stream(true, false, GroupedBuild::DuplicateReceipt); }
enum class OrdinarySortCases { Regular, Focused, MiddleLimit };
util::CallSite sort_fixture_call_site() {
    return {"native_range sort exchanges fixture", __FILE__};
}
void ordinary_sort_exchange(const Directory &directory,const std::vector<Endpoint> &workers,
        OrdinarySortCases cases = OrdinarySortCases::Regular) {
    size_t serial=0;
    // Range same-direction requires no Exchange; opposite-direction must sample
    // and reshuffle. Empty Range has zero maps and one actual reducer.
    constexpr int limit = 12, offset = 13;
    for(bool local:{false,true})for(bool descending:{false,true})for(int mode:{0,1,2,3,4}) {
        if(!local && mode==3)continue;
        const bool middle_limit = mode == 4;
        if (middle_limit != (cases == OrdinarySortCases::MiddleLimit)) continue;
        if (middle_limit && (local || !descending)) continue;
        if (cases == OrdinarySortCases::Focused && !local && mode != 0) continue;
        const auto root = directory.path /
            (middle_limit ? "middle-global-limit" : "ordinary-sort-" + std::to_string(serial++));
        fs::create_directories(root);
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe((cases == OrdinarySortCases::Regular ? &sort_fixture_call_site
            : LEMO_TEST_SEMANTIC_CALL_SITE()),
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
                const int end = mode == 1 ? 0 : middle_limit ? 64 : 13;
                logical=make<c::Range>(0,end,1,6);
                oracle_sql="SELECT range FROM range("+std::to_string(end)+")";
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
            if (middle_limit) {
                const auto integer = [](int32_t value) { return make<c::Literal>(d::Value::INTEGER(value)); };
                logical = make<c::LocalLimit>(integer(limit + offset), logical);
                logical = make<c::Offset>(integer(offset), logical);
                logical = make<c::GlobalLimit>(integer(limit), logical);
                // Keep the slice below ReturnAnswer so SpecialLimits cannot
                // use the terminal CollectLimit fallback.
                const auto predicate = compiler.bind_comparison(
                    make<c::GreaterThan>(logical->output()[0], make<c::Literal>(d::Value::BIGINT(0))));
                logical = make<c::Filter>(predicate, logical);
            }
            check(logical->resolved(),"ordinary Sort test extension must provide a resolved plan");
            auto experimental=make<sql::ExperimentalMethods>();lemo::test::ExperimentalMethodsAccess::set_extra_optimizations(experimental, {make<OrdinarySortInput>(logical)});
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
        auto configure_sort=[middle_limit](e::PlanningOwnerAccess &) {
            NativeReadPlanningConfiguration result;auto &options=result.session;
            options.planner.leaf_node_default_parallelism=6;
            if (middle_limit) options.planner.top_k_sort_fallback_threshold = 0;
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
        if (middle_limit) {
            const auto &stages = compiled.query.stages;
            check(stages.size() == 3 && stages.front().exchanges.size() == 1 &&
                stages.front().exchanges[0].kind == ExchangeKind::Range && stages.front().exchanges[0].buckets > 1 &&
                stages[1].tasks.size() == stages.front().exchanges[0].buckets &&
                stages[1].exchanges.size() == 1 && stages[1].exchanges[0].kind == ExchangeKind::Gather &&
                stages.back().tasks.size() == 1 && jobs.calls == 1,
                "middle GlobalLimit must consume multiple Range reducers through a Single Gather");
        } else {
            check(compiled.query.stages.size()==size_t(exchange?2:1),"ordinary Sort acquired or lost a real Shuffle boundary");
        }
        if(exchange && !middle_limit) {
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
        } else if (!exchange) check(jobs.calls==0,"already ordered Range distribution must skip sampling");
        test::RegisteredCoordinator coordinator(root/"result",workers);
        auto result=coordinator.execute_result(compiled.query,QueryResultDelivery::LocalFile);
        d::DuckDB oracle_database;
        d::Connection oracle(oracle_database);
        oracle_sql+=" ORDER BY 1 "+std::string(descending?"DESC":"ASC")+(local?" NULLS LAST":" NULLS FIRST");
        if(local)oracle_sql+=", 2 DESC NULLS FIRST";
        if (middle_limit) {
            oracle_sql = "SELECT * FROM (" + oracle_sql + " LIMIT " + std::to_string(limit) +
                " OFFSET " + std::to_string(offset) + ") AS sliced WHERE range > 0 ORDER BY range";
            check(!result.artifact.empty() &&
                values(oracle, "SELECT * FROM read_parquet(" + sql_string(result.artifact.string()) +
                    ") ORDER BY 1") == values(oracle, oracle_sql),
                "middle GlobalLimit chose the wrong rows across Range reducers with ordering compensation disabled");
            continue;
        }
        auto expected=values(oracle,oracle_sql);
        check(!result.artifact.empty() && values(oracle,"SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")")==expected,
            "global Sort must match the exact independent SQL sequence, including NULL/duplicate peers");
    }
}
// The production NativeQuery ingress builds the permanent LP here; no test
// logical replacement or precomputed sample/boundaries are installed.
enum class Stream { Single, Multiple, Cancel, ExplicitSource };
void fixed_broadcast_sort(bool aqe, bool right, Stream scenario) {
    Directory directory;
    WorkerServer first({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-a");
    WorkerServer second({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-b");
    first.start();
    second.start();
    const std::vector<Endpoint> workers{first.endpoint(), second.endpoint()};
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    NativeReadPlanningApplication app(runtime, context);
    d::DuckDB db;
    d::Connection oracle(db);
    const auto file = directory.path / "ordered-stream.parquet";
    const auto build_file = directory.path / "ordered-build.parquet";
    const auto copy = [&](const fs::path &path, const std::string &rows) {
        auto written = oracle.Query("COPY (SELECT k::BIGINT AS k FROM (VALUES " + rows +
            ") tuples(k)) TO " + sql_string(path.string()) + " (FORMAT PARQUET)");
        if (written->HasError()) written->ThrowError();
    };
    copy(file, "(3),(1),(NULL),(3),(2)");
    copy(build_file, "(1),(3),(3)");
    const LogicalSchema schema{{1,"k",{LogicalTypeId::BigInt},true}};
    const bool multi = scenario == Stream::Multiple;
    const auto root = directory.path / ("ordered-broadcast-" + std::to_string(aqe) +
        "-" + std::to_string(right) + "-" + std::to_string(int(scenario)));
    fs::create_directories(root);
    TableDefinition stream(std::vector<fs::path>(multi ? 2 : 1, file), schema);
    TableDefinition build({build_file}, schema);
    stream.snapshot = SourceSnapshot{"stream",17,"stream-metadata",19};
    build.snapshot = SourceSnapshot{"build",11,"build-metadata",12};
    stream.selected_file_rows = multi ? 10 : 5;
    build.selected_file_rows = 3;
    const TableCatalog tables{{"probe",stream},{"build",build}};
    auto query = test::join_query_fixture(tables, right ? "build" : "probe", right ? "probe" : "build",
        right ? NativeJoinKind::Right : NativeJoinKind::Left);
    const auto key = test::query_column(query, right ? 2 : 1, "k");
    test::query_outputs(query, {{"result", key}});
    query.native_blocks.front().order = {{key, true, true}};
    auto conf = sql::internal::SQLConf::create_native_safe();
    configure(conf);
    conf->set_conf_string("spark.sql.adaptive.enabled", aqe ? "true" : "false");
    conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "1048576");
    conf->set_conf_string("spark.sql.shuffle.partitions", "4");
    const auto configuration = [scenario](e::PlanningOwnerAccess &access) {
        NativeReadPlanningConfiguration result;
        result.source_preparation_aqe = true;
        result.source_coalesced_aqe = scenario == Stream::ExplicitSource;
        result.session.preparations.requirements.num_shuffle_partitions = 4;
        result.session.preparations.requirements.default_num_shuffle_partitions = 4;
        result.split = NativeFixedSplitProvider::make(access, std::tuple<>{},
            +[](e::PlanningOwnerAccess &, const std::tuple<> &, p::SourcePartitionDomain domain) {
                return p::fixed_source_domain_partitions(domain);
            });
        return result;
    };
    PreparedJobs jobs(root, workers, false);
    const auto compiled = app.compile(query, tables, conf, configuration,
        {p::PlanId(native_physical::compilation_identity()),0}, p::SessionId(native_physical::compilation_identity()),
        []{}, {}, &jobs);
    const bool expect_range = multi || scenario == Stream::ExplicitSource;
    check(expect_range ? !jobs.sample_widths.empty() && jobs.sample_widths.front() == (multi ? 2U : 1U) :
        jobs.sample_widths.empty() && jobs.prefix_calls == 0,
        "Range preparation must follow the actual broadcast stream partition count");
    if (scenario == Stream::Cancel) {
        const auto &plan = compiled.query;
        const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(),
            [&](const auto &s) { return s.id == plan.result_stage; });
        check(stage != plan.stages.end() && stage->tasks.size() == 1, "expected one terminal Sort Task");
        (void)jobs.result(plan, stage->tasks.front().id);
        directory.success = true;
        return;
    }
    const auto result = jobs.result(compiled.query);
    const auto path = sql_string(file.string());
    const auto expected = "SELECT s.k FROM read_parquet([" + path + (multi ? "," + path : "") +
        "]) s LEFT JOIN read_parquet(" + sql_string(build_file.string()) +
        ") b ON s.k=b.k ORDER BY s.k DESC NULLS FIRST";
    check(values(oracle, "SELECT * FROM read_parquet(" + sql_string(result.artifact.string()) + ")") ==
        values(oracle, expected), "broadcast sort changed outer rows, NULL order or multiplicity");
    directory.success = true;
}
TEST(BroadcastSort, SingleLeftOuter) { fixed_broadcast_sort(false, false, Stream::Single); }
TEST(BroadcastSort, SingleRightOuter) { fixed_broadcast_sort(false, true, Stream::Single); }
TEST(BroadcastSort, SingleLeftOuterAQE) { fixed_broadcast_sort(true, false, Stream::Single); }
TEST(BroadcastSort, SingleRightOuterAQE) { fixed_broadcast_sort(true, true, Stream::Single); }
TEST(BroadcastSort, MultipleLeftOuter) { fixed_broadcast_sort(false, false, Stream::Multiple); }
TEST(BroadcastSort, MultipleRightOuter) { fixed_broadcast_sort(false, true, Stream::Multiple); }
TEST(BroadcastSort, MultipleLeftOuterAQE) { fixed_broadcast_sort(true, false, Stream::Multiple); }
TEST(BroadcastSort, MultipleRightOuterAQE) { fixed_broadcast_sort(true, true, Stream::Multiple); }
TEST(BroadcastSort, CancelDuringResult) { fixed_broadcast_sort(true, false, Stream::Cancel); }
TEST(BroadcastSort, ExplicitSourceWithAQEDisabled) { fixed_broadcast_sort(false, false, Stream::ExplicitSource); }
enum class SingleJoinCase { Plain, Ordered, Empty, Cancel, ForcedBroadcast, SizeLimit, MultipleBuild, NullSafe, Composite, Widening };
void fixed_inner_join(SingleJoinCase scenario, bool aqe, bool build_left = false) {
    Directory directory;
    WorkerServer first({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-a");
    WorkerServer second({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-b");
    first.start();
    second.start();
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    NativeReadPlanningApplication app(runtime, context);
    d::DuckDB db;
    d::Connection oracle(db);
    const auto data = [&](const std::string &name, const std::string &rows, size_t count, bool multi) {
        const auto path = directory.path / (name + ".parquet");
        const std::string offset = name == "probe" ? "10" : "20";
        const bool narrow = scenario == SingleJoinCase::Widening && name == "lookup";
        const std::string key_type = narrow ? "INTEGER" : "BIGINT";
        auto written = oracle.Query("COPY (SELECT k::" + key_type + " AS k, (CASE WHEN k=1 THEN k ELSE k+" + offset +
            " END)::BIGINT AS v FROM (VALUES " + rows +
            ") tuples(k)) TO " + sql_string(path.string()) + " (FORMAT PARQUET)");
        if (written->HasError()) written->ThrowError();
        TableDefinition table(std::vector<fs::path>(multi ? 2 : 1, path), LogicalSchema{
            {1,"k",{narrow ? LogicalTypeId::Integer : LogicalTypeId::BigInt},true},{2,"v",{LogicalTypeId::BigInt},true}});
        table.snapshot = SourceSnapshot{name,17,name + "-metadata",19};
        table.selected_file_rows = count * table.files.size();
        return table;
    };
    const bool multi = scenario == SingleJoinCase::MultipleBuild;
    const bool forced = scenario == SingleJoinCase::ForcedBroadcast;
    const bool limited = scenario == SingleJoinCase::SizeLimit;
    const bool ordered = scenario == SingleJoinCase::Ordered;
    const auto probe = data("probe", "(3),(NULL),(13),(3),(1),(4),(7),(8),(9)", 9, false);
    const auto build = data("lookup", scenario == SingleJoinCase::Empty ?
        "(10),(NULL),(11),(12)" : "(3),(1),(NULL),(3)", 4, multi);
    const TableCatalog tables{{"probe",probe},{"lookup",build}};
    const bool null_safe = scenario == SingleJoinCase::NullSafe;
    auto query = test::join_query_fixture(tables, build_left ? "lookup" : "probe", build_left ? "probe" : "lookup",
        NativeJoinKind::Inner, null_safe);
    const auto key = test::query_column(query, 1, "k");
    const auto lhs = test::query_column(query, 1, "v"), rhs = test::query_column(query, 2, "v");
    const bool composite = scenario == SingleJoinCase::Composite;
    if (composite) {
        auto &condition = query.native_blocks.front().joins.back().condition;
        condition = boolean_expression(ExpressionKind::And, {condition, comparison_expression("=", lhs, rhs)});
    }
    test::query_outputs(query, {{"k",key},{"lhs",lhs},{"rhs",rhs}});
    if (ordered) query.native_blocks.front().order = {{key,true,true}};
    auto conf = sql::internal::SQLConf::create_native_safe();
    configure(conf);
    conf->set_conf_string("spark.sql.adaptive.enabled", aqe ? "true" : "false");
    conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "1048576");
    if (limited) conf->set_conf_string("spark.sql.maxSinglePartitionBytes", "80");
    const auto configuration = [forced](e::PlanningOwnerAccess &access) {
        NativeReadPlanningConfiguration result;
        result.source_preparation_aqe = true;
        result.source_single_hash_aqe = true;
        if (forced) result.session.planner.join_selection.requested_strategy = e::RequestedJoinStrategy::BroadcastRight;
        result.split = NativeFixedSplitProvider::make(access, std::tuple<>{},
            +[](e::PlanningOwnerAccess &, const std::tuple<> &, p::SourcePartitionDomain domain) {
                return p::fixed_source_domain_partitions(domain);
            });
        return result;
    };
    PreparedJobs jobs(directory.path / "jobs", {first.endpoint(),second.endpoint()}, false);
    const auto compiled = app.compile(query, tables, conf, configuration,
        {p::PlanId(native_physical::compilation_identity()),0}, p::SessionId(native_physical::compilation_identity()),
        []{}, {}, &jobs);
    const auto &plan = compiled.query;
    const bool broadcast = multi || forced || limited || null_safe;
    check(jobs.prefix_calls == 0 && jobs.sample_widths.empty() && plan.stages.size() == 1U + unsigned(broadcast),
        "fixed Inner Join unexpected preparation or stage count");
    const auto final = std::find_if(plan.stages.begin(), plan.stages.end(),
        [&](const auto &stage) { return stage.id == plan.result_stage; });
    check(final != plan.stages.end() && final->tasks.size() == 1, "expected one terminal Join Task");
    if (broadcast) {
        const auto &stage = plan.stages.front().id == plan.result_stage ? plan.stages.back() : plan.stages.front();
        check(stage.tasks.size() == (multi ? 2U : 1U) && std::any_of(stage.exchanges.begin(), stage.exchanges.end(),
            [](const auto &exchange) { return exchange.kind == ExchangeKind::Broadcast; }),
            "fixed Inner Join lost the original broadcast or build partitions");
    }
    if (scenario == SingleJoinCase::Cancel) {
        (void)jobs.result(plan, final->tasks.front().id);
    } else {
        const auto result = jobs.result(plan);
        const auto path = sql_string(build.files.front().string());
        const std::string columns = build_left ? "b.v,p.v" : "p.v,b.v";
        auto expected = values(oracle, "SELECT p.k," + columns + " FROM read_parquet(" +
            sql_string(probe.files.front().string()) +
            ") p JOIN read_parquet([" + path + (multi ? "," + path : "") + "]) b ON p.k" +
            (null_safe ? " IS NOT DISTINCT FROM " : "=") + "b.k" + (composite ? " AND p.v=b.v" : "") +
            (ordered ? " ORDER BY p.k DESC NULLS FIRST" : ""));
        auto actual = values(oracle, "SELECT * FROM read_parquet(" + sql_string(result.artifact.string()) + ")");
        if (!ordered) {
            std::sort(actual.begin(), actual.end());
            std::sort(expected.begin(), expected.end());
        }
        check(actual == expected, "fixed Inner Join changed duplicate, NULL, empty or sorted rows");
    }
    directory.success = true;
}
TEST(SingleJoin, BuildRight) { fixed_inner_join(SingleJoinCase::Plain, false); }
TEST(SingleJoin, BuildLeftAQE) { fixed_inner_join(SingleJoinCase::Plain, true, true); }
TEST(SingleJoin, GlobalOrder) { fixed_inner_join(SingleJoinCase::Ordered, true); }
TEST(SingleJoin, NoMatches) { fixed_inner_join(SingleJoinCase::Empty, false); }
TEST(SingleJoin, NumericWidening) { fixed_inner_join(SingleJoinCase::Widening, false); }
TEST(SingleJoin, CompositeKeys) { fixed_inner_join(SingleJoinCase::Composite, true); }
TEST(SingleJoin, NullSafeKeys) { fixed_inner_join(SingleJoinCase::NullSafe, false); }
TEST(SingleJoin, ForcedBroadcast) { fixed_inner_join(SingleJoinCase::ForcedBroadcast, true); }
TEST(SingleJoin, ProbeExceedsSizeLimit) { fixed_inner_join(SingleJoinCase::SizeLimit, false); }
TEST(SingleJoin, MultipleBuildPartitions) { fixed_inner_join(SingleJoinCase::MultipleBuild, true); }
TEST(SingleJoin, CancelDuringResult) { fixed_inner_join(SingleJoinCase::Cancel, true); }

enum class AggregateInput { Single, Empty, Multiple, Broadcast, MultipleBroadcast, LocalJoin, ExplicitSource, Cancel };
void fixed_global_aggregate(AggregateInput input, bool aqe) {
    Directory directory;
    WorkerServer first({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-a");
    WorkerServer second({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-b");
    first.start();
    second.start();
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    NativeReadPlanningApplication app(runtime, context);
    d::DuckDB db;
    d::Connection oracle(db);
    const auto path = directory.path / "source.parquet";
    const auto file = sql_string(path.string());
    auto written = oracle.Query("COPY (SELECT k::BIGINT AS k FROM (VALUES (3),(1),(NULL),(3)) t(k)) TO " +
        file + " (FORMAT PARQUET)");
    if (written->HasError()) written->ThrowError();

    const bool multi = input == AggregateInput::Multiple || input == AggregateInput::MultipleBroadcast;
    const bool local_join = input == AggregateInput::LocalJoin;
    const bool join = input == AggregateInput::Broadcast || input == AggregateInput::MultipleBroadcast || local_join;
    const bool explicit_source = input == AggregateInput::ExplicitSource;
    const LogicalType bigint{LogicalTypeId::BigInt};
    TableDefinition source(std::vector<fs::path>(multi ? 2 : 1, path), LogicalSchema{{1,"k",bigint,true}});
    source.snapshot = SourceSnapshot{"stream",17,"stream-metadata",19};
    source.selected_file_rows = multi ? 8 : 4;
    TableCatalog tables{{"probe",source}};
    if (join) {
        auto build = source;
        build.files.resize(1);
        build.snapshot = SourceSnapshot{"lookup",21,"lookup-metadata",27};
        build.selected_file_rows = 4;
        tables.emplace("lookup", build);
    }
    auto query = join ? test::join_query_fixture(tables,"probe","lookup") :
        test::scan_query_fixture("probe",source);
    const auto key = test::query_column(query,1,"k");
    auto &block = query.native_blocks.front();
    if (input == AggregateInput::Empty) block.filter = comparison_expression("<",key,integer_expression(0));
    block.aggregation = true;
    block.aggregates = {{"count_star",bigint,{},false,{}},{"max",bigint,{key},false,{}}};
    test::query_outputs(query, {{"n",test::aggregate_reference(bigint,1,false)},
        {"largest",test::aggregate_reference(bigint,2,true)}});
    auto conf = sql::internal::SQLConf::create_native_safe();
    configure(conf);
    conf->set_conf_string("spark.sql.adaptive.enabled", aqe ? "true" : "false");
    const auto configuration = [explicit_source,input](e::PlanningOwnerAccess &access) {
        NativeReadPlanningConfiguration result;
        result.source_preparation_aqe = true;
        result.source_single_hash_aqe = true;
        result.source_coalesced_aqe = explicit_source;
        if (input == AggregateInput::Broadcast)
            result.session.planner.join_selection.requested_strategy = e::RequestedJoinStrategy::BroadcastRight;
        result.split = NativeFixedSplitProvider::make(access, std::tuple<>{},
            +[](e::PlanningOwnerAccess &, const std::tuple<> &, p::SourcePartitionDomain domain) {
                return p::fixed_source_domain_partitions(domain);
            });
        return result;
    };
    PreparedJobs jobs(directory.path / "jobs", {first.endpoint(),second.endpoint()}, false);
    const auto compiled = app.compile(query, tables, conf, configuration,
        {p::PlanId(native_physical::compilation_identity()),0}, p::SessionId(native_physical::compilation_identity()),
        []{}, {}, &jobs);
    const auto &plan = compiled.query;
    const auto final = std::find_if(plan.stages.begin(), plan.stages.end(),
        [&](const auto &stage) { return stage.id == plan.result_stage; });
    check(final != plan.stages.end() && final->tasks.size() == 1, "global aggregate requires a single result");
    const auto expected_stages = 1U + unsigned(join && !local_join) + unsigned(multi || explicit_source);
    check(plan.stages.size() == expected_stages && jobs.prefix_calls == 0,
        "global aggregate changed Gather or broadcast stage count");
    check(std::count_if(plan.stages.begin(), plan.stages.end(), [](const auto &stage) {
        return stage.tasks.size() == 2;
    }) == (multi ? 1 : 0), "global aggregate changed the input partition domain");
    if (input == AggregateInput::Cancel) {
        (void)jobs.result(plan, final->tasks.front().id);
    } else {
        const auto result = jobs.result(plan);
        const auto expected = "SELECT COUNT(*),MAX(s.k) FROM read_parquet([" + file +
            (multi ? "," + file : "") + "]) s" +
            (join ? " JOIN read_parquet(" + file + ") b ON s.k=b.k" : "") +
            (input == AggregateInput::Empty ? " WHERE s.k < 0" : "");
        check(values(oracle, "SELECT * FROM read_parquet(" + sql_string(result.artifact.string()) + ")") ==
            values(oracle, expected), "global Final changed count, duplicate rows, NULLs or empty result");
    }
    directory.success = true;
}
TEST(GlobalAggregate, FixedPartition) { fixed_global_aggregate(AggregateInput::Single, false); }
TEST(GlobalAggregate, FixedPartitionAQE) { fixed_global_aggregate(AggregateInput::Single, true); }
TEST(GlobalAggregate, EmptyAfterFilter) { fixed_global_aggregate(AggregateInput::Empty, true); }
TEST(GlobalAggregate, MultiplePartitions) { fixed_global_aggregate(AggregateInput::Multiple, false); }
TEST(GlobalAggregate, MultiplePartitionsAQE) { fixed_global_aggregate(AggregateInput::Multiple, true); }
TEST(SingleJoin, GlobalAggregate) { fixed_global_aggregate(AggregateInput::LocalJoin, true); }
TEST(GlobalAggregate, BroadcastProbe) { fixed_global_aggregate(AggregateInput::Broadcast, true); }
TEST(GlobalAggregate, MultipleBroadcastPartitions) { fixed_global_aggregate(AggregateInput::MultipleBroadcast, true); }
TEST(GlobalAggregate, ExplicitSource) { fixed_global_aggregate(AggregateInput::ExplicitSource, false); }
TEST(GlobalAggregate, CancelDuringResult) { fixed_global_aggregate(AggregateInput::Cancel, true); }

enum class GroupedProbe {
    SingleJoin, SharedBuild, SeparateBuilds, Empty, Multiple, Disabled, NoHashReuse, NoCoalesce, Loss, Cancel
};
void fixed_grouped_probe(GroupedProbe scenario) {
    Directory directory;
    std::optional<test::FileBackedShuffleFixture> files;
    if (scenario == GroupedProbe::Loss) files.emplace();
    WorkerServer first({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-a");
    WorkerServer second({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-b");
    files.reset();
    first.start();
    second.start();
    NativeReadPlanningApplication app(NativePlanningRuntime::create_native_safe(),
        NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {})));
    d::DuckDB db;
    d::Connection oracle(db);
    const auto path = directory.path / "keys.parquet";
    const auto file = sql_string(path.string());
    auto written = oracle.Query("COPY (SELECT k::BIGINT AS k FROM (VALUES (1),(3),(NULL),(3),(2)) t(k)) TO " +
        file + " (FORMAT PARQUET)");
    if (written->HasError()) written->ThrowError();

    const bool multiple = scenario == GroupedProbe::Multiple;
    const bool nested = scenario != GroupedProbe::SingleJoin;
    const bool reuse = scenario != GroupedProbe::SeparateBuilds;
    const LogicalType bigint{LogicalTypeId::BigInt};
    TableDefinition stream(std::vector<fs::path>(multiple ? 2 : 1, path), LogicalSchema{{1,"k",bigint,true}});
    stream.snapshot = SourceSnapshot{"stream",17,"stream-metadata",19};
    stream.selected_file_rows = multiple ? 10 : 5;
    TableDefinition build({path}, stream.schema);
    build.snapshot = SourceSnapshot{"lookup",21,"lookup-metadata",27};
    build.selected_file_rows = 5;
    const TableCatalog tables{{"probe",stream},{"lookup",build}};
    auto query = test::join_query_fixture(tables, "probe", "lookup");
    auto &block = query.native_blocks.front();
    const auto key = test::query_column(query, 1, "k");
    if (nested) {
        auto alias = query.relational->relations.back();
        alias.id = 3;
        alias.alias = "other";
        query.relational->relations.push_back(alias);
        block.inputs.push_back({3,0,"other",build.schema});
        block.joins.push_back({3,0,0,NativeJoinKind::Inner,{}});
        block.joins.push_back({0,3,4,NativeJoinKind::Inner,
            test::join_key_fixture(key, test::query_column(query, 3, "k"))});
        block.join_root = 5;
    }
    if (scenario == GroupedProbe::Empty)
        block.filter = comparison_expression("<", key, integer_expression(0));
    block.aggregation = true;
    block.groups = {key};
    block.aggregates = {{"count_star",bigint,{},false,{}}};
    test::query_outputs(query, {{"k",key},{"n",test::aggregate_reference(bigint,1,false)}});
    block.order = {{key,true,true}};

    NativePlanningOptions options;
    options.source_small_file_packing = false;
    options.join_strategy = JoinStrategy::BroadcastRight;
    options.reuse_hash_partitioning = scenario != GroupedProbe::NoHashReuse;
    const bool coalesce = scenario != GroupedProbe::NoCoalesce;
    auto prepared = native_preparation_detail::prepare_standard_read(4, options, true, coalesce, reuse);
    if (scenario == GroupedProbe::Disabled)
        prepared.conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations","false");
    std::atomic<bool> removed{false};
    PreparedJobs jobs(directory.path / "jobs", {first.endpoint(),second.endpoint()}, false);
    auto compiled = app.compile(query, tables, prepared.conf, prepared.configure,
        prepared.identity, prepared.session, []{}, {}, &jobs);
    const auto &plan = compiled.query;
    if (multiple || scenario == GroupedProbe::Disabled || !options.reuse_hash_partitioning || !coalesce) {
        check(jobs.hash_map_widths == std::vector<size_t>{multiple ? 2U : 1U},
            "multiple splits or disabled optimization must retain all Partial maps");
    } else {
        check(!jobs.prefix_calls && jobs.sample_widths.empty(), "unexpected grouped Sort preparation");
        size_t broadcasts = 0;
        for (const auto &stage : plan.stages) {
            for (const auto &exchange : stage.exchanges) {
                check(exchange.kind == ExchangeKind::Broadcast, "grouped Sort retained a non-broadcast Exchange");
                ++broadcasts;
            }
        }
        check(broadcasts == (reuse ? 1U : 2U), "changed broadcast build ownership");
        const auto final = std::find_if(plan.stages.begin(), plan.stages.end(),
            [&](const auto &stage) { return stage.id == plan.result_stage; });
        check(final != plan.stages.end() && final->tasks.size() == 1,
            "fixed streamed input must have one complete grouped Sort task");
        if (scenario == GroupedProbe::Cancel) {
            (void)jobs.result(plan, final->tasks.front().id);
            directory.success = true;
            return;
        }
    }
    if (scenario == GroupedProbe::Loss) {
        const auto build_stage = std::find_if(plan.stages.begin(), plan.stages.end(),
            [](const auto &stage) { return !stage.exchanges.empty(); });
        check(build_stage != plan.stages.end() && build_stage->tasks.size() == 1,
            "expected one shared broadcast producer");
        const std::vector<std::pair<fs::path,std::string>> workers{
            {directory.path / "worker-a",first.incarnation()}, {directory.path / "worker-b",second.incarnation()}};
        jobs.before_result_reserve = [&removed, workers, result = plan.result_stage, stage = build_stage->id,
                map = build_stage->tasks.front().id, port = build_stage->exchanges.front().port](const TaskIdentity &task) {
            if (task.stage_id != result || task.attempt_id || removed.load()) return;
            const TaskIdentity producer{task.query_id,stage,map,0};
            for (const auto &[root,incarnation] : workers) {
                const auto block = root / "tmp" / ("session-" + incarnation) / "tasks" / remote_task_key(producer) /
                    "output" / output_file_name(port,0);
                if (!fs::is_regular_file(block)) continue;
                check(fs::file_size(block) && fs::remove(block), "failed to remove shared broadcast payload");
                removed.store(true);
                return;
            }
            throw FixtureFailure("shared broadcast payload missing before loss injection");
        };
    }
    const auto result = jobs.result(plan);
    if (scenario == GroupedProbe::Loss) {
        size_t repairs = 0, retries = 0, failures = 0;
        for (const auto &attempt : jobs.result_attempts()) {
            const bool consumer = attempt.identity.stage_id == plan.result_stage;
            if (consumer && attempt.state == "fetch_failed") ++failures;
            if (attempt.identity.attempt_id && attempt.state == "selected") {
                if (consumer) ++retries;
                else ++repairs;
            }
        }
        check(removed.load() && failures == 1 && repairs == 1 && retries == 1,
            "lost shared build must trigger one producer repair and one Result retry");
    }
    const auto expected = "SELECT s.k,COUNT(*) FROM read_parquet([" + file + (multiple ? "," + file : "") +
        "]) s JOIN read_parquet(" + file + ") b ON s.k=b.k" +
        (nested ? " JOIN read_parquet(" + file + ") c ON s.k=c.k" : "") +
        (scenario == GroupedProbe::Empty ? " WHERE s.k < 0" : "") + " GROUP BY s.k ORDER BY s.k DESC NULLS FIRST";
    check(values(oracle, "SELECT * FROM read_parquet(" + sql_string(result.artifact.string()) + ")") ==
        values(oracle, expected), "grouped Sort changed multiplicity, empty input or order");
    directory.success = true;
}
TEST(GroupedSort, SingleBroadcast) { fixed_grouped_probe(GroupedProbe::SingleJoin); }
TEST(GroupedSort, SharedBroadcast) { fixed_grouped_probe(GroupedProbe::SharedBuild); }
TEST(GroupedSort, ReuseDisabled) { fixed_grouped_probe(GroupedProbe::SeparateBuilds); }
TEST(GroupedSort, EmptyAfterFilter) { fixed_grouped_probe(GroupedProbe::Empty); }
TEST(GroupedSort, MultipleSplits) { fixed_grouped_probe(GroupedProbe::Multiple); }
TEST(GroupedSort, FinalOptimizationDisabled) { fixed_grouped_probe(GroupedProbe::Disabled); }
TEST(GroupedSort, HashReuseDisabled) { fixed_grouped_probe(GroupedProbe::NoHashReuse); }
TEST(GroupedSort, CoalescingDisabled) { fixed_grouped_probe(GroupedProbe::NoCoalesce); }
TEST(GroupedSort, SharedBroadcastLoss) { fixed_grouped_probe(GroupedProbe::Loss); }
TEST(GroupedSort, CancelDuringResult) { fixed_grouped_probe(GroupedProbe::Cancel); }

void fixed_source_sort(const Directory &directory,const std::vector<Endpoint> &workers, bool replay_only = false) {
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe((replay_only ? LEMO_TEST_SEMANTIC_CALL_SITE() : &sort_fixture_call_site),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    NativeReadPlanningApplication app(runtime, context);
    d::DuckDB oracle_database(nullptr);
    d::Connection oracle(oracle_database);
    std::array<std::vector<fs::path>, 12> shared_inputs;
    size_t generated_files = 0;
    std::chrono::steady_clock::duration input_time{};
    const auto inputs_for = [&](int mode) -> const std::vector<fs::path> & {
        auto &inputs = shared_inputs.at(mode);
        if (!inputs.empty()) return inputs;
        const auto start = std::chrono::steady_clock::now();
        const auto input_root = directory.path / ("fixed-sort-input-" + std::to_string(mode));
        fs::create_directories(input_root);
        for(int part=0;part<(mode==8?1:4);++part) {
            const auto path = input_root / (std::to_string(part) + ".parquet");
            inputs.push_back(path);
            const int count=mode==5?(part==0?5001:70):mode==4?0:mode==3?(part==0?4001:1):70;
            const auto sql=mode==1?"SELECT 7::BIGINT k, 3::BIGINT v, -3::BIGINT payload FROM range("+std::to_string(count)+")":
                "SELECT CASE WHEN range%9=0 THEN NULL ELSE range%7 END::BIGINT k, (range+"+std::to_string(part*10000)+")::BIGINT v, -(range+"+std::to_string(part*10000)+")::BIGINT payload FROM range("+std::to_string(count)+")";
            const auto boundary=mode>=9?"SELECT CASE WHEN range=0 THEN "+std::string(mode==10?"'-9223372036854775808'":"'9223372036854775807'")+"::BIGINT ELSE range END k, CASE WHEN range=0 THEN "+(mode==11?"-1":"1")+" ELSE range+"+std::to_string(part*10000)+" END::BIGINT v, range::BIGINT payload FROM range("+std::to_string(count)+")":sql;
            const auto stored=mode==6?"SELECT k AS physical_k,v AS physical_v,payload AS physical_payload FROM ("+sql+") t":boundary;
            auto result=oracle.Query("COPY ("+stored+") TO "+sql_string(path.string())+
                (mode==6?" (FORMAT PARQUET, ROW_GROUP_SIZE 2048, FIELD_IDS {physical_k:1,physical_v:2,physical_payload:3})":" (FORMAT PARQUET, ROW_GROUP_SIZE 2048)"));
            if(result->HasError())result->ThrowError();
        }
        generated_files += inputs.size();
        input_time += std::chrono::steady_clock::now() - start;
        return inputs;
    };
    for(int mode:{0,1,2,3,4,5,6,7,8,9,10,11})for(bool descending:{false,true})for(int projection:{0,1,2,3,4,5})for(int slice:{0,1,2,3,4,5})for(int arithmetic:{0,1,2})for(int predicate:{0,1,2,3}) {
        if (replay_only && ((mode != 0 && mode != 5 && mode != 7) ||
                descending || projection || slice || arithmetic || predicate)) continue;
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
        // Keep each scan directory private while sharing immutable file content.
        std::vector<fs::path> files;
        for (const auto &input : inputs_for(mode)) {
            const auto path = root / input.filename();
            fs::create_hard_link(input, path);
            files.push_back(path);
        }
        if(mode==7)files.push_back(files.front());
        LogicalSchema schema{{1,"k",{LogicalTypeId::BigInt},true},{2,"v",{LogicalTypeId::BigInt},false},{3,"payload",{LogicalTypeId::BigInt},false}};
        TableDefinition fixed(files,schema);
        if (mode == 5) {
            auto discovered = discover_parquet_table(files);
            fixed.file_row_groups = std::move(discovered.file_row_groups);
            fixed.file_statistics = std::move(discovered.file_statistics);
        }
        if (mode == 6) fixed.parquet_read_schema = scalar_storage_schema(schema);
        fixed.snapshot = SourceSnapshot{"fixed-sort",17,"fixed-metadata-17",19};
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
            if (predicate == 3) {
                BoundExpression is_null{ExpressionKind::IsNull, {LogicalTypeId::Boolean}, false};
                is_null.children = {key};
                comparison = boolean_expression(ExpressionKind::Or,
                    {comparison, std::make_shared<const BoundExpression>(std::move(is_null))});
            }
            block.filter=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::And,
                {LogicalTypeId::Boolean},true,0,0,{},{},0,{block.filter,comparison}});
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
        PreparationJobs jobs(root/"preparation",workers);
        const auto configure_source=[mode,limited,topk,upper,slice](e::PlanningOwnerAccess &access) {
            NativeReadPlanningConfiguration result;auto &options=result.session;
            if (limited) options.planner.top_k_sort_fallback_threshold = int32_t(topk ? upper + 1 : slice == 3 ? upper : 0);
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
        // Exercise the real query options on the same ordered slice, with
        // hidden keys and OFFSET. Keep threshold boundary cases independent.
        const bool rule_case = mode == 0 && projection == 1 && (slice == 2 || slice == 4);
        auto compiled = [&] {
            if (rule_case) {
                NativePlanningOptions options;
                options.optimizer.rules[NativeOptimizerRule::DistributedTopN] = topk;
                options.source_small_file_packing = false;
                auto prepared = native_preparation_detail::prepare_standard_read(4, options, false, false, false);
                return app.compile(query, {{"sort_input", fixed}}, prepared.conf, prepared.configure,
                    prepared.identity, prepared.session, [] {}, {}, &jobs);
            }
            return app.compile(query,{{"sort_input",fixed}},conf,configure_source,
            {p::PlanId(native_physical::compilation_identity()),0},p::SessionId(native_physical::compilation_identity()),[]{},{},&jobs);
        }();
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
            if (!(jobs.calls == 0 && compiled.query.stages.size() == 1 && compiled.query.stages.back().tasks.size() == 1))
                throw FixtureFailure("single-source fallback must not invent Range sampling or a Collect Shuffle: jobs=" +
                    std::to_string(jobs.calls) + " stages=" + std::to_string(compiled.query.stages.size()) +
                    " slice=" + std::to_string(slice) + " projection=" + std::to_string(projection));
        } else {
            check(compiled.query.stages.size()==unsigned(slice && mode!=2 && mode!=4?3:2) && (mode==5?jobs.calls>=1:jobs.calls==unsigned(mode==3?2:1)),"fixed-source Sort lost its real sampling/resampling Job or Shuffle");
            if (mode == 3) check(jobs.resamples == 1, "skewed input must exercise one real resampling Job");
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
        const auto execute = [&](const char *name) {
            test::RegisteredCoordinator coordinator(root/name,workers);
            const auto result=coordinator.execute_result(compiled.query,QueryResultDelivery::LocalFile);
            check(!result.artifact.empty() && values(oracle,"SELECT * FROM read_parquet("+sql_string(result.artifact.string())+")"+(ordered?"":" ORDER BY ALL"))==expected,
                "fixed-source global Sort and final projection must preserve exact ordered rows/NULLs/duplicates and hide sort keys");
            return coordinator.query_id();
        };
        const auto first_query = execute("result-0");
        if (replay_only) {
            // The new file matches the scan schema and would add a row to
            // the sorted result if execution reevaluated the directory.
            auto unrelated = oracle.Query("COPY (SELECT -999::BIGINT k, 987654321::BIGINT v, "
                "-987654321::BIGINT payload) TO " + sql_string((root/"later-file.parquet").string()) + " (FORMAT PARQUET)");
            if (unrelated->HasError()) unrelated->ThrowError();
            check(values(oracle, "SELECT count(*) FROM read_parquet(" +
                sql_string((root/"*.parquet").string()) + ") WHERE v = 987654321") ==
                std::vector<std::vector<std::string>>{{"1"}}, "Range replay fixture cannot discover the new input file");
            check(execute("result-1") != first_query, "fixed-source Sort replay reused its execution identity");
        }
    }
    std::cerr << "NATIVE_FIXED_SORT input_files=" << generated_files << " input_ms="
              << std::chrono::duration_cast<std::chrono::milliseconds>(input_time).count() << '\n';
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
    grpc::ServerUnaryReactor *ReadScopeGeneration(grpc::CallbackServerContext *context,
            const wire::ReadScopeOwner *, wire::ReadScopeDirectory *) override {
        return server_.dispatch(context, [] {});
    }
    grpc::ServerUnaryReactor *ClaimReadScopes(grpc::CallbackServerContext *context,
            const wire::ClaimReadScopesRequest *request, wire::ReadScopeDirectory *reply) override {
        return server_.dispatch(context, [request,reply] { reply->set_generation(request->owner().generation()); });
    }
    grpc::ServerUnaryReactor *SaveReadScope(grpc::CallbackServerContext *context,
            const wire::SaveReadScopeRequest *, wire::Empty *) override {
        return server_.dispatch(context, [] {});
    }
    grpc::ServerUnaryReactor *ForgetReadScope(grpc::CallbackServerContext *context,
            const wire::ReadScopeAcknowledgement *, wire::Empty *) override {
        return server_.dispatch(context, [] {});
    }
    grpc::ServerUnaryReactor *BeginReadTransaction(grpc::CallbackServerContext *context,
            const wire::MetadataBeginReadTransactionRequest *request,wire::MetadataRead *reply) override {
        return server_.dispatch(context,[&,request,reply] {
            check(request->revision()==17 && request->expected_table_id()=="fixed-read" && request->snapshot_only(),
                "preparation must acquire the exact fixed version, never latest or another identity");
            ++begins;*reply->mutable_table()=request->table();reply->set_transaction_id(request->transaction_id());
            reply->set_table_id("fixed-read");reply->set_revision(wrong_version?18:17);reply->set_snapshot(19);
            reply->set_metadata("fixed-metadata-17");
            *reply->add_schema()=protobuf::to_wire(LogicalField{1,"k",{LogicalTypeId::BigInt},true});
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
    DiskCacheGeneration *expected_cache = nullptr;
    DeliveredQueryResult run_job(CompiledQuery job) override {
        check(bool(job.lifecycle),"managed preparation Job must own an independent read lifecycle");
        const auto name="read-preparation-"+std::to_string(++calls);
        job.lifecycle->bind(name);job.lifecycle->execution_started();
        SchedulingWorker worker;worker.endpoint={"127.0.0.1",1};worker.incarnation="fixed-reader";
        job.lifecycle->before_dispatch(worker);
        job.lifecycle->local_drained();
        if(fail) throw FixtureFailure("injected preparation cancellation");
        job.lifecycle->finish(true);return {};
    }
    bool run_cache_fill(CompiledQuery job, DiskCacheGeneration &cache) override {
        check(&cache==expected_cache,"cache preparation did not preserve the caller's generation");
        (void)run_job(std::move(job));
        return true;
    }
};
void fixed_preparation_read_lifecycle(const Directory &directory) {
    const auto root=directory.path/"fixed-read-jobs";ReadMetadata metadata(root/"metadata-rpc");
    std::mutex mutex;std::vector<std::pair<std::string,std::function<void()>>> drains;
    MetadataReadManager manager(metadata.endpoint());
    manager.activate([&](const SchedulingWorker &,const std::string &query,std::function<void()> closed) {
        std::lock_guard<std::mutex> guard(mutex);drains.emplace_back(query,std::move(closed));
    }, "127.0.0.1:9000");
    auto wait=[&](const std::function<bool()> &condition) {
        const auto deadline=std::chrono::steady_clock::now()+std::chrono::seconds(5);
        while(!condition() && std::chrono::steady_clock::now()<deadline)std::this_thread::sleep_for(std::chrono::milliseconds(10));
        check(condition(),"read-scope fixture timed out waiting for recorded lifecycle boundary");
    };
    const auto table=resolve_metadata_table("table");
    const SourceSnapshot fixed{"fixed-read",17,"fixed-metadata-17",19};const LogicalSchema schema{{1,"k",{LogicalTypeId::BigInt},true}};
    auto primary=manager.create();primary->acquire(table,17,fixed.table_id,{},true);primary->bind("read-main");
    ReadLifecycleJobs runner;MetadataReadPlanningJobs jobs(runner,&manager,{{table,fixed,schema}},{});
    auto job=[&] {CompiledQuery result(ExecutionPlan{});result.snapshots={fixed};return result;};
    DiskCacheGeneration cache(1);
    runner.expected_cache = &cache;
    (void)jobs.run_job(job());runner.fail=true;
    bool cancelled=false;try {(void)jobs.run_cache_fill(job(),cache);}catch(const FixtureFailure &){cancelled=true;}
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
void native_disk_cache_reads(const Directory &directory) {
    const auto root = directory.path/"native-cache-read";
    fs::create_directories(root);
    d::DuckDB database(nullptr);
    d::Connection oracle(database);
    const auto file = root/"data.parquet";
    const std::string expected = "SELECT k FROM (VALUES (7::BIGINT),(7),(9)) t(k) ORDER BY k";
    const auto written = oracle.Query("COPY (" + expected + ") TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
    if (written->HasError()) written->ThrowError();
    auto fixed = discover_parquet_table({file});
    fixed.snapshot = SourceSnapshot{"native-cache-fixture",1,"fixture-version-1",100};
    WorkerServer worker({"127.0.0.1",0},"127.0.0.1",root/"worker");
    worker.start();
    ClusterRegistry registry(60000,500,test::polling_worker_inventory);
    test::install_polling_worker_registration(registry,worker);
    struct Jobs final : PlanningJobExecutor {
        ClusterRegistry &registry;
        std::shared_ptr<TaskSchedulerImpl> scheduler = std::make_shared<TaskSchedulerImpl>();
        fs::path directory;
        unsigned fills = 0;
        Jobs(ClusterRegistry &workers, fs::path root) : registry(workers), directory(std::move(root)) {}
        DeliveredQueryResult run_job(CompiledQuery) override {
            throw std::logic_error("cache fixture unexpectedly ran an ordinary preparation Job");
        }
        bool run_cache_fill(CompiledQuery query, DiskCacheGeneration &generation) override {
            test::MetadataCoordinator fill(directory/("fill-"+std::to_string(++fills)),{},
                registry.scheduling(),scheduler);
            check(bool(query.cache_preparation),"cold cache did not compile its exact base RDD");
            auto definition = std::move(query).bind_execution(fill.query_id());
            const bool published = fill.execute_cache_fill(std::move(definition.plan),generation,definition.cache_generations);
            std::cout << "cache fill " << fills << " generation=" << generation.identity()
                      << " published=" << published << '\n';
            return published;
        }
    } jobs(registry,root);
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto host = std::make_shared<e::PlanningHeapHost>();
    NativeReadPlanningRoots roots;
    host->invoke([&](e::PlanningOwnerAccess &access) {
        auto thread = util::ThreadContext::bind_root();
        roots.catalog = access.export_root(make_bound_native_read_catalog(access));
        roots.hints = access.export_root(access.cast<const c::HintErrorHandler>(make<Hints>()));
        roots.experimental = access.export_root(make<sql::ExperimentalMethods>());
        roots.diagnostics = access.export_root(make_native_read_log_diagnostics(access));
    });
    NativeReadPlanningApplication app(runtime,context,host,std::move(roots));
    const auto compile = [&](const TableDefinition &source, bool register_cache, bool force_aqe=false) {
        auto conf = sql::internal::SQLConf::create_native_safe();
        configure(conf);
        conf->set_conf_string("spark.sql.adaptive.enabled","true");
        conf->set_conf_string("spark.sql.adaptive.forceApply",force_aqe?"true":"false");
        const auto query = test::scan_query_fixture("cached_table",source);
        try {
            return app.compile(query,{{"cached_table",source}},conf,[register_cache](e::PlanningOwnerAccess &) {
                NativeReadPlanningConfiguration options;
                options.source_preparation_aqe=true;
                if (register_cache) options.register_disk_cache = "cached_table";
                return options;
            }, {p::PlanId(native_physical::compilation_identity()),0},
                p::SessionId(native_physical::compilation_identity()), [] {}, scalar_storage_schema(source.schema), &jobs).query;
        } catch (const std::exception &error) {
            throw std::runtime_error(std::string("cache compile, metadata=") +
                (source.snapshot ? source.snapshot->metadata_uri : "<none>") +
                ", register=" + (register_cache ? "yes" : "no") +
                ", forced AQE=" + (force_aqe ? "yes" : "no") + ": " + error.what());
        }
    };
    auto cold = compile(fixed,true);
    auto warm = compile(fixed,false);
    if (jobs.fills!=1 || cold.cache_generations.size()!=1 || warm.cache_generations!=cold.cache_generations)
        throw FixtureFailure("recompiled fixed query did not reuse its exact sealed cache generation: fills=" +
            std::to_string(jobs.fills) + " cold_generations=" + std::to_string(cold.cache_generations.size()) +
            " warm_generations=" + std::to_string(warm.cache_generations.size()));
    check(cold.native_job && warm.native_job && !cold.native_job->source_plan_selected &&
        !warm.native_job->source_plan_selected,
        "ordinary cache-only scans must not enter AQE when forceApply is disabled");
    auto changed = fixed;
    changed.snapshot = SourceSnapshot{"native-cache-fixture",2,"fixture-version-2",101};
    check(compile(changed,false).cache_generations.empty() && jobs.fills==1,
        "a different table version reused the previous cache");
    test::MetadataCoordinator reader(root/"read",{},registry.scheduling(),jobs.scheduler);
    const auto result = reader.execute_result(std::move(warm).bind_execution(reader.query_id()),
        QueryResultDelivery::LocalFile);
    check(read(oracle,"SELECT k FROM read_parquet("+sql_string(result.artifact.string())+") ORDER BY k")==read(oracle,expected),
        "cross-query cache changed the fixed query's row bag");

    const auto cache_files=[&] {
        std::set<fs::path> files;
        for (const auto &entry : fs::recursive_directory_iterator(root/"worker"))
            if (entry.path().filename()=="data.parquet" && entry.is_regular_file())
                files.insert(entry.path());
        return files;
    };
    const auto original_files=cache_files();
    auto adaptive_cold=compile(changed,true,true);
    auto adaptive_warm=compile(changed,false,true);
    check(jobs.fills==2 && adaptive_cold.cache_generations.size()==1 &&
        adaptive_warm.cache_generations==adaptive_cold.cache_generations &&
        adaptive_cold.cache_generations!=cold.cache_generations,
        "force-applied cache AQE must fill the new snapshot once and reuse its sealed generation");
    const auto published_files=cache_files();
    std::vector<fs::path> added_files;
    std::set_difference(published_files.begin(),published_files.end(),original_files.begin(),original_files.end(),
        std::back_inserter(added_files));
    check(added_files.size()==1,"cache loss fixture needs one file from the new sealed generation");
    const auto lost_generation=adaptive_cold.cache_generations.front();
    const auto verify_adaptive=[&](CompiledQuery query,const char *name) {
        check(query.native_job && query.native_job->source_plan_selected && query.result_action_factory,
            "force-applied cache AQE must lower an actual prepared Result action");
        test::MetadataCoordinator coordinator(root/name,{},registry.scheduling(),jobs.scheduler);
        auto definition=std::move(query).bind_execution(coordinator.query_id());
        auto factory=std::move(definition.result_action_factory);
        definition.result_action_factory.reset();
        const auto delivered=factory->create()->execute(coordinator,std::move(definition),QueryResultDelivery::LocalFile);
        check(read(oracle,"SELECT k FROM read_parquet("+sql_string(delivered.artifact.string())+") ORDER BY k")==read(oracle,expected),
            "force-applied cache AQE changed the result bag");
    };
    verify_adaptive(std::move(adaptive_cold),"aqe-cold");
    verify_adaptive(std::move(adaptive_warm),"aqe-warm");

    auto loss=compile(changed,false,true);
    check(jobs.fills==2 && loss.cache_generations.size()==1 && loss.cache_generations.front()==lost_generation &&
        fs::remove(added_files.front()),"cache loss fixture must remove a selected warm cache file");
    bool classified=false;
    try { verify_adaptive(std::move(loss),"aqe-cache-loss"); }
    catch (const CachePartitionUnavailable &error) {
        classified=error.dispatched && error.generation==lost_generation->identity() && error.partition==0;
    }
    check(classified && lost_generation->retired() && !lost_generation->statistics() &&
        !cold.cache_generations.front()->retired(),
        "failed cache read must retire only the exact generation");
    auto repaired=compile(changed,false,true);
    check(jobs.fills==3 && repaired.cache_generations.size()==1 &&
        repaired.cache_generations.front()->identity()!=lost_generation->identity(),
        "the same snapshot must fill a new cache generation after a loss");
    const auto replacement_generation=repaired.cache_generations.front();
    verify_adaptive(std::move(repaired),"aqe-cache-refilled");
    auto warm_after_repair=compile(changed,false,true);
    check(jobs.fills==3 && warm_after_repair.cache_generations.size()==1 &&
        warm_after_repair.cache_generations.front()==replacement_generation && lost_generation->retired(),
        "future reads reuse the replacement generation without reviving or refilling the retired one");
    verify_adaptive(std::move(warm_after_repair),"aqe-cache-refilled-warm");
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
void dense_range_hash_output(WorkerServer &worker) {
    const auto built = compile({0,3,1,3});
    const auto &stage = built.execution.query.stages.front();
    const auto &partition = stage.tasks.front();
    RemoteTask request;
    request.spec = StageTaskBase(stage,partition.native_variant).bind(
        partition,{"range-dense-hash",stage.id,partition.id,0},"/network/output");
    const auto key = stage.native_fragment->output_schema.front().id;
    request.spec.output_ports = {{0,OutputLayout::Hash,3,0,key,{key}}};
    check(required_task_protocol(request.spec)==lemo::current_task_protocol && !request.spec.sparse_shuffle,
        "dense Range Hash must use the original Range input Task protocol");
    NetworkClient client(worker.endpoint(),1000);
    client.submit(worker.incarnation(),request);
    const auto deadline = std::chrono::steady_clock::now()+std::chrono::seconds(5);
    for (;;) {
        const auto status = client.status(worker.incarnation(),request.spec.identity);
        if (terminal_task_status(status.state)) {
            check(status.state=="succeeded" && status.result.has_value(),
                ("dense Range Hash Worker task failed: "+status.detail()).c_str());
            const auto &outputs = status.result->outputs;
            check(outputs.size()==3,"dense Range Hash must materialize all three buckets");
            uint64_t rows = 0;
            std::set<uint32_t> buckets;
            for (const auto &output : outputs) {
                check(output.bytes>0 && output.partition<3 && buckets.insert(output.partition).second,
                    "dense Range Hash must publish a real file for each distinct bucket");
                rows += output.rows;
            }
            check(rows==1,"dense Range Hash changed the selected Range partition row count");
            break;
        }
        check(std::chrono::steady_clock::now()<deadline,"dense Range Hash Worker task did not finish");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    const auto close_deadline = std::chrono::steady_clock::now()+std::chrono::seconds(5);
    while (!client.close_query(worker.incarnation(),request.spec.identity.query_id)) {
        check(std::chrono::steady_clock::now()<close_deadline,"dense Range Hash query resources did not close");
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    std::cout<<"PASS Worker Range input with dense Hash output\n";
}
enum class RangeCases { Boundaries, Limits, Ordered, Replay };

std::vector<Input> range_inputs(RangeCases cases) {
    constexpr auto lo=std::numeric_limits<int64_t>::min(),hi=std::numeric_limits<int64_t>::max();
    std::vector<Input> inputs;
    if (cases == RangeCases::Boundaries) {
        for(const auto input:std::vector<Input>{{0,11,3},{5,-8,-4},{-8,-4,2},{-3,-8,-2},{17,18,7},
            {hi-8,hi,3},{lo+8,lo,-3},{lo,hi,hi},{hi,lo,lo}})inputs.push_back(input);
        for(int pipeline:{1,2,3})for(const auto input:std::vector<Input>{{0,10,1,1,false,1,pipeline},
            {0,10,1,3,false,1,pipeline},{0,4,1,6,false,1,pipeline},{5,5,1,3,false,1,pipeline}})inputs.push_back(input);
        for(const auto input:std::vector<Input>{{0,11,3,{},false,3},{0,10,1,3},{0,4,1,6},{1,-2,-2,6},
            {5,5,1,3},{0,5,-1,3},{0,130,1,130},{lo,hi,hi,100},{hi,lo,lo,100}})inputs.push_back(input);
    } else if (cases == RangeCases::Limits) {
        for(int mode:{1,2})for(int pipeline:{1,2,3})for(int slices:{1,3,6})for(int bound:{0,2,20}) {
            Input input{0,4,1,slices,false,1,pipeline};input.limit_mode=mode;input.limit=bound;
            if(mode==2 && bound==2)input.offset=1;
            inputs.push_back(input);
        }
        for(int slices:{1,3,6})for(int pipeline:{1,2,3})for(int bound:{0,2,20,-1}) {
            Input input{0,4,1,slices,false,1,pipeline};input.limit_mode=3;input.limit=bound;input.offset=bound==0?0:1;inputs.push_back(input);
        }
        {Input input{5,5,1,3,false,1,1};input.limit_mode=3;inputs.push_back(input);}
        for(int slices:{1,3})for(int bound:{2,20,-1}) {
            Input input{0,4,1,slices,false,1,3};input.limit_mode=4;input.limit=bound;input.offset=1;inputs.push_back(input);
        }
        for(int slices:{1,6})for(int bound:{-1,2}) {Input input{0,4,1,slices,false,1,1};input.limit_mode=2;input.limit=bound;input.offset=1;inputs.push_back(input);}
        for(int mode:{1,2}) {Input input{5,5,1,3,false,1,1};input.limit_mode=mode;inputs.push_back(input);}
    } else if (cases == RangeCases::Ordered) {
        for(int slices:{1,3,6})for(int pipeline:{1,2,3})for(bool descending:{false,true}) {
            Input input{0,4,1,slices,false,1,pipeline};input.limit_mode=5;input.limit=3;input.offset=1;input.descending=descending;inputs.push_back(input);
        }
        {Input input{5,5,1,3,false,1,1};input.limit_mode=5;inputs.push_back(input);}
        for(int slices:{1,3,6})for(int pipeline:{1,2,3})for(bool descending:{false,true}) {
            Input input{0,4,1,slices,false,1,pipeline};input.limit_mode=7;input.descending=descending;inputs.push_back(input);
        }
        for(int slices:{1,3}) {Input input{0,10,1,slices,false,1,3};input.limit_mode=8;input.descending=true;inputs.push_back(input);}
        for(int slices:{1,3,6})for(int pipeline:{1,2,3}) {
            Input ascending{0,10,1,slices,false,1,pipeline};ascending.limit_mode=9;inputs.push_back(ascending);
            Input descending{5,-7,-2,slices,false,1,pipeline};descending.limit_mode=9;descending.descending=true;inputs.push_back(descending);
        }
        {Input input{5,5,1,3,false,1,1};input.limit_mode=7;input.descending=true;inputs.push_back(input);}
        for(int slices:{1,3})for(bool descending:{false,true}) {
            Input input{0,10,1,slices,false,1,3};input.limit_mode=6;input.limit=4;input.offset=1;input.descending=descending;inputs.push_back(input);
        }
    } else {
        inputs = {{0,10,1,3}, {1,-2,-2,6}, {5,5,1,3}, {0,130,1,130}};
        Input local_zero{0,4,1,6,false,1,1};
        local_zero.limit_mode = 1;
        local_zero.limit = 0;
        inputs.push_back(local_zero);
        Input collect{0,4,1,3,false,1,1};
        collect.limit_mode = 2;
        collect.offset = 1;
        inputs.push_back(collect);
        Input ordered{0,4,1,3,false,1,3};
        ordered.limit_mode = 5;
        ordered.limit = 3;
        ordered.offset = 1;
        ordered.descending = true;
        inputs.push_back(ordered);
    }
    return inputs;
}

void run(const Directory &directory, RangeCases cases,test::SharedWorkerFixture *shared=nullptr) {
    d::DuckDB oracle_database(nullptr);d::Connection oracle(oracle_database);
    const auto inputs = range_inputs(cases);
    // Each scenario keeps its own Runtime and PlanningHeap. Compile independent
    // scenarios within this fixture's four resource slots, and preserve replay order.
    std::vector<std::optional<Built>> compiled(inputs.size());
    const auto compile_lane = [&](size_t lane) {
        for (size_t index = lane; index < inputs.size(); index += 4)
            compiled[index].emplace(compile(inputs[index]));
    };
    auto lane_one = std::async(std::launch::async, compile_lane, 1);
    auto lane_two = std::async(std::launch::async, compile_lane, 2);
    auto lane_three = std::async(std::launch::async, compile_lane, 3);
    compile_lane(0);
    lane_one.get();
    lane_two.get();
    lane_three.get();
    std::vector<Built> plans;
    for (auto &built : compiled) plans.push_back(std::move(*built));
    for(const auto &built:plans)check(built.planning_heap_closed && built.session_connection.expired() && built.runtime.expired() && built.services.expired() && built.rdd.expired(),
        "persisted Range EP retained Session/runtime/services/RDD owner");
    if (cases == RangeCases::Boundaries) {
        constexpr auto lo=std::numeric_limits<int64_t>::min(),hi=std::numeric_limits<int64_t>::max();
        rejects(Phase::ToRDD,"native read Range requires a batch leaf",[&]{(void)compile({0,11,3,1,true});});
        rejects(Phase::ToRDD,"native Range requires its batch leaf and legal partition domain",[&]{(void)compile({0,11,3,0});});
        // The LP cardinality exceeds DuckDB's signed current_idx limit; planning
        // must refuse during actual native compilation, without scheduling a Task.
        rejects(Phase::Lower,"Native Range partition exceeds DuckDB signed ordinal capacity",[&]{(void)compile({lo,hi,1});});
    }
    std::unique_ptr<test::FixtureWorkers> owned_workers;
    if(!shared)owned_workers=std::make_unique<test::FixtureWorkers>(directory.path);
    const auto workers=shared?shared->endpoints():owned_workers->endpoints();
    const size_t executions = cases == RangeCases::Replay ? 2 : 1;
    for (size_t index = 0; index < plans.size(); ++index) {
        std::string first_query_id;
        for (size_t replay = 0; replay < executions; ++replay) {
            const auto &built=plans[index];
            test::RegisteredCoordinator coordinator(directory.path/("run-"+std::to_string(index)+"-"+std::to_string(replay)),
                {workers[0],workers[1]});
            if (cases == RangeCases::Replay) {
                if (replay == 0) first_query_id = coordinator.query_id();
                else check(coordinator.query_id() != first_query_id, "Range replay reused its execution identity");
            }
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
            } else check(actual==expected,"Range Worker values/order differ from independent DuckDB");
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
}
namespace {
void run_shared_range_cases() {
    std::map<std::string,test::SharedWorkerCase> cases;
#define LEMO_IT_SHARED_CASE(family, binary, host_mode, name, selector) \
    if(std::string(#family)=="range")cases.emplace(#name,[](test::SharedWorkerFixture &fixture,const fs::path &root) { \
        const std::string mode(selector); \
        const auto selected=mode.empty()?RangeCases::Boundaries:mode=="--limits"?RangeCases::Limits: \
            mode=="--ordered-limits"?RangeCases::Ordered:RangeCases::Replay; \
        if(!mode.empty() && mode!="--limits" && mode!="--ordered-limits" && mode!="--replay") \
            throw std::invalid_argument("unknown shared Range case"); \
        Directory work(root);run(work,selected,&fixture); \
    });
#include "../../../../tests/support/it_shared_cases.def"
#undef LEMO_IT_SHARED_CASE
    test::serve_shared_worker_cases([](test::SharedWorkerFixture &){},cases);
}
void run_shared_range_preparation_cases() {
    std::map<std::string,test::SharedWorkerCase> cases;
#define LEMO_IT_SHARED_CASE(family, binary, host_mode, name, selector) \
    if(std::string(#family)=="range_preparation")cases.emplace(#name,[](test::SharedWorkerFixture &fixture,const fs::path &root) { \
        Directory work(root);const std::string mode(selector);const auto workers=fixture.endpoints(); \
        if(mode=="--independent-dpp")prepared_independent_dpp(work,workers); \
        else if(mode=="--nested-distinct-fallback") { \
            prepared_single_exchange(work,workers,10,false);prepared_single_exchange(work,workers,10,true); \
        } else if(mode=="--sort-exchanges" || mode=="--sort-replay") { \
            const bool replay=mode=="--sort-replay"; \
            if(!replay)ordinary_sort_exchange(work,workers); \
            fixed_source_sort(work,workers,replay); \
        } else throw std::invalid_argument("unknown shared Range preparation case"); \
    });
#include "../../../../tests/support/it_shared_cases.def"
#undef LEMO_IT_SHARED_CASE
    test::serve_shared_worker_cases([](test::SharedWorkerFixture &){},cases);
}
} // namespace

int main(int argc,char **argv) {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto binding=util::ThreadContext::bind_root();
        if (argc >= 2 && (std::string(argv[1]) == "--broadcast-sort" || std::string(argv[1]) == "--single-join" ||
                std::string(argv[1]) == "--global-aggregate")) {
            lemo::test::initialize_googletest(argc, argv);
            return RUN_ALL_TESTS();
        }
        if(argc==2 && std::string(argv[1])=="--shared-range-cases") {run_shared_range_cases();return 0;}
        if(argc==2 && std::string(argv[1])=="--shared-range-preparation-cases") {run_shared_range_preparation_cases();return 0;}
        Directory directory;
        if(argc==2 && std::string(argv[1])=="--range-shuffle") {
            reused_output_nullability();
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
            WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
            dense_range_hash_output(first);
            ordinary_sort_exchange(directory,{first.endpoint(),second.endpoint()},OrdinarySortCases::MiddleLimit);
            ordinary_sort_exchange(directory,{first.endpoint(),second.endpoint()},OrdinarySortCases::Focused);
            prepared_source_exchange(directory,{first.endpoint(),second.endpoint()});
            prepared_round_robin_local_read(directory);
            const auto loopback = directory.path / "local-read-no-borrow";
            fs::create_directories(loopback);
            prepared_round_robin_local_read(Directory(loopback), false, false);
            prepared_single_exchange(directory,{first.endpoint(),second.endpoint()});
            for(unsigned mode:{1U,2U,3U,5U,6U,7U,8U}) prepared_single_exchange(directory,{first.endpoint(),second.endpoint()},mode);
        } else if(argc==2 && std::string(argv[1])=="--independent-dpp") {
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
            WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
            prepared_independent_dpp(directory,{first.endpoint(),second.endpoint()});
        } else if(argc==2 && std::string(argv[1])=="--scalar-result-action") {
            prepared_round_robin_local_read(directory, true);
        } else if(argc==2 && std::string(argv[1])=="--nested-distinct-fallback") {
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
            WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
            prepared_single_exchange(directory,{first.endpoint(),second.endpoint()},10,false);
            prepared_single_exchange(directory,{first.endpoint(),second.endpoint()},10,true);
        } else if(argc==2 && std::string(argv[1])=="--range-region-contract") {
            detached_range_region_contract();
        } else if(argc==2 && std::string(argv[1])=="--read-lifecycle") {
            fixed_preparation_read_lifecycle(directory);
            std::cout<<"PASS fixed preparation read lifecycle\n";
            native_disk_cache_reads(directory);
        } else if(argc==2 && std::string(argv[1])=="--copied-limit") {
            copied_limit_execution(directory);
        } else if (argc == 2 && std::string(argv[1]) == "--limits") {
            run(directory, RangeCases::Limits);
        } else if (argc == 2 && std::string(argv[1]) == "--ordered-limits") {
            run(directory, RangeCases::Ordered);
        } else if (argc == 2 && std::string(argv[1]) == "--replay") {
            run(directory, RangeCases::Replay);
        } else if (argc == 2 && (std::string(argv[1]) == "--sort-exchanges" ||
                std::string(argv[1]) == "--sort-replay")) {
            const bool replay_only = std::string(argv[1]) == "--sort-replay";
            WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-a");first.start();
            WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"worker-b");second.start();
            if (!replay_only) ordinary_sort_exchange(directory,{first.endpoint(),second.endpoint()});
            fixed_source_sort(directory,{first.endpoint(),second.endpoint()},replay_only);
        } else {
            check(argc==1,"unknown Range execution fixture selection");
            run(directory, RangeCases::Boundaries);
        }
        directory.success=true;
        std::cout<<"Native Range selected fixture passed\n";return 0;
    }catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
