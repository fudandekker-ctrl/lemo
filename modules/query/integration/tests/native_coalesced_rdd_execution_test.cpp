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
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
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
    throw std::runtime_error("expected unsupported/invalid Coalesce boundary to reject");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"lemo-coalesced-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Coalesce fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Coalesce fixture retained: "<<path<<'\n';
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
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Coalesce fixture has no hints"); }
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
    int32_t requested;
    size_t source_files;
    bool project_filter = false, empty = false, row_ranges = false, repeated_file = false;
    Consumer consumer = Consumer::None;
};
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<d::Connection> session_connection;
    std::weak_ptr<NativePlanningRuntime> runtime;
    bool planning_heap_closed = false;
    Case scenario;
    size_t tasks;
    std::vector<fs::path> files;
};
Built compile(const std::vector<fs::path> &files, Case scenario) {
    std::optional<Built> built;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread_context = util::ThreadContext::bind_root();

    auto fixed = discover_parquet_table(files);
    auto runtime = NativePlanningRuntime::create_native_safe();
    auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    auto services = Services::create(runtime, context);
    auto connection_lease = NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
    auto connection = connection_lease.get();
    auto conf = sql::internal::SQLConf::create_native_safe();
    configure(conf);
    if (scenario.consumer == Consumer::Filter || scenario.consumer == Consumer::Chain || scenario.consumer == Consumer::Empty) {
        auto excluded = conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("") +
            ",org.apache.spark.sql.catalyst.optimizer.PushDownPredicates"
            ",org.apache.spark.sql.catalyst.optimizer.PushPredicateThroughNonJoin";
        if (scenario.consumer == Consumer::Chain)
            excluded += ",org.apache.spark.sql.catalyst.optimizer.CollapseProject,org.apache.spark.sql.catalyst.optimizer.ColumnPruning";
        conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
    }
    auto session = NativeReadSession::create(access, connection_lease, make_bound_native_read_catalog(access), make<Hints>(), c::NativeSQLConfLease::acquire(conf),
        make<sql::ExperimentalMethods>(), make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services))), make_native_read_log_diagnostics(access),
        NativeReadCachePolicy::DisabledRegistration, NativeReadSessionOptions{});
    auto splits = make<SplitCounter>();
    using SplitCapture=std::tuple<e::PlanningBorrow<const SplitCounter>,bool>;
    const auto provider = make_native_fixed_read_builder(access,{{"fixed", fixed}}, NativeFixedSplitProvider::make(access,SplitCapture{splits,scenario.row_ranges},[](e::PlanningOwnerAccess &,const SplitCapture &captured,p::SourcePartitionDomain domain) {
        ++std::get<0>(captured)->value;
        if (!std::get<1>(captured)) return p::fixed_source_domain_partitions(domain);
        check(domain.ranges.size() == 1 && !domain.empty, "row-range fixture requires one actual file occurrence");
        check(domain.ranges[0].row_groups.size() == 5, "row-range fixture requires five actual row-group boundaries");
        std::vector<p::PhysicalSourcePartition> result;
        for (uint32_t i = 0; i < 5; ++i)
            result.push_back({101 + i * 7, {{0, domain.ranges[0].row_groups[i].rows}}});
        p::validate_source_domain_partitions(domain, result);
        return result;
    }));
    auto query = test::scan_query_fixture("fixed", fixed);
    test::query_outputs(query, {{"key", test::query_column(query, 1, "key")}, {"value", test::query_column(query, 1, "value")}});
    auto projected = cast<const c::Project>(build_catalyst_query(*connection, query, provider));
    check(bool(projected), "fixed query omitted its original Project");
    c::LogicalPlan::Ptr input = projected->child();
    if (scenario.project_filter || scenario.empty) {
        const auto fields = input->output();
        const c::Expression::Ptr predicate = scenario.empty
            ? c::Expression::Ptr(make<c::And>(make<c::IsNull>(fields[0]), make<c::IsNull>(fields[1])))
            : c::Expression::Ptr(make<c::IsNotNull>(fields[0]));
        input = make<c::Filter>(predicate, input);
        if (scenario.project_filter) input = make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(fields[1], "duplicate"), make<c::Alias>(fields[0], "duplicate")}, input);
    }
    c::LogicalPlan::Ptr logical = make<c::Repartition>(scenario.requested, false, input);
    if (scenario.consumer == Consumer::Aliases) {
        const auto fields = logical->output();
        logical = make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(fields[1], "duplicate"), make<c::Alias>(fields[0], "duplicate")}, logical);
    } else if (scenario.consumer == Consumer::Computed) {
        const auto fields = logical->output();
        logical = make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(make<c::IsNull>(fields[1]), "duplicate"),
            make<c::Alias>(fields[0], "duplicate")}, logical);
    } else if (scenario.consumer == Consumer::Filter || scenario.consumer == Consumer::Empty) {
        const auto fields = logical->output();
        const c::Expression::Ptr predicate = scenario.consumer == Consumer::Empty
            ? c::Expression::Ptr(make<c::And>(make<c::IsNull>(fields[0]), make<c::IsNull>(fields[1])))
            : c::Expression::Ptr(make<c::IsNotNull>(fields[1]));
        logical = make<c::Filter>(predicate, logical);
    } else if (scenario.consumer == Consumer::Chain) {
        const auto fields = logical->output(); // Lower P/F output is value,key.
        logical = make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(fields[1], "first"), make<c::Alias>(fields[0], "second")}, logical);
        logical = make<c::Filter>(make<c::IsNotNull>(logical->output()[1]), logical);
        const auto output = logical->output();
        logical = make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(make<c::IsNull>(output[1]), "duplicate"),
            make<c::Alias>(output[0], "duplicate")}, logical);
    }
    const auto qe = session->execute_plan(logical);
    const auto wrapper = cast<e::SQLPlanningRDD>(qe->to_rdd());
    check(bool(wrapper), "Coalesce omitted actual QueryExecution/SQLExecutionRDD");
    const auto root = cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
    check(bool(root), "Coalesce omitted its actual native RDD root");
    auto owner = root; size_t consumers = 0, projects = 0, filters = 0;
    while (const auto narrow = cast<NativeNarrowPlanningRDD>(owner)) {
        const auto project = cast<const e::ProjectExec>(narrow->region());
        const auto filter = cast<const e::FilterExec>(narrow->region());
        check(bool(project) || bool(filter), "Coalesce consumer escaped actual P/F");
        for (const auto &expression : narrow->region()->expressions())
            check(expression && expression->deterministic(), "Coalesce consumer lost deterministic qualification");
        const auto dependencies = narrow->dependencies();
        const auto dependency = dependencies->size() == 1
            ? std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(dependencies->front()) : nullptr;
        check(dependency && dependency->rdd() == narrow->parent()->native_core() && *narrow->partitions() == *narrow->parent()->partitions(),
            "Coalesce consumer changed its actual one-to-one partition identity");
        ++consumers; projects += bool(project); filters += bool(filter); owner = narrow->parent();
    }
    const auto actual = cast<NativeCoalescedPlanningRDD>(owner);
    check(bool(actual), "default Planner omitted actual CoalescedRDD");
    const bool actual_consumer = scenario.consumer == Consumer::None ? root == actual : consumers > 0;
    if (!actual_consumer) {
        std::cerr << "COALESCE_CONSUMER_PLAN consumer=" << int(scenario.consumer) << " requested=" << scenario.requested
            << " source_files=" << files.size() << " lower_pf=" << scenario.project_filter << " consumers=" << consumers
            << " projects=" << projects << " filters=" << filters << " root=" << root->region()->node_name() << '\n'
            << "excluded=" << conf->get_conf_string("spark.sql.optimizer.excludedRules").value_or("") << '\n'
            << "logical:\n" << logical->tree_string() << "optimized:\n" << qe->optimized_plan()->tree_string()
            << "physical:\n" << qe->executed_plan()->tree_string();
    }
    check(actual_consumer, "default chain eliminated the actual upper P/F consumer");
    if (scenario.consumer == Consumer::Filter || scenario.consumer == Consumer::Empty || scenario.consumer == Consumer::Chain)
        check(filters >= 1, "disabled optional predicate pushdown did not preserve an actual upper Filter");
    if (scenario.consumer == Consumer::Chain) check(projects >= 2 && consumers >= 3,
        "disabled optional Project rules did not retain actual upper P/F chain");
    if (scenario.consumer == Consumer::Filter)
        check(!root->region()->output()[1]->nullable(), "actual upper Filter lost nullable refinement");
    actual->validate();
    const auto physical = cast<const e::CoalesceExec>(actual->region());
    check(physical && physical->num_partitions() == scenario.requested && physical->output_ordering().empty(),
        "Coalesce lost actual requested count or acquired ordering");
    if (scenario.requested == 1)
        check(bool(cast<const c::SinglePartition>(physical->output_partitioning())), "count-one Coalesce must retain SinglePartition");
    else {
        const auto partitioning = cast<const c::UnknownPartitioning>(physical->output_partitioning());
        check(partitioning && partitioning->num_partitions() == scenario.requested,
            "Coalesce PP must retain requested partitioning count rather than actual RDD count");
    }
    const auto parent = actual->parent();
    const auto parent_parts = parent->partitions();
    const size_t original_count = scenario.row_ranges ? 5 : files.size();
    const size_t tasks = std::min(size_t(scenario.requested), original_count);
    check(parent_parts->size() == original_count && actual->partitions()->size() == tasks && splits->value == 1,
        "Coalesce changed/discovered its parent domain or expanded its actual partition count");
    const auto dependencies = actual->dependencies();
    check(dependencies->size() == 1, "Coalesce must own one actual narrow dependency");
    const auto dependency = std::dynamic_pointer_cast<rdd::NarrowDependency<d::DataChunk>>(dependencies->front());
    check(dependency && dependency->rdd() == parent->native_core() &&
        !std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(dependencies->front()) &&
        !std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(dependencies->front()),
        "Coalesce lost its actual many-parent narrow dependency");
    std::vector<int32_t> coverage;
    for (size_t i = 0; i < tasks; ++i) {
        const auto part = std::dynamic_pointer_cast<const NativeCoalescedRDDPartition>(actual->partitions()->at(i));
        check(part && part->index() == int32_t(i), "Coalesce partition lost actual owner/index");
        const size_t begin = i * original_count / tasks, end = (i + 1) * original_count / tasks;
        std::vector<int32_t> expected;
        for (size_t j = begin; j < end; ++j) expected.push_back(int32_t(j));
        check(part->parent_indices() == expected && dependency->get_parents(int32_t(i)) == expected &&
            part->parent_partitions().size() == expected.size(), "Coalesce changed original no-locality grouping");
        for (size_t j = 0; j < expected.size(); ++j)
            check(part->parent_partitions()[j] == parent_parts->at(size_t(expected[j])), "Coalesce replaced actual parent Partition identity");
        coverage.insert(coverage.end(), expected.begin(), expected.end());
    }
    check(coverage.size() == original_count, "Coalesce omitted or duplicated actual parent partitions");
    for (size_t i = 0; i < coverage.size(); ++i) check(coverage[i] == int32_t(i), "Coalesce parent coverage is not exact");
    auto leaf = parent;
    while (const auto narrow = cast<NativeNarrowPlanningRDD>(leaf)) leaf = narrow->parent();
    const auto source = cast<NativeDataSourcePlanningRDD>(leaf);
    check(bool(source), "Coalesce parent escaped its actual Source/PF family");
    const auto coalesce_fields = actual->region()->output(), child_fields = parent->region()->output();
    check(coalesce_fields.size() == 2 && coalesce_fields.size() == child_fields.size(), "Coalesce changed actual output width");
    for (size_t i = 0; i < coalesce_fields.size(); ++i)
        check(coalesce_fields[i]->fast_equals(*child_fields[i]), "Coalesce changed actual output attributes");
    const auto fields = root->region()->output();
    check(fields.size() == 2, "actual Coalesce consumer changed the declared public width");
    StorageSchema storage{{101, "published_first", encode_duckdb_storage_type(fields[0]->data_type()), true},
        {109, "published_second", encode_duckdb_storage_type(fields[1]->data_type()), true}};
    const auto before_export = services->compilations;
    const auto sealed = e::export_execution_rdd(wrapper);
    const auto after_export = services->compilations;
    check(sealed == wrapper->sql_core() && e::export_execution_rdd(wrapper) == sealed &&
        services->compilations == after_export, "repeated export must preserve the same core and sealed state");
    check(after_export == before_export, "refused direct-compute domain must not fabricate a Task compilation");
    auto execution = lower_native_rdd_execution(wrapper, {p::PlanId(280), 0}, p::SessionId(281), storage);
    check(execution.query.validation && validate_plan(execution.query).size() == 1 && execution.query.stages.size() == 1 &&
        execution.query.stages[0].tasks.size() == tasks && execution.query.stages[0].exchanges.empty(),
        "narrow Coalesce acquired a Shuffle/materialization instead of grouped source Tasks");
    check(splits->value == 1 && execution.output_expr_ids.size() == fields.size() && execution.public_schema.fields.size() == fields.size(),
        "Coalesce EP rediscovered sources or lost public output");
    if (scenario.consumer == Consumer::Computed || scenario.consumer == Consumer::Chain)
        check(execution.result.columns.size() == 2 && execution.result.columns[0].value != execution.result.columns[1].value &&
            execution.result.bindings.size() == 2 && execution.result.bindings[0].value != execution.result.bindings[1].value,
            "computed Coalesce consumer inherited a different actual output occurrence ValueId");
    for (size_t i = 0; i < fields.size(); ++i)
        check(execution.output_expr_ids[i] == fields[i]->expr_id() && execution.public_schema.fields[i].name == fields[i]->name(),
            "Coalesce changed public output identity/name");
    built.emplace(Built{std::move(execution),connection, runtime, false, scenario, tasks, files});

    });
    host.collect();
    host.close();
    built->planning_heap_closed = true;
    return std::move(*built);
}
// Full EP assertions for the many-to-one computed-input path. These checks
// require the parent recipe to stay in the two group Tasks, with no producer
// Stage or Shuffle standing in for a narrow dependency.
void check_computed_coalesce_ep() {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_context=util::ThreadContext::bind_root();
        auto runtime=NativePlanningRuntime::create_native_safe();
        auto context=NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(runtime,context);
        auto backend=make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)));
        auto conf=sql::internal::SQLConf::create_native_safe();configure(conf);
        sql::internal::SQLConf::ExistingScope scope(conf);
        auto logical_range=make<c::Range>(0,25,1,5);
        auto range=make<e::RangeExec>(logical_range);
        std::vector<NativeBatchPlanningRDD::Ptr> parents{cast<NativeBatchPlanningRDD>(backend->range(range))};
        auto snapshot_owner=NativePlanningConnection::create(std::make_unique<d::Connection>(runtime->database()));
        auto connection=snapshot_owner.get();auto result=connection->Query("SELECT i::BIGINT AS value FROM range(25)t(i)");
        if(result->HasError())throw std::runtime_error(result->GetError());
        std::vector<d::unique_ptr<d::DataChunk>> chunks;
        std::vector<std::reference_wrapper<d::DataChunk>> refs;
        while(auto chunk=result->Fetch())chunks.push_back(std::move(chunk));
        for(auto &chunk:chunks)refs.emplace_back(*chunk);
        auto snapshot=std::make_shared<NativeLocalRelationData>(snapshot_owner,result->GetTypes(),refs);
        auto attribute=make<c::AttributeReference>("value",d::LogicalType::BIGINT,true);
        auto table=make<e::LocalTableScanExec>(e::SparkPlan::Attributes{attribute},catalyst_local_relation_data(snapshot),
            Borrow<c::SparkDataStream>{},std::optional<int32_t>{5});
        parents.push_back(cast<NativeBatchPlanningRDD>(backend->local_table_scan(table)));
        auto left=make<e::RangeExec>(make<c::Range>(0,10,1,2));
        auto right=make<e::RangeExec>(make<c::Range>(10,25,1,3));
        auto union_node=make<e::UnionExec>(e::SparkPlan::Children{left,right});
        auto union_parent=cast<NativeUnionPlanningRDD>(backend->union_all(union_node,
            {backend->range(left),backend->range(right)}));
        check(union_parent && union_parent->get_num_partitions()==5,
            "computed Coalesce Union fixture lost its 2+3 occurrence domain");
        // LocalLimit may compile directly into a source recipe. Keep the real
        // Union parent above as a separate regression for ordinary occurrences
        // that carry neither a source partition id nor a recipe domain id.
        for (const auto &parent : std::vector<NativeBatchPlanningRDD::Ptr>(parents)) {
            auto limit = make<e::LocalLimitExec>(2,parent->region());
            parents.push_back(cast<NativeBatchPlanningRDD>(backend->limit(limit,parent)));
        }
        parents.push_back(union_parent);
        for(const auto &parent:parents) {
            check(parent && parent->get_num_partitions()==5,"computed Coalesce fixture lost five parent partitions");
            auto node=make<e::CoalesceExec>(2,parent->region());
            auto grouped=cast<NativeCoalescedPlanningRDD>(backend->coalesce(node,parent));
            check(grouped && !native_coalesced_source_input(*grouped),"computed Coalesce incorrectly used source regrouping");
            auto wrapper=make<e::SQLPlanningRDD>(grouped,*conf);
            auto execution = [&] {
                try {
                    return lower_native_rdd_execution(wrapper, {p::PlanId(282), 0}, p::SessionId(283));
                } catch (const std::exception &error) {
                    throw std::runtime_error("computed Coalesce " + parent->region()->node_name() + ": " + error.what());
                }
            }();
            check(execution.query.validation && validate_plan(execution.query).size()==1 &&
                execution.query.stages.size()==1 && execution.query.stages[0].tasks.size()==2 &&
                execution.query.stages[0].exchanges.empty(),
                "computed Coalesce 5-to-2 introduced an intermediate materialization");
            bool ordinary_multi_parent=false;
            const auto &stage=execution.query.stages[0];
            for(const auto &task:stage.tasks) {
                for(const auto &input:task.inputs)
                    check(!input.producer,"computed Coalesce retained a materialized parent input");
                if(parent==union_parent) {
                    const auto &fragment=plan_native_fragment(stage,task);
                    check(is_native_region(fragment),"Union Coalesce lost its actual fused region");
                    const auto region=decode_native_region(fragment);
                    for(const auto &node:region.nodes)for(const auto &input:node.inputs) {
                        if(input.nodes.size()<2)continue;
                        for(const auto identity:input.nodes) {
                            check(identity>0 && identity<=region.nodes.size(),
                                "Union Coalesce group references a missing native occurrence");
                            const auto &producer=region.nodes.at(identity-1);
                            const bool root=std::any_of(region.outputs.begin(),region.outputs.end(),[&](const auto &output) {
                                return output.node==identity;
                            });
                            ordinary_multi_parent|=!root && !producer.partition_id && !producer.computation_identity;
                        }
                    }
                }
            }
            if(parent==union_parent)check(ordinary_multi_parent,
                "Union Coalesce fixture never exercised an ordinary computed occurrence in a multi-parent port");
        }
    });
    heap.collect();heap.close();
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path / "oracle").string());
    std::vector<fs::path> files;
    for (int i = 0; i < 5; ++i) {
        const auto file = directory.path / ("part-" + std::to_string(i) + ".parquet");
        oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT," + std::to_string(i + 10) + "::BIGINT),(" +
            std::to_string(i) + ",NULL),(2,20),(2,20))t(key,value)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
        files.push_back(file);
    }
    const auto ranged = directory.path / "ranged.parquet";
    oracle.query("COPY (SELECT i%3 AS key,CASE WHEN i%4=0 THEN NULL ELSE i*10 END AS value FROM range(10240)t(i)) TO " +
        sql_string(ranged.string()) + " (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    const std::vector<Case> cases{{2,5}, {1,5}, {5,2}, {2,5,true}, {1,5,false,true},
        {2,1,true,false,true}, {3,5,true,false,false,true}};
    std::vector<Built> plans;
    for (const auto &scenario : cases) {
        auto selected = scenario.row_ranges ? std::vector<fs::path>{ranged} : std::vector<fs::path>(files.begin(), files.begin() + scenario.source_files);
        if (scenario.repeated_file) selected.back() = selected.front();
        plans.push_back(compile(selected, scenario));
    }
    const auto original_count = plans.size(); check(original_count == 7, "original Coalesce scenario matrix changed");
    for (auto consumer : {Consumer::Aliases, Consumer::Computed, Consumer::Filter, Consumer::Chain, Consumer::Empty})
        for (int32_t count : {2, 1})
            plans.push_back(compile(files, {count, 5, consumer == Consumer::Chain, false, false, false, consumer}));
    check(plans.size() == 17, "Coalesce upper-consumer matrix changed");
    for (const auto &built : plans)
        check(built.planning_heap_closed && built.session_connection.expired() && built.runtime.expired(), "Coalesce EP retained Session/runtime/fixed input owners");
    WorkerServer first({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-a"); first.start();
    WorkerServer second({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-b"); second.start();
    for (size_t iteration = 0; iteration < plans.size() + 2; ++iteration) {
        const size_t selected_plan = iteration < plans.size() ? iteration : iteration == plans.size() ? 0 : original_count;
        const auto &built = plans[selected_plan];
        std::string locations;
        for (const auto &file : built.files) { if (!locations.empty()) locations += ','; locations += sql_string(file.string()); }
        const auto &scenario = built.scenario;
        const auto lower = std::string("SELECT ") + (scenario.project_filter ? "value AS x,key AS y" : "key AS x,value AS y") +
            " FROM read_parquet([" + locations + "])" + (scenario.empty ? " WHERE key IS NULL AND value IS NULL" : scenario.project_filter ? " WHERE key IS NOT NULL" : "");
        std::string expected = lower;
        if (scenario.consumer == Consumer::Aliases) expected = "SELECT t.y AS x,t.x AS y FROM (" + lower + ")t";
        else if (scenario.consumer == Consumer::Computed) expected = "SELECT (t.y IS NULL) AS x,t.x AS y FROM (" + lower + ")t";
        else if (scenario.consumer == Consumer::Filter) expected = "SELECT * FROM (" + lower + ")t WHERE t.y IS NOT NULL";
        else if (scenario.consumer == Consumer::Empty) expected = "SELECT * FROM (" + lower + ")t WHERE t.x IS NULL AND t.y IS NULL";
        else if (scenario.consumer == Consumer::Chain) expected = "SELECT (t.x IS NULL) AS x,t.y AS y FROM (" + lower + ")t WHERE t.x IS NOT NULL";
        test::RegisteredCoordinator coordinator(directory.path / ("run-" + std::to_string(iteration)), {first.endpoint(), second.endpoint()});
        const auto result = coordinator.execute(built.execution.query);
        const auto actual = "SELECT published_first AS x,published_second AS y FROM read_parquet(" + sql_string(result.string()) + ")";
        check(oracle.query("WITH e AS (" + expected + "),a AS (" + actual + ") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
            "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows == 0, "actual Coalesce bag differs from independent DuckDB oracle");
        std::set<uint32_t> selected; size_t attempts = 0;
        for (const auto &attempt : coordinator.attempts()) if (attempt.state == "selected") {
            ++attempts; check(attempt.identity.stage_id == built.execution.query.result_stage, "Coalesce selected an unexpected intermediate Stage");
            selected.insert(attempt.identity.task_id);
        }
        check(selected.size() == built.tasks && attempts == built.tasks, "Coalesce lost/duplicated the actual grouped Task domain");
        for (const auto &task : built.execution.query.stages[0].tasks)
            check(selected.count(task.id) == 1, "Coalesce selected wrong actual grouped Task identity");
        std::cout << "COALESCE source=" << (scenario.row_ranges ? 5 : built.files.size()) << " requested=" << scenario.requested <<
            " selected=" << attempts << " consumer=" << int(scenario.consumer) << " ranges=" << scenario.row_ranges << " repeated=" << scenario.repeated_file << '\n';
    }
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
        auto root = util::ThreadContext::bind_root(); check_computed_coalesce_ep();
        Directory directory; run(directory); directory.success = true;
        std::cout << "Actual Coalesce default Session/two-Worker grouped source domains and replay passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
