#include "gtest_runner.hpp"
#include <cstdlib>
#include <unistd.h>
#include "../../rdd/tests/context_fixture.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "native_query_services_fixture.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/spark_optimizer.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/native_planning/catalyst_analyzer_settings.hpp"
#include "lemo/native_planning/catalyst_optimizer_settings.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/analysis/function_registry.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/executor/executor.hpp"
#include <duckdb/common/identifier.hpp>
#include <algorithm>
#include <atomic>
#include <iostream>
#include <mutex>
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
namespace fs = std::filesystem;
using LP = c::LogicalPlan::Ptr;
template<class T> using Borrow = e::PlanningBorrow<const T>;
template<class T, class... Args> Borrow<T> make(Args &&...args) {
    auto access = e::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}

void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> std::exception_ptr failure(F action) {
    try { action(); } catch (...) { return std::current_exception(); }
    throw std::runtime_error("expected native QueryExecution failure");
}
template<class F> void rejects(F action, const std::string &message) {
    auto error=failure(action);
    try { std::rethrow_exception(error); } catch (const std::exception &actual) {
        if (std::string(actual.what()).find(message)==std::string::npos)
            throw std::runtime_error("unexpected QueryExecution failure: "+std::string(actual.what()));
    }
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto pattern=(fs::temp_directory_path()/"lemo-query-native-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("native QueryExecution fixture directory");path=pattern;
    }
    ~Directory() {
        if (success) {std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"native QueryExecution fixture retained: "<<path<<'\n';
    }
};
class Context : public TaskContextImpl {
public:
    Context(int32_t partition, int32_t count) : TaskContextImpl(1,0,partition,700+partition,0,count,{},
        std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("no fixture metrics service"); }
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override { throw std::logic_error("no fixture accumulator service"); }
};
using Trace = test::native_query::Trace;
using Services = test::native_query::Services;
class Hints final : public c::HintErrorHandler {
    friend struct c::NodeFactory<Hints>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Hints(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) const override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) const override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) const override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
};
// Resolved metadata only. This fixture installs no namespace/view lookup; an
// accidental dependency on one is a real failure, not a fabricated database.
class MetadataCatalog final : public c::SessionCatalog {
    friend struct c::NodeFactory<MetadataCatalog>;
    using GCArgs = BaseGCArgs;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return prepare_base(access, make<c::SimpleFunctionRegistry>()); }
public:
    MetadataCatalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SessionCatalog(access, std::move(args)) {}
    std::string get_current_database() const override { throw std::logic_error("namespace unavailable in resolved metadata fixture"); }
    void set_current_database(const std::string &) const override { throw std::logic_error("no fixture namespace mutation"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) const override { throw std::logic_error("no fixture namespace mutation"); }
};
class Plugin final : public c::CatalogPlugin {
    friend struct c::NodeFactory<Plugin>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Plugin(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::logic_error("resolved fixture does not initialize catalogs"); }
    std::string name() const override { return "spark_catalog"; }
};
void configure_exclusions(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string excluded;
    for (const auto *name : {"OptimizeRand","ReorderAssociativeOperator","EliminateSerialization",
            "UnwrapCastInBinaryComparison","OptimizeCsvJsonExprs","NullPropagation","PushFoldableIntoBranches"}) {
        if (!excluded.empty()) excluded+=",";
        excluded+=std::string("org.apache.spark.sql.catalyst.optimizer.")+name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
}
class Diagnostics final : public NativeReadAnalysisDiagnostics {
    friend struct c::NodeFactory<Diagnostics>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Diagnostics(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : NativeReadAnalysisDiagnostics(access) {}
    void analysis_error(e::QueryExecution::Ptr, c::PlanningFailure::Ptr) const override {}
};
class SplitCounter final : public e::PlanningHeapObject {
    friend struct c::NodeFactory<SplitCounter>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    SplitCounter(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    mutable int value = 0;
};
// The actual service assembly is NativeReadSession. This test Session adds only
// the original provider counters/faults and zero-entry cache seam, all on owner.
class Session final : public e::QueryExecutionSession {
    friend struct c::NodeFactory<Session>;
    using Stored = std::tuple<cppgc::Member<const NativeReadSession>, c::QualifiedNative<c::NativeSQLConfLease>,
        c::QualifiedNative<std::shared_ptr<Services>>, cppgc::Member<const SplitCounter>,
        cppgc::Member<const e::SparkPlanRDDBackend>, e::NativeBatchPreparationOptions::Stored>;
    using GCArgs = Stored;
    static GCArgs prepare(e::PlanningOwnerAccess &access, const fs::path &root, bool with_shuffle=false) {
        d::DuckDB database(nullptr);
        auto connection = NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(database));
        auto conf = c::NativeSQLConfLease::create(); configure_exclusions(conf.get());
        sql::internal::SQLConf::ExistingScope active(conf.get());
        auto catalog = make<MetadataCatalog>();
        auto manager = make<c::CatalogManager>(make<Plugin>(), catalog);
        auto services = Services::create(root,with_shuffle);
        auto backend = make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)));
        NativeReadSessionOptions options; options.planner.join_selection.join_selection.num_shuffle_partitions = 2;
        auto actual = NativeReadSession::create(access, connection, manager, make<Hints>(), conf,
            make<sql::ExperimentalMethods>(), backend, make<Diagnostics>(), NativeReadCachePolicy::DisabledRegistration, options);
        return {access.member(actual), c::qualify_native(std::move(conf)), c::qualify_native(std::move(services)),
            access.member(make<SplitCounter>()), access.member(backend), e::NativeBatchPreparationOptions::store(access, {})};
    }
public:
    Session(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    NativeReadSession::Ptr actual() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    auto conf() const { return fields_.get<1>().get().get(); }
    const std::shared_ptr<test::native_query::Trace> &trace() const { return fields_.get<2>().get()->trace(); }
    Borrow<SplitCounter> splits() const { return e::CurrentAccess::get().local(fields_.get<3>()); }
    void clear_backend() const { fields_.get<4>() = nullptr; }
    void set_adaptive_execution(bool enabled) const {
        std::get<7>(fields_.get<5>()) = enabled;
    }
    void set_conf_error(c::PlanningFailure::Ptr error) const { conf_error_ = e::CurrentAccess::get().member(error); }
    void set_profile_error(c::PlanningFailure::Ptr error) const { profile_error_ = e::CurrentAccess::get().member(error); }
    mutable bool native_enabled = true, reject_activation = false;
    mutable int active = 0, activations = 0, cache_calls = 0, planner_calls = 0, option_calls = 0, backend_calls = 0, conf_calls = 0, analysis_errors = 0;
    struct Scope final : ActiveScope {
        explicit Scope(Borrow<Session> owner) : owner_(owner), actual_(owner->actual()->activate()) { ++owner_->active; }
        ~Scope() override { --owner_->active; }
        Borrow<Session> owner_;
        std::unique_ptr<ActiveScope> actual_;
    };
    std::unique_ptr<ActiveScope> activate() const override {
        ++activations; if (reject_activation) return {}; return std::make_unique<Scope>(local_self<Session>());
    }
    Borrow<c::Analyzer> analyzer() const override { check(active > 0, "Analyzer requires actual active conf"); return actual()->analyzer(); }
    Borrow<c::Optimizer> optimizer() const override { check(active > 0, "Optimizer requires actual active conf"); return actual()->optimizer(); }
    Borrow<e::SparkPlanner> planner() const override { check(active > 0, "Planner requires actual active conf"); ++planner_calls; return actual()->planner(); }
    std::optional<e::NativeBatchPreparationOptions> native_batch_preparation_options() const override {
        check(active > 0, "profile snapshot requires planning scope"); ++option_calls;
        auto access = e::CurrentAccess::get();
        if (profile_error_) c::PlanningFailure::rethrow(access, access.local(profile_error_));
        return native_enabled ? std::optional<e::NativeBatchPreparationOptions>(e::NativeBatchPreparationOptions::read(access, fields_.get<5>())) : std::nullopt;
    }
    Borrow<e::SparkPlanRDDBackend> native_rdd_backend() const override {
        check(active > 0, "backend snapshot requires planning scope"); ++backend_calls;
        return e::CurrentAccess::get().local(fields_.get<4>());
    }
    std::shared_ptr<const sql::internal::SQLConf> sql_conf() const override {
        check(active > 0, "native to_rdd requires active session through SQLConf capture"); ++conf_calls;
        auto access = e::CurrentAccess::get();
        if (conf_error_) c::PlanningFailure::rethrow(access, access.local(conf_error_));
        return conf();
    }
    LogicalRules plan_normalization_rules() const override { return {}; }
    LP use_cached_data(LP plan) const override { check(active > 0, "fixture cache lookup requires active conf"); ++cache_calls; return plan; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LP) const override { throw std::logic_error("optional unsupported-operation checker is not installed in fixture"); }
    void analysis_error(e::QueryExecution::Ptr, c::PlanningFailure::Ptr) const override { ++analysis_errors; }
    LP read(const TableDefinition &fixed) const {
        auto access = e::CurrentAccess::get();
        BoundRelation descriptor{9,"orders","o",fixed};
        descriptor.definition.files.clear(); descriptor.definition.object_uris.clear();
        descriptor.definition.file_statistics.clear(); descriptor.definition.file_row_groups.clear();
        using Capture = std::tuple<Borrow<SplitCounter>>;
        auto split = NativeFixedSplitProvider::make(access, Capture{splits()},
            [](e::PlanningOwnerAccess &, const Capture &capture, physical::SourcePartitionDomain domain) {
                ++std::get<0>(capture)->value; return physical::fixed_source_domain_partitions(domain);
            });
        auto provider = make_native_fixed_read_builder(access, {{"orders", fixed}}, split);
        auto relation = c::DataSourceRelation::create(access, make<NativeQueryTable>(descriptor, provider));
        auto attrs = relation->output();
        return make<c::Project>(c::Project::ProjectList{make<c::Alias>(attrs[1],"duplicate"),
            make<c::Alias>(attrs[0],"duplicate"), make<c::Alias>(attrs[0],"duplicate")},
            make<c::Filter>(make<c::IsNotNull>(attrs[0]), relation));
    }
    void Trace(cppgc::Visitor *visitor) const override {
        QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); visitor->Trace(conf_error_); visitor->Trace(profile_error_);
    }
private:
    mutable c::PlanningFields<cppgc::Member<const NativeReadSession>, c::QualifiedNative<c::NativeSQLConfLease>,
        c::QualifiedNative<std::shared_ptr<Services>>, cppgc::Member<const SplitCounter>,
        cppgc::Member<const e::SparkPlanRDDBackend>, e::NativeBatchPreparationOptions::Stored> fields_;
    mutable cppgc::Member<const c::PlanningFailure> conf_error_, profile_error_;
};
class Events final : public c::QueryPlanningTrackerCallback {
    friend struct c::NodeFactory<Events>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Events(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : QueryPlanningTrackerCallback(access) {}
    void analyzed(const c::QueryPlanningTracker &, LP) const override { ++analyses; }
    void ready_for_execution(const c::QueryPlanningTracker &tracker) const override {
        ++ready; check(tracker.phases().size() == 3, "native ready must retain the three original phase names");
    }
    mutable int analyses = 0, ready = 0;
};
using Rows=std::vector<std::string>;
Rows drain(const std::shared_ptr<Iterator<d::DataChunk>> &iterator) {
    Rows rows;
    while (iterator->has_next()) {
        auto chunk=iterator->next();
        for (d::idx_t row=0;row<chunk->size();++row) {
            std::string value;
            for (d::idx_t col=0;col<chunk->ColumnCount();++col) {
                if (col) value+='|';const auto cell=chunk->GetValue(col,row);value+=cell.IsNull()?"NULL":cell.ToString();
            }
            rows.push_back(std::move(value));
        }
    }
    std::sort(rows.begin(),rows.end());return rows;
}
TableDefinition files(const Directory &directory) {
    DuckDBExecutor writer((directory.path/"writer").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT * FROM (VALUES (2::BIGINT,20::BIGINT),(3,30),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    auto table=discover_parquet_table({a,b,a});table.snapshot=SourceSnapshot{"uuid",11,"hdfs://nn/metadata-11.json",42};return table;
}
void actual_query(const Directory &directory,const TableDefinition &fixed) {
    auto session=make<Session>(directory.path/"read");
    auto events=make<Events>();auto tracker=make<c::QueryPlanningTracker>(events);
    auto query = make<e::QueryExecution>(session,session->read(fixed),tracker);
    check(session->option_calls==0 && session->backend_calls==0,"profile providers were read eagerly by QueryExecution constructor");
    auto prepared=query->executed_plan();
    check(query->analyzed()->analyzed() && !prepared->exists([](const e::SparkPlan::Ptr &node){return bool(e::CurrentAccess::get().cast<const e::PlanLater>(node));}) &&
        session->splits()->value==0, "planning must resolve the plan without selecting input splits");
    // AQE initial preparation reads Session policy independently of the
    // query-owned backend profile. Freeze the post-preparation counts and
    // verify to_rdd does not re-read that profile after provider drift.
    const auto prepared_conf_calls = session->conf_calls;
    const auto prepared_option_calls = session->option_calls;
    check(prepared_conf_calls > 0 && prepared_option_calls > 0 && session->backend_calls == 1,
        "planning must capture its policy and exactly one query-owned backend");
    session->set_adaptive_execution(true);session->clear_backend(); // provider drift must not change this query
    const auto phase_count=tracker->phases().size();
    auto planning_rdd = query->to_rdd();
    check(session->trace()->compilations == 0, "owner-local planning view does not compile before explicit export");
    auto wrapper = e::export_execution_rdd(planning_rdd);
    check(session->trace()->compilations == 1 && session->trace()->compilation_thread == std::this_thread::get_id(),
        "explicit export pre-seals once on the owner before native Tasks execute");
    const auto sql_view=test::native_query::cast<e::SQLPlanningRDD>(planning_rdd);
    const auto narrow=test::native_query::cast<NativeNarrowPlanningRDD>(sql_view->sql_rdd());
    check(wrapper && narrow && narrow->typed_core()==wrapper->sql_rdd && narrow->source_rdd()->get_num_partitions()==3 && session->splits()->value==1 &&
        session->conf_calls==prepared_conf_calls+1 && session->option_calls==prepared_option_calls && session->backend_calls==1 && events->analyses==1 && events->ready==1 &&
        session->active==0 && tracker->phases().size()==phase_count && query->to_rdd()==planning_rdd,
        "native to_rdd lost original wrapper/lineage, active scope, phase count or frozen same-query backend");
    const auto parts=wrapper->partitions();Rows rows;
    for (int32_t i=0;i<3;++i) {
        auto context=std::make_shared<Context>(i,3);auto iterator=wrapper->iterator(*parts->at(i),*context);
        auto batch=drain(iterator);rows.insert(rows.end(),batch.begin(),batch.end());context->mark_task_completed();iterator.reset();
    }
    std::sort(rows.begin(),rows.end());Rows expected{"NULL|1|1","NULL|1|1","20|2|2","20|2|2","20|2|2","30|3|3"};std::sort(expected.begin(),expected.end());
    check(rows==expected && session->splits()->value==1 && session->trace()->compilations==1 && session->trace()->live_leases==0 &&
        !session->trace()->lease_closed_while_active,"real Analyzer/Optimizer/Planner/QueryExecution to native Task changed rows/NULLs/duplicates or lease lifetime");
}
void cartesian_query(const Directory &directory,const TableDefinition &fixed) {
    for(bool conditional:{false,true}) {
        auto session=make<Session>(directory.path/(conditional?"cartesian-condition":"cartesian"),true);
        const auto left=session->read(fixed),right=session->read(fixed);
        std::optional<c::Expression::Ptr> condition;
        if(conditional)condition=make<c::Or>(make<c::IsNull>(left->output()[0]),make<c::IsNull>(right->output()[0]));
        const c::JoinHint hint{c::HintInfo{c::SHUFFLE_REPLICATE_NL},std::nullopt};
        auto logical=make<c::Join>(left,right,make<c::Cross>(),condition,hint);
        auto query=make<e::QueryExecution>(session,logical);
        const auto physical=e::CurrentAccess::get().cast<const e::joins::CartesianProductExec>(query->executed_plan());
        check(physical && bool(physical->condition())==conditional,
            "actual planner must retain Cartesian with its optional cross-input condition");
        const auto planned=query->to_rdd();
        const auto wrapper=e::CurrentAccess::get().cast<const e::SQLPlanningRDD>(planned);
        const auto product=wrapper?e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(wrapper->sql_rdd()):nullptr;
        std::cerr<<"Cartesian admission conditional="<<conditional<<" native="<<bool(product);
        if(product)std::cerr<<" equivalent_region="<<product->region()->fast_equals(*physical)
            <<" left="<<product->input(0)->get_num_partitions()<<" right="<<product->input(1)->get_num_partitions()
            <<" partitions="<<product->get_num_partitions()<<" dependencies="<<product->dependencies()->size()
            <<" partition_objects="<<product->partitions()->size();
        std::cerr<<" splits="<<session->splits()->value<<" executors="<<session->trace()->executors
            <<" same_cached="<<(query->to_rdd()==planned)<<'\n';
        check(product && product->region()->fast_equals(*physical) && product->input(0)->get_num_partitions()==3 &&
            product->input(1)->get_num_partitions()==3 && product->get_num_partitions()==9 &&
            product->dependencies()->size()==2 && product->partitions()->size()==9 &&
            session->splits()->value==2 && session->trace()->executors==0 && query->to_rdd()==planned,
            "QueryExecution Cartesian admission must preserve actual inputs, M x N domain, lazy data execution and cached RDD");
    }
}
void failure_boundaries(const Directory &directory,const TableDefinition &fixed) {
    auto missing=make<Session>(directory.path/"missing");missing->clear_backend();
    auto query = make<e::QueryExecution>(missing,missing->read(fixed));
    query->executed_plan();
    const auto missing_prepared_conf_calls = missing->conf_calls;
    const auto one=failure([&]{query->to_rdd();}),two=failure([&]{query->to_rdd();});
    check(one==two && missing->backend_calls==1 && missing->conf_calls==missing_prepared_conf_calls && missing->splits()->value==0 && missing->active==0,
        "missing native backend failure did not precede parent/execution SQLConf or retain LazyTry identity");
    rejects([&]{query->to_rdd();},"native RDD backend unavailable");
    auto inactive=make<Session>(directory.path/"inactive");
    auto inactive_query = make<e::QueryExecution>(inactive,inactive->read(fixed));inactive_query->executed_plan();
    const auto inactive_prepared_conf_calls = inactive->conf_calls;
    inactive->reject_activation=true;
    const auto scope_error=failure([&]{inactive_query->to_rdd();});
    check(failure([&]{inactive_query->to_rdd();})==scope_error && inactive->conf_calls==inactive_prepared_conf_calls && inactive->splits()->value==0,
        "native execution construction did not retain its failed active-scope LazyTry boundary");
    rejects([&]{inactive_query->to_rdd();},"actual query Session activation unavailable");
    auto bad_conf=make<Session>(directory.path/"conf");
    auto expected_conf_error = std::make_exception_ptr(std::runtime_error("actual SQLConf provider failure"));
    auto access = e::CurrentAccess::get();
    bad_conf->set_conf_error(c::PlanningFailure::capture(access, expected_conf_error));
    auto conf_query = make<e::QueryExecution>(bad_conf,bad_conf->read(fixed));
    const auto conf_error=failure([&]{conf_query->to_rdd();});
    check(conf_error==expected_conf_error && failure([&]{conf_query->to_rdd();})==conf_error &&
        bad_conf->splits()->value==0 && bad_conf->conf_calls==1 && bad_conf->active==0,
        "planning SQLConf failure must occur before input selection and remain cached");
    auto bad_profile=make<Session>(directory.path/"profile");
    auto expected_profile_error = std::make_exception_ptr(std::runtime_error("actual profile provider failure"));
    bad_profile->set_profile_error(c::PlanningFailure::capture(access, expected_profile_error));
    auto profile_query = make<e::QueryExecution>(bad_profile,bad_profile->read(fixed));
    check(failure([&]{profile_query->executed_plan();})==expected_profile_error &&
        failure([&]{profile_query->executed_plan();})==expected_profile_error && bad_profile->option_calls==1 &&
        bad_profile->backend_calls==0 && bad_profile->conf_calls==0 && bad_profile->active==0,
        "profile snapshot failure escaped its original planning/LazyTry scope");
    auto general=make<Session>(directory.path/"general");general->native_enabled=false;
    auto general_query = make<e::QueryExecution>(general,general->read(fixed));
    rejects([&]{general_query->executed_plan();},"complete QueryExecution.scala");
    check(general->backend_calls==0 && general->conf_calls==0,"general profile silently installed a native backend");
    for (bool one_row : {false,true}) {
        auto source_free=make<Session>(directory.path/(one_row?"one-row":"local"));
        LP logical = one_row ? e::CurrentAccess::get().cast<const c::LogicalPlan>(make<c::OneRowRelation>()) :
            e::CurrentAccess::get().cast<const c::LogicalPlan>(make<c::Filter>(
                make<c::Literal>(d::Value::BOOLEAN(false)), source_free->read(fixed)));
        auto refused = make<e::QueryExecution>(source_free,logical);
        const auto result=refused->to_rdd();
        check(result && result->core()->get_num_partitions()==(one_row?1:0),
            "OneRow singleton and empty LocalTable partition domains were confused");
        check(source_free->trace()->executors==0,"source-free planning executed data");
    }
}
}

static int run_contract() {
    try {Directory directory;auto fixed=files(directory);
        e::PlanningHeapHost host;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto root = util::ThreadContext::bind_root(); test::initialize_planner_conf();
            actual_query(directory,fixed);cartesian_query(directory,fixed);failure_boundaries(directory,fixed);
        });
        directory.success=true;std::cout<<"native QueryExecution read chain passed\n";return 0;
    } catch (const std::exception &error) {ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(SparkQueryExecutionNative, NativeQueryExecutionWithFixedSource) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
