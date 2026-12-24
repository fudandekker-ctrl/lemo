#include "lemo/spark_task/native_rdd_compilation_reuse.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "../../../../tests/support/shared_worker_fixture.hpp"
#include <array>
#include <chrono>
#include <set>
#include <future>
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include <cstdlib>
#include "../../../../tests/registered_cluster_fixture.hpp"
#include "lemo/worker/server.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <unistd.h>
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/rdd/dependency.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/compilation/execution_regions.hpp"
#include "lemo/worker/task_execution.hpp"
#include "lemo/plan/source_inputs.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/cli/metrics_completion.hpp"
#include "lemo/protocol/worker_wire.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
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
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/query/detail/native_metric_targets.hpp"
#include <duckdb/common/identifier.hpp>
#include <duckdb/main/config.hpp>
#include <algorithm>
#include <atomic>
#include <iostream>
#include <mutex>
#include <type_traits>
static_assert(std::is_aggregate_v<lemo::NativeRDDExecution> &&
    std::is_aggregate_v<lemo::NativeReadCompilationResult>, "lowering products remain plain aggregate values");
static_assert(std::is_convertible_v<lemo::NativeRDDExecution, lemo::NativeReadCompilationResult> &&
    !std::is_convertible_v<lemo::NativeReadCompilationResult, lemo::NativeRDDExecution>,
    "public compilation results cannot manufacture internal lowering proofs");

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
template<class T, class U> Borrow<std::remove_const_t<T>> cast(const e::PlanningBorrow<U> &value) {
    return e::CurrentAccess::get().cast<const std::remove_const_t<T>>(value);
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
    fs::path path; bool success=false; bool owned=true;
    explicit Directory(fs::path borrowed) : path(std::move(borrowed)), owned(false) {}
    Directory() {
        auto pattern=(fs::temp_directory_path()/"lemo-rdd-ep-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("native QueryExecution fixture directory");path=pattern;
    }
    ~Directory() {
        if(!owned)return;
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
struct Trace {
    std::atomic<int> compilations{0}, executors{0}, leases{0}, live_leases{0}, resolutions{0};
    std::atomic<bool> lease_closed_while_active{false}, fail_compile{false}, fail_lease{false};
    std::string compilation_conf;
    std::mutex mutex;
    std::vector<std::weak_ptr<DuckDBExecutor>> engines;
};
class CompileSession final : public NativeRDDCompileSession {
public:
    explicit CompileSession(d::DuckDB &database) : connection_(database) {}
    d::Connection &connection() override { return connection_; }
private:
    d::Connection connection_;
};
class Lease final : public NativeRDDInputLease {
public:
    Lease(std::vector<std::string> uris, std::shared_ptr<DuckDBExecutor> executor, std::shared_ptr<Trace> trace)
        : uris_(std::move(uris)), executor_(std::move(executor)), trace_(std::move(trace)), storage_(*executor_, uris_) {
        ++trace_->leases; ++trace_->live_leases;
    }
    ~Lease() {
        // This real engine query fails if the preceding native stream is still
        // active. The lease must be released only after inner iterator closure.
        try { executor_->query("SELECT 1"); } catch (...) { trace_->lease_closed_while_active = true; }
        --trace_->live_leases;
    }
    std::string resolve_selected_uri(const std::string &uri) override {
        check(std::find(uris_.begin(),uris_.end(),uri) != uris_.end(), "lease received an unselected URI");
        ++trace_->resolutions; return storage_.location(uri);
    }
private:
    const std::vector<std::string> uris_;
    const std::shared_ptr<DuckDBExecutor> executor_;
    const std::shared_ptr<Trace> trace_;
    StorageScanSession storage_;
};
class Services final : public NativeRDDTaskServices {
public:
    static std::shared_ptr<Services> create(fs::path root, std::shared_ptr<d::DuckDB> database) {
        auto value = std::shared_ptr<Services>(new Services(std::move(root), std::make_shared<Trace>(), std::move(database)));
        value->owner_ = value; return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if (!value) throw std::invalid_argument("missing actual native fixture services");
        auto owner = value->owner_.lock();
        if (!owner || owner.get() != value.get() || owner.owner_before(value) || value.owner_before(owner) ||
            !NativeSparkContext::is_native_safe(value->context_))
            throw std::invalid_argument("foreign actual native fixture services backing");
    }
    const std::shared_ptr<Trace> &trace() const { return trace_; }
    Services(fs::path root, std::shared_ptr<Trace> trace, std::shared_ptr<d::DuckDB> database)
        : root_(std::move(root)), trace_(std::move(trace)), database_(std::move(database)), context_(NativeSparkContext::create_native_safe(native_read_stack_call_site_capture(),
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}))) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++trace_->compilations;
        trace_->compilation_conf = sql::internal::SQLConf::get()->get_conf_string("spark.sql.optimizer.maxIterations").value_or("unset");
        if (trace_->fail_compile.exchange(false)) throw std::runtime_error("actual compile service failure");
        // Native source registrations are scoped to the fresh connection.
        return std::make_unique<CompileSession>(*database_);
    }
    std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &context) const override {
        check(context.partition_id() >= 0, "executor requires its actual attempt context");
        return std::make_unique<DuckDBExecutor>((root_/std::to_string(trace_->executors++)).string());
    }
    std::unique_ptr<NativeRDDInputLease> open_input_lease(const std::vector<std::string> &uris,
            std::shared_ptr<DuckDBExecutor> executor) const override {
        if (trace_->fail_lease.exchange(false)) throw std::runtime_error("actual input lease failure");
        { std::lock_guard<std::mutex> lock(trace_->mutex); trace_->engines.push_back(executor); }
        return std::make_unique<Lease>(uris,std::move(executor),trace_);
    }
private:
    const fs::path root_;
    const std::shared_ptr<Trace> trace_;
    const std::shared_ptr<d::DuckDB> database_;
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
std::shared_ptr<d::DuckDB> fixture_planning_database() {
    d::DBConfig config;
    // The fixture already budgets parallelism across complete test scenarios.
    // Its scalar planning connections need no background query lanes.
    config.SetOptionByName("threads", d::Value::BIGINT(1));
    return std::make_shared<d::DuckDB>(nullptr, &config);
}
class Session final : public e::QueryExecutionSession {
    friend struct c::NodeFactory<Session>;
    using Stored = std::tuple<cppgc::Member<const NativeReadSession>, c::QualifiedNative<c::NativeSQLConfLease>,
        c::QualifiedNative<std::shared_ptr<Services>>, cppgc::Member<const SplitCounter>,
        cppgc::Member<const e::SparkPlanRDDBackend>, e::NativeBatchPreparationOptions::Stored,
        typename c::FieldCodec<NativeFixedSplitProvider>::Stored, c::QualifiedNative<NativePlanningConnection>>;
    using GCArgs = Stored;
    static GCArgs prepare(e::PlanningOwnerAccess &access, const fs::path &root,
            std::optional<int32_t> leaf_parallelism = {}, std::shared_ptr<d::DuckDB> database = {}, bool fixed_environment = false) {
        if (!database) database = fixture_planning_database();
        auto connection = NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(*database));
        auto conf = c::NativeSQLConfLease::create(); configure_exclusions(conf.get());
        sql::internal::SQLConf::ExistingScope active(conf.get());
        auto catalog = make<MetadataCatalog>();
        auto manager = make<c::CatalogManager>(make<Plugin>(), catalog);
        auto services = Services::create(root, std::move(database));
        // Production query-bound wrapper; compile-only tests do not require
        // this wrapper to expose the underlying task execution provider.
        auto attachment = NativePlanningServicesAttachment::from(c::qualify_native(services));
        if (fixed_environment) attachment = attachment.with_environment(*connection.get());
        auto backend = make<NativeSparkPlanRDDBackend>(std::move(attachment));
        NativeReadSessionOptions options; options.planner.join_selection.join_selection.num_shuffle_partitions = 2;
        options.planner.leaf_node_default_parallelism = leaf_parallelism;
        auto actual = NativeReadSession::create(access, connection, manager, make<Hints>(), conf,
            make<sql::ExperimentalMethods>(), backend, make<Diagnostics>(), NativeReadCachePolicy::DisabledRegistration, options);
        return {access.member(actual), c::qualify_native(std::move(conf)), c::qualify_native(std::move(services)),
            access.member(make<SplitCounter>()), access.member(backend), e::NativeBatchPreparationOptions::store(access, {}),
            c::FieldCodec<NativeFixedSplitProvider>::store(access, NativeFixedSplitProvider::make(access, std::tuple<>{},
                [](e::PlanningOwnerAccess &, const std::tuple<> &, physical::SourcePartitionDomain domain) {
                    return physical::fixed_source_domain_partitions(domain);
                })), c::qualify_native(connection)};
    }
public:
    Session(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args)) {}
    NativeReadSession::Ptr actual() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    auto connection() const { return fields_.get<7>().get().get(); }
    NativePlanningConnection connection_owner() const { return fields_.get<7>().get(); }
    Borrow<e::SparkPlanRDDBackend> native_backend() const { return e::CurrentAccess::get().local(fields_.get<4>()); }
    NativeFixedSplitProvider source_split() const {
        auto access = e::CurrentAccess::get();
        return c::FieldRead<typename c::FieldCodec<NativeFixedSplitProvider>::Stored>::read(access, fields_.get<6>());
    }
    void set_source_split(NativeFixedSplitProvider value) const {
        auto access = e::CurrentAccess::get(); fields_.get<6>() = c::FieldCodec<NativeFixedSplitProvider>::store(access, value);
    }
    auto conf() const { return fields_.get<1>().get().get(); }
    void set_fixture_call_site(const std::string &label) const {
        // These composition fixtures verify plans and results; native stack
        // capture has its own contracts. Keep a useful explicit test origin.
        fields_.get<2>().get()->spark_context()->set_call_site(
            util::CallSite{label, std::string(__FILE__) + ": " + label});
    }
    void set_fixture_shuffle_partitions(int32_t partitions) const {
        conf()->set_conf_string("spark.sql.shuffle.partitions", std::to_string(partitions));
        auto &requirements = std::get<0>(fields_.get<5>());
        std::get<0>(requirements) = conf()->num_shuffle_partitions();
        std::get<1>(requirements) = conf()->default_num_shuffle_partitions();
    }
    const auto &trace() const { return fields_.get<2>().get()->trace(); }
    Borrow<SplitCounter> splits() const { return e::CurrentAccess::get().local(fields_.get<3>()); }
    void clear_backend() const { fields_.get<4>() = nullptr; }
    void set_adaptive_execution(bool enabled) const {
        auto access = e::CurrentAccess::get(); (void)access.frame_stamp();
        std::get<7>(fields_.get<5>()) = enabled;
    }
    void disable_optional_preparations() const {
        auto &options = fields_.get<5>();
        std::get<1>(options) = false;
        std::get<2>(options) = false;
        std::get<3>(options) = false;
        std::get<4>(options) = false;
        std::get<5>(options) = false;
        std::get<6>(options) = false;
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
        using Capture = std::tuple<Borrow<SplitCounter>, NativeFixedSplitProvider>;
        auto split = NativeFixedSplitProvider::make(access, Capture{splits(), source_split()},
            [](e::PlanningOwnerAccess &, const Capture &capture, physical::SourcePartitionDomain domain) {
                ++std::get<0>(capture)->value; return std::get<1>(capture)(domain);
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
        cppgc::Member<const e::SparkPlanRDDBackend>, e::NativeBatchPreparationOptions::Stored,
        typename c::FieldCodec<NativeFixedSplitProvider>::Stored, c::QualifiedNative<NativePlanningConnection>> fields_;
    mutable cppgc::Member<const c::PlanningFailure> conf_error_, profile_error_;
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
void prepare_rdd_base_inputs(DuckDBExecutor &writer,const fs::path &root) {
    const auto a=root/"a.parquet",b=root/"b.parquet";
    writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20))t(key,value)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT * FROM (VALUES (2::BIGINT,20::BIGINT),(3,30),(NULL,40))t(key,value)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
}
TableDefinition prepared_rdd_files(const fs::path &root) {
    const auto a=root/"a.parquet",b=root/"b.parquet";
    auto table=discover_parquet_table({a,b,a});table.snapshot=SourceSnapshot{"uuid",11,"hdfs://nn/metadata-11.json",42};return table;
}
TableDefinition files(const Directory &directory) {
    DuckDBExecutor writer((directory.path/"writer").string());
    prepare_rdd_base_inputs(writer,directory.path);
    return prepared_rdd_files(directory.path);
}

namespace p = physical;
namespace pc = p::compilation;
Rows worker_execute(const NativeRDDExecution &compiled, const fs::path &directory,
        const std::shared_ptr<DuckDBInstance> &instance, d::Connection &reader) {
    fs::create_directories(directory);
    check(compiled.query.validation && validate_plan(compiled.query).size()==1,"native RDD EP was not formally validated");
    Rows rows;
    const auto &stage=compiled.query.stages.front();
    for (const auto &task : stage.tasks) {
        auto spec=plan_task_spec(compiled.query,stage,task,{directory.filename().string(),stage.id,task.id,0},
            directory/std::to_string(task.id));
        DuckDBExecutor executor(instance);
        execute_task(spec, &executor); // A fresh connection to the same Worker instance.
        const auto manifest=read_result_manifest(spec.output_directory/"manifest.txt");validate_result_layout(spec,manifest);
        for (const auto &output : manifest.outputs) {
            auto result=reader.Query("SELECT * FROM read_parquet("+sql_string(output.path.string())+")");
            if (result->HasError()) result->ThrowError();
            while (auto chunk=result->Fetch()) for (d::idx_t i=0;i<chunk->size();++i) {
                std::string row;
                for (d::idx_t j=0;j<chunk->ColumnCount();++j) {if(j)row+='|';const auto value=chunk->GetValue(j,i);row+=value.IsNull()?"NULL":value.ToString();}
                rows.push_back(std::move(row));
            }
        }
    }
    std::sort(rows.begin(),rows.end());return rows;
}
// Execute immutable native artifacts only after the planning heap has closed.
struct NativeCheck {
    NativeRDDExecution execution;
    fs::path directory;
    std::optional<Rows> expected;
    size_t expected_size;
    const char *message;
};
void verify_native_checks(const std::vector<NativeCheck> &checks) {
    if (checks.empty()) return;
    const auto spill = checks.front().directory.string() + "-direct-worker-spill";
    auto instance = std::make_shared<DuckDBInstance>(spill, ExecutorResources{});
    auto database = fixture_planning_database();
    d::Connection reader(*database);
    for (const auto &value : checks) {
        const auto actual=worker_execute(value.execution,value.directory,instance,reader);
        check(value.expected ? actual==*value.expected : actual.size()==value.expected_size,value.message);
    }
}
LP source_only(Borrow<Session> session,const TableDefinition &fixed) {
    auto access=e::CurrentAccess::get();
    BoundRelation descriptor{9,"orders","o",fixed};descriptor.definition.files.clear();descriptor.definition.object_uris.clear();
    descriptor.definition.file_statistics.clear();descriptor.definition.file_row_groups.clear();
    using Capture=std::tuple<Borrow<SplitCounter>>;
    auto policy=NativeFixedSplitProvider::make(access,Capture{session->splits()},
        [](e::PlanningOwnerAccess &,const Capture &capture,p::SourcePartitionDomain domain) {
            ++std::get<0>(capture)->value;return p::fixed_source_domain_partitions(domain);
        });
    auto read=make_native_fixed_read_builder(access,{{"orders",fixed}},policy);
    return c::DataSourceRelation::create(access,make<NativeQueryTable>(descriptor,read));
}
void bad_external_contract(Borrow<e::SQLPlanningRDD> wrapper) {
    auto root=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
    auto captured=wrapper->sql_core()->captured_execution_conf_scope();auto compiled=compile_native_rdd_region(*root);
    const p::PlanIdentity identity{p::PlanId(90),0};const p::SessionId session(91);
    p::Columns inputs,outputs;
    for (const auto &attribute : root->scan_boundary()->output())
        inputs.push_back({p::ValueId(1+inputs.size()),attribute->name(),attribute->data_type(),attribute->nullable(),p::ValueRole::Business,{}});
    for (const auto &attribute : root->region()->output())
        outputs.push_back({p::ValueId(100+outputs.size()),attribute->name(),attribute->data_type(),attribute->nullable(),p::ValueRole::Business,{}});
    p::InputPort input;input.port=0;input.producer={p::NodeId(1),0};input.columns=inputs;
    for(size_t i=0;i<inputs.size();++i)input.bindings.push_back({uint32_t(i),uint32_t(i),inputs[i].value});
    p::NodeDescription node{p::NodeId(2),{input},{{0,p::DatasetId(2),outputs}},{},{}};
    std::vector<e::SparkPlan::Ptr> steps;
    for(auto physical=root->region();!cast<const e::datasources::v2::BatchScanExec>(physical);physical=physical->children()[0])steps.push_back(physical);
    std::reverse(steps.begin(),steps.end());p::LocalRegionSpec spec;
    for(const auto &step:steps) {
        const p::RegionRef ref{session,p::RegionId(1+spec.steps.size())};node.regions.push_back(ref);
        spec.steps.push_back({cast<const e::ProjectExec>(step)?p::LocalStepKind::Project:p::LocalStepKind::Filter,ref});
    }
    p::FragmentRequest request;request.identity=identity;request.session=session;request.kind=p::PhysicalNodeKind::PartitionLocal;
    request.node=node;request.selected_node=std::make_shared<p::PartitionLocalNode>(node,spec);request.output_schema=compiled.computation->fragment().output_schema;
    p::FragmentInput external;external.port=0;external.producer=input.producer;external.columns=inputs;external.source_columns=inputs;
    external.bindings=input.bindings;external.schema=root->source_rdd()->source_schema();request.inputs={external};
    auto check_bad=[&](p::FragmentRequest selected,const std::string &expected,bool called) {
        pc::PhysicalComputationPlan graph;graph.identity=identity;graph.session=session;graph.execution.result_stage=1;
        pc::PhysicalComputation body;body.id=1;body.request=std::move(selected);pc::ComputationPartition task;task.id=0;
        const auto part=std::dynamic_pointer_cast<const NativeSourceRDDPartition>(root->partitions()->front());
        const auto source_view=root->source_rdd();
        const auto source_partition=source_view->source_partitions()[0];
        const auto source=source_partition->input();
        check(part && part->index()==0 && source_view->partitions()->front()==root->partitions()->front(),
            "external-contract fixture lost its exact source partition identity");
        p::append_fixed_source_inputs(task.inputs,task.input_ports,{source->ranges(),source->definition().empty_source},
            source_partition->partition(),source->definition().parquet_read_schema,0);
        task.output_ports={{0,OutputLayout::Single,1,0,0}};body.partitions={task};graph.computations={body};int calls=0;
        rejects([&]{pc::lower_execution_regions(std::move(graph),{identity,session,{},{}},[&](const p::FragmentRequest &){
            ++calls;return p::EncodedPhysicalFragment{compiled.computation->fragment(),{{0,compiled.source_port}},compiled.computation};
        });},expected);
        check(bool(calls)==called,"selected Spec/external source validation ran at the wrong compilation boundary");
    };
    auto missing=request;missing.selected_node.reset();check_bad(missing,"requires its selected Spec",false);
    auto wrong_schema=request;wrong_schema.inputs[0].schema[0].id+=500;check_bad(wrong_schema,"factory changed input schema",true);
    auto mislabeled=request;mislabeled.kind=p::PhysicalNodeKind::Source;check_bad(mislabeled,"snapshot kind differs",false);
}
// A prepared-PP/EP contract fixture, deliberately bypassing Analyzer for the
// Union and its consumers. Analyzer may renew duplicate ExprIds; this case must
// exercise the real same-id common slots at the CLI cutoff itself.
void union_cutoff_ordinals(const Directory &directory,const TableDefinition &fixed, const fs::path &input_root) {
    std::vector<NativeCheck> checks;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread_context=util::ThreadContext::bind_root();
        test::initialize_planner_conf();

    auto session=make<Session>(directory.path/"union-cutoff-services");
    auto source_query=make<e::QueryExecution>(session,source_only(session,fixed));
    const auto source_wrapper=cast<e::SQLPlanningRDD>(source_query->to_rdd());
    const auto source=cast<NativeDataSourcePlanningRDD>(source_wrapper->sql_rdd());
    check(bool(source),"Union cutoff fixture lost its actual fixed-source RDD");
    auto captured=source_wrapper->sql_core()->captured_execution_conf_scope();
    const auto attributes=source->region()->output();
    auto repeated_node=make<e::ProjectExec>(e::ProjectExec::NamedList{attributes[0],attributes[0]},source->region());
    auto distinct_node=make<e::ProjectExec>(e::ProjectExec::NamedList{attributes[1],attributes[0]},source->region());
    auto repeated=session->native_backend()->project(repeated_node,source);
    auto distinct=session->native_backend()->project(distinct_node,source);
    auto union_node=make<e::UnionExec>(e::SparkPlan::Children{repeated_node,distinct_node});
    auto united=cast<NativeUnionPlanningRDD>(session->native_backend()->union_all(union_node,{repeated,distinct}));
    check(united && united->get_num_partitions()==source->get_num_partitions()*2,
        "Union cutoff changed the complete actual branch occurrence domain");
    const auto common=united->region()->output();
    check(common.size()==2 && common[0]->expr_id()==common[1]->expr_id() &&
        c::AttributeSeq(common).index_of(common[1]->expr_id())==0,
        "Union cutoff fixture lost the actual repeated ExprId/first-ordinal binding");
    auto common_wrapper=make<e::SQLPlanningRDD>(united,*session->conf());
    auto common_ep=lower_native_rdd_execution(common_wrapper,{p::PlanId(280),0},p::SessionId(281));
    check(common_ep.result.columns.size()==2 && common_ep.result.columns[0].value!=common_ep.result.columns[1].value,
        "Union common positions collapsed before the upper consumer");
    const auto input="read_parquet(["+sql_string((input_root/"a.parquet").string())+","+
        sql_string((input_root/"b.parquet").string())+","+sql_string((input_root/"a.parquet").string())+"])";
    auto expected=[&](const std::string &sql) {
        auto result=session->connection()->Query(sql);if(result->HasError())result->ThrowError();
        Rows rows;
        while(auto chunk=result->Fetch())for(d::idx_t row=0;row<chunk->size();++row) {
            const auto first=chunk->GetValue(0,row),second=chunk->GetValue(1,row);
            rows.push_back((first.IsNull()?"NULL":first.ToString())+std::string("|")+(second.IsNull()?"NULL":second.ToString()));
        }
        std::sort(rows.begin(),rows.end());return rows;
    };
    auto project_node=make<e::ProjectExec>(e::ProjectExec::NamedList{
        make<c::Alias>(common[1],"selected"),make<c::Alias>(common[0],"selected")},united->region());
    auto projected=session->native_backend()->project(project_node,united);
    auto projected_wrapper=make<e::SQLPlanningRDD>(projected,*session->conf());
    auto project_ep=lower_native_rdd_execution(projected_wrapper,{p::PlanId(282),0},p::SessionId(283));
    check(project_ep.query.stages.size()==1 && project_ep.query.stages[0].tasks.size()==size_t(united->get_num_partitions()) &&
        project_ep.result.columns.size()==2 && project_ep.result.columns[0].value==project_ep.result.columns[1].value &&
        project_ep.output_expr_ids[0]!=common[0]->expr_id() && project_ep.output_expr_ids[1]!=common[0]->expr_id() &&
        project_ep.public_schema.fields[0].name=="selected" && project_ep.public_schema.fields[1].name=="selected",
        "Union upper Project lost its actual output/provenance or added materialization");
    checks.push_back({project_ep,directory.path/"union-cutoff-project",expected(
        "SELECT key,key FROM "+input+" UNION ALL SELECT value,value FROM "+input),0,
        "Union upper Project did not bind repeated ExprId to the actual first common ordinal"});
    auto filter_node=make<e::FilterExec>(make<c::IsNull>(common[1]),united->region());
    auto filtered=session->native_backend()->filter(filter_node,united);
    auto filtered_wrapper=make<e::SQLPlanningRDD>(filtered,*session->conf());
    auto filter_ep=lower_native_rdd_execution(filtered_wrapper,{p::PlanId(284),0},p::SessionId(285));
    check(filter_ep.query.stages.size()==1 && filter_ep.query.stages[0].tasks.size()==size_t(united->get_num_partitions()) &&
        filter_ep.result.columns.size()==2 && filter_ep.result.columns[0].value!=filter_ep.result.columns[1].value &&
        filter_ep.output_expr_ids[0]==common[0]->expr_id() && filter_ep.output_expr_ids[1]==common[1]->expr_id(),
        "Union upper Filter collapsed positional outputs with the same ExprId");
    checks.push_back({filter_ep,directory.path/"union-cutoff-filter",expected(
        "SELECT key,key FROM "+input+" WHERE key IS NULL UNION ALL SELECT value,key FROM "+input+" WHERE value IS NULL"),0,
        "Union upper Filter changed first-ordinal predicate binding or a distinct common output slot"});

    });
    host.collect();
    host.close();
    verify_native_checks(checks);
}
// Exercise the production QE readiness gate as well as the already installed
// RDD/EP composition. Source-specific backend fixtures cannot detect a stale
// whole-query Scan/P/F whitelist in QueryExecution::to_rdd.
void sample_composition(const Directory &directory, const TableDefinition &fixed,
        const fs::path &input_root) {
    std::vector<NativeCheck> checks;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto root = util::ThreadContext::bind_root(); test::initialize_planner_conf();
        for (bool optional : {false,true}) for (double fraction : {0.0,0.5,1.0}) for (unsigned shape = 0; shape < 6; ++shape) {
            auto session = make<Session>(directory.path / ("sample-services-" + std::to_string(optional) + "-" + std::to_string(fraction) + "-" + std::to_string(shape)));
            if (!optional) session->disable_optional_preparations();
            auto input = source_only(session, fixed);
            auto sampled = make<c::Sample>(0.0, fraction, false, int64_t(123), input);
            LP logical = sampled;
            const auto sorted = [&](LP child) -> LP {
                const auto attributes = child->output();
                CatalystExpressionCompiler compiler(*session->connection(), c::AttributeSeq(attributes));
                return make<c::Sort>(c::SortOrder::Ordering{
                    compiler.bind_order(make<c::SortOrder>(attributes[0], c::SortDirection::descending(), c::NullOrdering::nulls_last())),
                    compiler.bind_order(make<c::SortOrder>(attributes[1], c::SortDirection::descending()))}, false, child);
            };
            if (shape == 1 || shape == 3 || shape == 5) logical = sorted(logical);
            if (shape == 5) logical = make<c::Project>(c::Project::ProjectList{
                logical->output()[0],logical->output()[1]}, logical);
            if (shape >= 2) logical = make<c::LocalLimit>(make<c::Literal>(d::Value::INTEGER(7)), logical);
            if (shape == 4) logical = sorted(logical);
            auto query = make<e::QueryExecution>(session, logical);
            auto execution = lower_native_rdd_execution(query->to_rdd(), {p::PlanId(900),0}, p::SessionId(901));
            check(execution.query.stages.size() == 1 && execution.query.stages[0].tasks.size() == 3,
                "Sample added a materialization Stage or changed fixed source partition count");
            size_t seen = 0;
            for (const auto &task : execution.query.stages[0].tasks) {
                const auto &fragment = plan_native_fragment(execution.query.stages[0],task);
                // Every fused variant must bind the sampler to the actual
                // logical Partition, independently of SourceSplit's ID.
                for (const auto &node : decode_native_region(fragment).nodes) if (is_native_sample(node.fragment)) {
                    check(node.partition_id == std::optional<uint32_t>(task.id), "Sample node lost its actual input Partition");
                    ++seen;
                }
            }
            check(seen == 3, "Sample EP omitted a partition-bound sampler");
            auto corrupt = decode_native_region(plan_native_fragment(execution.query.stages[0],execution.query.stages[0].tasks[0]));
            for (auto &node : corrupt.nodes) if (is_native_sample(node.fragment)) node.partition_id.reset();
            rejects([&] { make_native_region_base(corrupt,plan_native_fragment(execution.query.stages[0],
                execution.query.stages[0].tasks[0]).sources); }, "missing or foreign Partition");
            Rows expected;
            const auto paths = std::vector<std::filesystem::path>{input_root/"a.parquet",input_root/"b.parquet",input_root/"a.parquet"};
            for (size_t i = 0; i < paths.size(); ++i) {
                auto sql = "SELECT * FROM read_parquet(" + sql_string(paths[i].string()) + ")" +
                    (fraction == 0 ? " WHERE FALSE" : " USING SAMPLE bernoulli (" + std::to_string(fraction * 100) +
                        " PERCENT) REPEATABLE (" + std::to_string(123+i) + ")");
                const std::string ordering = " ORDER BY 1 DESC NULLS LAST,2 DESC";
                if (shape == 1 || shape == 3 || shape == 5) sql = "SELECT * FROM (" + sql + ")" + ordering;
                if (shape >= 2) sql = "SELECT * FROM (" + sql + ") LIMIT 7";
                if (shape == 4) sql = "SELECT * FROM (" + sql + ")" + ordering;
                auto result = session->connection()->Query(sql); if (result->HasError()) result->ThrowError();
                while (auto chunk = result->Fetch()) for (d::idx_t row = 0; row < chunk->size(); ++row) {
                    std::string line;
                    for (d::idx_t column = 0; column < chunk->ColumnCount(); ++column) {
                        if (column) line += '|'; const auto value = chunk->GetValue(column,row);
                        line += value.IsNull() ? "NULL" : value.ToString();
                    }
                    expected.push_back(std::move(line));
                }
            }
            std::sort(expected.begin(),expected.end());
            checks.push_back({execution,directory.path/("sample-first-"+std::to_string(checks.size())),expected,0,
                "Worker Sample differs from its partition-seeded native oracle"});
            checks.push_back({execution,directory.path/("sample-replay-"+std::to_string(checks.size())),expected,0,
                "Worker Sample replay changed after planning heap release"});
        }
    });
    host.collect(); host.close(); verify_native_checks(checks);
}
enum class SampleAggregatePart { Base, CountStar, CountValue, CountOther };

void prepare_sample_inputs(DuckDBExecutor &writer,const fs::path &root) {
    const auto null_file=root/"sample-null-values.parquet";
    const auto other_first=root/"other-a.parquet",other_second=root/"other-b.parquet",other_null=root/"other-null-values.parquet";
        writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT),(1,NULL),(1,NULL),(2,NULL))t(key,value)) TO "+
            sql_string(null_file.string())+" (FORMAT PARQUET)");
        writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT,1::BIGINT),(1,10,NULL),(1,10,2),"
            "(1,NULL,3),(2,20,NULL),(3,NULL,4),(4,30,NULL))t(key,value,other_value)) TO "+sql_string(other_first.string())+" (FORMAT PARQUET)");
        writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT,NULL::BIGINT),(1,10,5),"
            "(1,NULL,NULL),(2,20,6),(3,NULL,7),(4,30,NULL))t(key,value,other_value)) TO "+sql_string(other_second.string())+" (FORMAT PARQUET)");
        writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,NULL::BIGINT,1::BIGINT),(1,NULL,NULL),"
            "(1,NULL,2),(2,NULL,3))t(key,value,other_value)) TO "+sql_string(other_null.string())+" (FORMAT PARQUET)");
}

void sample_aggregate_composition(const Directory &directory, SampleAggregatePart part,test::SharedWorkerFixture *shared=nullptr) {
    using Clock = std::chrono::steady_clock;
    const bool timing = std::getenv("LEMO_SAMPLE_TIMING") && std::string(std::getenv("LEMO_SAMPLE_TIMING")) == "1";
    const auto now = [&] { return timing ? Clock::now() : Clock::time_point{}; };
    const auto seconds = [&](Clock::time_point start) {
        return timing ? std::chrono::duration<double>(Clock::now() - start).count() : 0.0;
    };
    const auto started = now();
    std::array<double, 2> profile_seconds{}, oracle_seconds{};
    std::array<size_t, 2> oracle_calls{};
    std::array<std::set<std::string>, 2> oracle_sqls;
    double coordinator_setup = 0, execution_seconds = 0, result_seconds = 0, coordinator_cleanup = 0;
    const auto forms = std::array<std::pair<unsigned, unsigned>, 4>{{{0,10}, {10,16}, {16,22}, {22,28}}};
    const auto [first_form, last_form] = forms.at(static_cast<size_t>(part));
    Directory input_directory=shared?Directory(shared->inputs):Directory();
    const auto fixed=shared?prepared_rdd_files(input_directory.path):files(input_directory);
    const auto null_file = input_directory.path/"sample-null-values.parquet";
    const auto other_first = input_directory.path/"other-a.parquet", other_second = input_directory.path/"other-b.parquet";
    const auto other_null = input_directory.path/"other-null-values.parquet";
    if(!shared) {
        DuckDBExecutor writer((input_directory.path/"null-writer").string());
        prepare_sample_inputs(writer,input_directory.path);
    }
    const auto null_fixed = discover_parquet_table({null_file,null_file,null_file});
    const auto other_fixed = discover_parquet_table({other_first,other_second,other_first});
    const auto other_null_fixed = discover_parquet_table({other_null,other_null,other_null});
    std::optional<size_t> distinct_replay, mixed_replay, column_replay, other_replay;
    e::PlanningHeapHost optional_host;
    e::PlanningHeapHost required_host;
    const auto input_seconds = seconds(started);
    const auto planning_started = now();
    const auto compile_profile = [&](bool optional) {
        const auto profile_started = now();
        const size_t profile = optional ? 1 : 0;
        std::vector<NativeCheck> checks;
        auto &host = optional ? optional_host : required_host;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto root = util::ThreadContext::bind_root();
            test::initialize_planner_conf();
            auto session = make<Session>(directory.path/(optional ? "sample-aggregate-optional" : "sample-aggregate-required"));
            session->set_fixture_call_site("sample_aggregate_composition part="
                + std::to_string(static_cast<unsigned>(part)) + " optional=" + std::to_string(optional));
            // These four groups are small-data semantic matrices, not partition-scale tests.
            session->set_fixture_shuffle_partitions(4);
            if (!optional) session->disable_optional_preparations();
            size_t scenario = (optional ? 28 * 3 : 0) + first_form * 3;
            // Forms 10..15 repeat the DISTINCT source shapes with one ordinary COUNT(*).
            // Forms 16..21 use one ordinary COUNT(value), preserving NULL-sensitive updates.
            // Forms 22..27 count another nullable column outside the dedup key tuple.
            for (unsigned form = first_form; form < last_form; ++form) for (double fraction : {0.0,0.5,1.0}) {
                const bool other_column = form >= 22;
                const bool column_count = form >= 16;
                const bool mixed = form >= 10;
                const unsigned shape = other_column ? form-18 : column_count ? form-12 : mixed ? form-6 : form;
                const bool distinct = shape >= 4, all_null = shape >= 8;
                const bool grouped = shape == 1 || (distinct && shape%2 == 1), zero_columns = shape == 2 || shape == 3;
                const bool empty_input = shape == 3 || shape == 6 || shape == 7;
                const auto number = scenario++;
                LP input = source_only(session,other_column ? (all_null ? other_null_fixed : other_fixed) : (all_null ? null_fixed : fixed));
                if (empty_input) {
                    CatalystExpressionCompiler compiler(*session->connection(), c::AttributeSeq(input->output()));
                    auto predicate = compiler.bind_comparison(make<c::LessThan>(input->output()[0],
                        make<c::Literal>(d::Value::BIGINT(-1))));
                    input = make<c::Filter>(predicate, input);
                }
                auto sampled = make<c::Sample>(0.0,fraction,false,int64_t(123),input);
                c::LogicalPlan::Expressions groups; c::Aggregate::AggregateList results;
                if (zero_columns) results.push_back(make<c::Alias>(bind_native_count_star(*session->connection())->to_aggregate_expression(),"n"));
                else if (distinct) {
                    if (grouped) { groups.push_back(sampled->output()[0]); results.push_back(sampled->output()[0]); }
                    auto call = make<c::AggregateExpression>(bind_native_count(*session->connection(),sampled->output()[1]),c::AggregateMode::Complete,true);
                    results.push_back(make<c::Alias>(call,"n"));
                    if (mixed) results.push_back(make<c::Alias>((column_count ?
                        bind_native_count(*session->connection(),sampled->output()[other_column ? 2 : 1]) :
                        bind_native_count_star(*session->connection()))->to_aggregate_expression(),"rows"));
                } else {
                    auto value = sampled->output()[1];
                    auto count = bind_native_count(*session->connection(),value)->to_aggregate_expression();
                    auto sum = bind_native_sum(*session->connection(),value)->to_aggregate_expression();
                    // Keep the native SUM state and publish a checked scalar at the Result boundary.
                    auto scalar_sum = CatalystExpressionCompiler(*session->connection(), c::AttributeSeq(sampled->output())).bind_cast(
                        make<c::Cast>(sum, d::LogicalType::BIGINT));
                    auto avg = bind_native_catalyst_aggregate(*session->connection(),"avg",{value})->to_aggregate_expression();
                    if (grouped) { groups.push_back(sampled->output()[0]); results.push_back(sampled->output()[0]); }
                    results.push_back(make<c::Alias>(count,"n")); results.push_back(make<c::Alias>(scalar_sum,"s")); results.push_back(make<c::Alias>(avg,"a"));
                }
                auto query = make<e::QueryExecution>(session,make<c::Aggregate>(groups,results,sampled));
                if (other_column) check(query->optimized_plan()->exists([&](const LP &node) {
                    const auto sample = cast<c::Sample>(node); if (!sample) return false;
                    bool has_value = false, has_other = false;
                    for (const auto &field : sample->output()) {
                        has_value |= field->expr_id() == sampled->output()[1]->expr_id();
                        has_other |= field->expr_id() == sampled->output()[2]->expr_id();
                    }
                    return has_value && has_other;
                }), "ColumnPruning dropped a required DISTINCT/ordinary COUNT column before Sample");
                if (zero_columns && !empty_input && optional && fraction == 0.5) {
                    auto public_zero = make<e::QueryExecution>(session,make<c::Project>(c::Project::ProjectList{},sampled));
                    rejects([&] { lower_native_rdd_execution(public_zero->to_rdd(),{p::PlanId(912),0},p::SessionId(913)); },
                        "zero-column public result");
                }
                if (zero_columns) check(query->optimized_plan()->exists([](const LP &node) {
                    const auto sample = cast<c::Sample>(node); return sample && sample->output().empty();
                }), "default ColumnPruning did not produce the zero-business Sample under COUNT(*)");
                size_t hashes = 0;
                query->executed_plan()->foreach([&](const e::SparkPlan::Ptr &node) {
                    if (cast<e::aggregate::HashAggregateExec>(node)) ++hashes;
                });
                check(hashes == (distinct ? 4U : 2U), "Sample aggregate did not preserve its actual key/count or ordinary phase chain");
                auto execution = lower_native_rdd_execution(query->to_rdd(),{p::PlanId(910),0},p::SessionId(911));
                for (const auto &stage : execution.query.stages)
                    check(stage.tasks.size() <= 4, "Sample semantic fixture exceeded its four-partition task budget");
                check(execution.query.stages.size() == (distinct ? 3U : 2U), "Sample aggregate lost a required Shuffle or added a Stage");
                size_t samplers = 0;
                for (const auto &stage : execution.query.stages) for (const auto &task : stage.tasks) {
                    const auto &fragment = plan_native_fragment(stage,task);
                    if (!is_native_region(fragment)) continue;
                    for (const auto &node : decode_native_region(fragment).nodes) if (is_native_sample(node.fragment)) {
                        ++samplers; const auto controls = decode_native_sample(node.fragment).sample;
                        check(stage.id != execution.query.result_stage && node.partition_id == std::optional<uint32_t>(task.id) &&
                            controls.seed == 123 && controls.partitions == 3 && controls.fraction == fraction,
                            "Sample aggregate rebound its seed to the reducer or Final recomputed sampling");
                    }
                }
                check(samplers == 3, "Sample aggregate omitted or duplicated a source-partition sampler");
                const auto oracle_started = now();
                std::string sampled_sql;
                const auto paths = other_column ? (all_null ? std::vector<fs::path>{other_null,other_null,other_null} :
                    std::vector<fs::path>{other_first,other_second,other_first}) : all_null ? std::vector<fs::path>{null_file,null_file,null_file} :
                    std::vector<fs::path>{input_directory.path/"a.parquet",input_directory.path/"b.parquet",input_directory.path/"a.parquet"};
                for (size_t i = 0; i < paths.size(); ++i) {
                    if (i) sampled_sql += " UNION ALL ";
                    sampled_sql += "(SELECT * FROM (SELECT * FROM read_parquet("+sql_string(paths[i].string())+")"+
                        (empty_input ? " WHERE key < -1" : "")+")"+
                        (fraction == 0 ? " WHERE FALSE" : " USING SAMPLE bernoulli ("+std::to_string(fraction*100)+
                            " PERCENT) REPEATABLE ("+std::to_string(123+i)+")")+")";
                }
                const auto expected_sql = "WITH sampled AS MATERIALIZED ("+sampled_sql+") SELECT "+
                    std::string(grouped ? "key," : "")+(zero_columns ? "count(*)" : distinct ? "count(DISTINCT value)" : "count(value),CAST(sum(value) AS BIGINT),avg(value)")+
                    (other_column ? ",count(other_value)" : column_count ? ",count(value)" : mixed ? ",count(*)" : "")+" FROM sampled"+(grouped ? " GROUP BY key" : "");
                if (timing) { ++oracle_calls[profile]; oracle_sqls[profile].insert(expected_sql); }
                auto expected = session->connection()->Query(expected_sql); if (expected->HasError()) expected->ThrowError();
                Rows rows;
                while (auto chunk = expected->Fetch()) for (d::idx_t row = 0; row < chunk->size(); ++row) {
                    std::string line;
                    for (d::idx_t col = 0; col < chunk->ColumnCount(); ++col) {
                        if (col) line += '|'; const auto cell = chunk->GetValue(col,row); line += cell.IsNull() ? "NULL" : cell.ToString();
                    }
                    rows.push_back(std::move(line));
                }
                std::sort(rows.begin(),rows.end());
                oracle_seconds[profile] += seconds(oracle_started);
                if (fraction == 0 || empty_input) check(grouped ? rows.empty() : rows == (mixed ? Rows{"0|0"} : (zero_columns || distinct) ? Rows{"0"} : Rows{"0|NULL|NULL"}),
                    "Sample zero-rate aggregate oracle changed grouped/global empty semantics");
                if (all_null && fraction == 1) {
                    if (other_column) check(rows == (grouped ? Rows{"1|0|3","2|0|3","NULL|0|3"} : Rows{"0|9"}),
                        "NULL DISTINCT values must not discard non-NULL ordinary COUNT inputs or groups");
                    else if (column_count) check(rows == (grouped ? Rows{"1|0|0","2|0|0","NULL|0|0"} : Rows{"0|0"}),
                        "all-NULL mixed argument COUNT must retain groups while both counts stay zero");
                    else if (mixed) check(rows == (grouped ? Rows{"1|0|6","2|0|3","NULL|0|3"} : Rows{"0|12"}),
                        "all-NULL mixed COUNT must retain groups and every original row occurrence");
                    else check(grouped ? rows.size() == 3 : rows == Rows{"0"},
                        "all-NULL DISTINCT source must retain its groups and return a global zero");
                }
                if (column_count && !all_null && !empty_input && fraction == 1) {
                    if (other_column) check(rows == (grouped ? Rows{"1|1|5","2|1|1","3|0|3","4|1|0","NULL|1|2"} : Rows{"3|11"}),
                        "different-column COUNT lost independent NULLs, repeated u inputs or the exact v key domain");
                    else check(rows == (grouped ? Rows{"1|0|0","2|1|3","3|1|1","NULL|2|3"} : Rows{"4|7"}),
                        "mixed COUNT(value) must ignore NULLs and preserve repeated non-NULL occurrences");
                }
                // Keep this fixture's existing timeout/resource contract: compile
                // the whole DISTINCT matrix, execute scope-representative cases.
                const bool execute_case = !distinct || (optional && shape <= 5) ||
                    (!optional && shape <= 5 && fraction == 0.5) || (optional && all_null && fraction == 1) ||
                    (!optional && (shape == 6 || shape == 7) && fraction == 0.5);
                if (!execute_case) continue;
                if (distinct && !grouped && !empty_input && !all_null && optional && fraction == 0.5)
                    (other_column ? other_replay : column_count ? column_replay : mixed ? mixed_replay : distinct_replay) = checks.size();
                checks.push_back({std::move(execution),directory.path/("sample-aggregate-run-"+std::to_string(number)),rows,0,
                    "Sample Hash Partial/Shuffle/Final differs from independently sampled DuckDB input"});
            }
        });
        profile_seconds[profile] = seconds(profile_started);
        return checks;
    };
    // These independent planning profiles fit the fixture's two reserved slots.
    // Preserve the order of dispatched checks and replay the same five plans.
    auto optional_checks = std::async(std::launch::async, [&] { return compile_profile(true); });
    auto checks = compile_profile(false);
    auto optional = optional_checks.get();
    const auto planning_seconds = seconds(planning_started);
    const auto workers_started = now();
    for (auto *index : {&distinct_replay, &mixed_replay, &column_replay, &other_replay}) {
        if (*index) **index += checks.size();
    }
    checks.insert(checks.end(), std::make_move_iterator(optional.begin()), std::make_move_iterator(optional.end()));
    std::unique_ptr<test::FixtureWorkers> owned_workers;
    if(!shared)owned_workers=std::make_unique<test::FixtureWorkers>(directory.path);
    const auto workers=shared?shared->endpoints():owned_workers->endpoints();
    d::DuckDB database(nullptr); d::Connection reader(database);
    std::vector<size_t> replay;
    if (part == SampleAggregatePart::Base) {
        replay.push_back(7);
        check(distinct_replay.has_value(), "positive-rate Sample DISTINCT replay case was not prepared");
        replay.push_back(*distinct_replay);
    } else {
        const auto index = part == SampleAggregatePart::CountStar ? mixed_replay :
            part == SampleAggregatePart::CountValue ? column_replay : other_replay;
        check(index.has_value(), "positive-rate Sample mixed COUNT replay case was not prepared");
        replay.push_back(*index);
    }
    const auto worker_setup_seconds = seconds(workers_started);
    for (size_t iteration = 0; iteration < checks.size() + replay.size(); ++iteration) {
        const auto &entry = checks.at(iteration < checks.size() ? iteration : replay.at(iteration - checks.size()));
        auto phase_started = now();
        {
        test::RegisteredCoordinator coordinator(entry.directory/std::to_string(iteration),{workers[0],workers[1]});
        coordinator_setup += seconds(phase_started);
        phase_started = now();
        const auto result_path = coordinator.execute(entry.execution.query);
        execution_seconds += seconds(phase_started);
        phase_started = now();
        auto result = reader.Query("SELECT * FROM read_parquet("+sql_string(result_path.string())+")");
        if (result->HasError()) result->ThrowError();
        Rows actual;
        while (auto chunk = result->Fetch()) for (d::idx_t row = 0; row < chunk->size(); ++row) {
            std::string line;
            for (d::idx_t col = 0; col < chunk->ColumnCount(); ++col) {
                if (col) line += '|'; const auto cell = chunk->GetValue(col,row); line += cell.IsNull() ? "NULL" : cell.ToString();
            }
            actual.push_back(std::move(line));
        }
        std::sort(actual.begin(),actual.end()); check(entry.expected && actual == *entry.expected,entry.message);
        result_seconds += seconds(phase_started);
        phase_started = now();
        }
        coordinator_cleanup += seconds(phase_started);
    }
    // The adaptive observers own dispatcher leases until the last replay.
    const auto cleanup_started = now();
    checks.clear();
    optional.clear();
    optional_host.collect();
    required_host.collect();
    optional_host.close();
    required_host.close();
    input_directory.success = true;
    if (timing) {
        std::cerr << "SAMPLE_TIMING part=" << static_cast<unsigned>(part)
            << " input=" << input_seconds << " planning_wall=" << planning_seconds
            << " worker_setup=" << worker_setup_seconds << " coordinator_setup=" << coordinator_setup
            << " execution=" << execution_seconds << " result=" << result_seconds
            << " coordinator_cleanup=" << coordinator_cleanup << " planning_cleanup=" << seconds(cleanup_started)
            << " measured_wall=" << seconds(started) << '\n';
        // Profiles overlap: their totals and oracle intervals must not be added to wall time.
        for (size_t profile = 0; profile < 2; ++profile)
            std::cerr << "SAMPLE_PROFILE optional=" << profile << " total=" << profile_seconds[profile]
                << " oracle=" << oracle_seconds[profile] << " oracle_calls=" << oracle_calls[profile]
                << " oracle_unique_sql=" << oracle_sqls[profile].size() << '\n';
    }
}

void basic_composition(const Directory &directory, const TableDefinition &fixed) {
    std::vector<NativeCheck> checks;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_context = util::ThreadContext::bind_root();
        test::initialize_planner_conf();
        for (bool optional : {true, false}) {
            auto session = make<Session>(directory.path / (optional ? "composition-on" : "composition-off"));
            if (!optional) session->disable_optional_preparations();
            // Retain the nested partition boundaries being tested. Mandatory
            // preparation/requirements and the actual Analyzer remain installed.
            auto excluded = session->conf()->optimizer_excluded_rules().value_or("");
            excluded += ",org.apache.spark.sql.catalyst.optimizer.CollapseRepartition";
            excluded += ",org.apache.spark.sql.catalyst.optimizer.LimitPushDown";
            session->conf()->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
            for (unsigned shape = 0; shape < 9; ++shape) {
                LP logical = make<c::Union>(make<c::Range>(0, 6, 1, 2),
                    make<c::Repartition>(2, false, make<c::Range>(10, 18, 1, 3)));
                logical = make<c::Repartition>(shape == 3 ? 1 : 2, false, logical);
                size_t expected_rows = 14;
                size_t expected_partitions = shape == 3 ? 1 : 2;
                if (shape == 1) {
                    CatalystExpressionCompiler compiler(*session->connection(), c::AttributeSeq(logical->output()));
                    auto order = compiler.bind_order(make<c::SortOrder>(logical->output()[0], c::SortDirection::descending()));
                    logical = make<c::Sort>(c::SortOrder::Ordering{order}, false, logical);
                } else if (shape == 2) {
                    logical = make<c::LocalLimit>(make<c::Literal>(d::Value::INTEGER(1)), logical);
                    expected_rows = 2; // One row per completed Coalesce group, not per original slice.
                } else if (shape == 3) {
                    logical = make<c::GlobalLimit>(make<c::Literal>(d::Value::INTEGER(1)), logical);
                    expected_rows = 1;
                } else if (shape == 4) {
                    logical = make<c::Repartition>(1, true, logical);
                    expected_partitions = 1;
                } else if (shape == 5 || shape == 6) {
                    logical = make<c::Repartition>(shape == 5 ? 2 : 1, false, make<c::Range>(0, 0, 1, 3));
                    expected_partitions = shape == 5 ? 0 : 1;
                    expected_rows = 0;
                } else if (shape == 7) {
                    auto tuples = make<c::Union>(make<c::OneRowRelation>(), make<c::OneRowRelation>());
                    auto grouped = make<c::Repartition>(1, false, tuples);
                    logical = make<c::Project>(c::Project::ProjectList{
                        make<c::Alias>(make<c::Literal>(d::Value::INTEGER(7)), "value")}, grouped);
                    expected_rows = 2; expected_partitions = 1;
                } else if (shape == 8) {
                    auto source = source_only(session, fixed);
                    auto key = make<c::Project>(c::Project::ProjectList{source->output()[0]}, source);
                    logical = make<c::Repartition>(2, false,
                        make<c::Union>(key, make<c::Range>(0, 6, 1, 2)));
                    // main() writes 5000 rows into every fixed file occurrence.
                    expected_rows = fixed.files.size() * 5000 + 6;
                }
                auto query = make<e::QueryExecution>(session, logical);
                auto wrapper = cast<e::SQLPlanningRDD>(query->to_rdd());
                auto root = cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
                check(root && root->get_num_partitions() == int32_t(expected_partitions),
                    "QE composition changed the actual completed partition domain");
                if (shape < 4 || shape == 8) {
                    check(root->region()->exists([](const e::SparkPlan::Ptr &node) {
                        return bool(cast<e::UnionExec>(node));
                    }) && root->region()->exists([](const e::SparkPlan::Ptr &node) {
                        return bool(cast<e::CoalesceExec>(node));
                    }), "QE composition fixture lost its Union/Coalesce boundary");
                }
                const auto identity = uint64_t(600 + shape + (optional ? 0 : 20));
                auto compiled = lower_native_rdd_execution(wrapper, {p::PlanId(identity), 0}, p::SessionId(identity + 100));
                const size_t expected_stages = shape == 4 ? 2 : 1;
                check(compiled.query.validation && validate_plan(compiled.query).size() == expected_stages,
                    "QE composition did not produce a validated native execution graph");
                if (shape == 4) {
                    check(compiled.query.stages.size() == 2 && compiled.query.stages.back().tasks.size() == 1,
                        "Union/Coalesce Single Exchange lost its actual map/reducer domain");
                    continue; // Shuffle runtime coverage stays in the existing registered cluster fixtures.
                }
                check(compiled.query.stages.size() == 1 &&
                    compiled.query.stages.front().tasks.size() == expected_partitions &&
                    compiled.query.stages.front().exchanges.empty(),
                    "narrow Union/Coalesce composition introduced materialization or changed group Tasks");
                std::optional<Rows> expected;
                if (shape == 0 || shape == 1) {
                    expected.emplace();
                    for (int64_t value = 0; value < 6; ++value) expected->push_back(std::to_string(value));
                    for (int64_t value = 10; value < 18; ++value) expected->push_back(std::to_string(value));
                    std::sort(expected->begin(), expected->end());
                } else if (shape == 8) {
                    expected.emplace();
                    for (const int file : {0,1,0}) for (int64_t row=0;row<5000;++row)
                        expected->push_back(row%17 ? std::to_string(row+file*5000) : "NULL");
                    for (int64_t value=0;value<6;++value) expected->push_back(std::to_string(value));
                    std::sort(expected->begin(),expected->end());
                } else if (shape == 7) expected = Rows{"7", "7"};
                checks.push_back({std::move(compiled), directory.path / ("composition-" + std::to_string(identity)),
                    std::move(expected), expected_rows, "completed Union/Coalesce composition changed its row domain"});
            }
        }
    });
    host.collect(); host.close();
    verify_native_checks(checks);
}
void expand_composition(const Directory &directory) {
    const auto file = directory.path / "expand-composition.parquet";
    DuckDBExecutor writer((directory.path / "expand-composition-writer").string());
    writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT),(2),(2),(1),(7))t(value)) TO " +
        sql_string(file.string()) + " (FORMAT PARQUET)");
    const auto fixed = discover_parquet_table({file});
    std::vector<NativeCheck> checks;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_context = util::ThreadContext::bind_root();
        test::initialize_planner_conf();
        for (bool optional : {true, false}) {
            auto session = make<Session>(directory.path / (optional ? "expand-on" : "expand-off"), 3);
            session->set_fixture_call_site("expand_composition optional=" + std::to_string(optional));
            if (!optional) session->disable_optional_preparations();
            auto excluded = session->conf()->optimizer_excluded_rules().value_or("");
            for (const auto *rule : {"CollapseRepartition", "LimitPushDown", "EliminateLimits",
                    "PropagateEmptyRelation", "PruneFilters", "ConvertToLocalRelation"})
                excluded += std::string(",org.apache.spark.sql.catalyst.optimizer.") + rule;
            const auto local_input = [&]() -> LP {
                auto owner = session->connection_owner();
                auto result = owner.get()->Query("SELECT * FROM (VALUES (NULL::BIGINT),(2),(2),(1),(7))t(value)");
                if (result->HasError()) result->ThrowError();
                std::vector<d::unique_ptr<d::DataChunk>> chunks;
                std::vector<std::reference_wrapper<d::DataChunk>> references;
                while (auto chunk = result->Fetch()) chunks.push_back(std::move(chunk));
                for (auto &chunk : chunks) references.emplace_back(*chunk);
                auto data = std::make_shared<NativeLocalRelationData>(owner, result->GetTypes(), references);
                return make<c::LocalRelation>(c::LogicalPlan::Attributes{
                    make<c::AttributeReference>("value", d::LogicalType::BIGINT, true)}, catalyst_local_relation_data(data));
            };
            // The default conversion can materialize a zero-field local
            // input. Preserve its row multiplicity through Expand.
            for (bool count_star : {false, true}) {
                LP logical = make<c::Expand>(c::Expand::Projections(2), c::LogicalPlan::Attributes{}, local_input());
                if (count_star) {
                    auto count = bind_native_count_star(*session->connection())->to_aggregate_expression();
                    logical = make<c::Aggregate>(c::LogicalPlan::Expressions{}, c::Aggregate::AggregateList{
                        make<c::Alias>(count, "rows")}, logical);
                } else {
                    logical = make<c::Project>(c::Project::ProjectList{
                        make<c::Alias>(make<c::Literal>(d::Value::BIGINT(7)), "value")}, logical);
                }
                auto query = make<e::QueryExecution>(session, logical);
                check(query->optimized_plan()->exists([](const LP &node) {
                    const auto local = cast<c::LocalRelation>(node);
                    return local && local->output().empty() && local->data() && local->data()->row_count() == 5;
                }), "default optimizer lost the five-row zero-column LocalRelation");
                auto wrapper = cast<e::SQLPlanningRDD>(query->to_rdd());
                const auto number = uint64_t(1300 + (optional ? 0 : 10) + (count_star ? 1 : 0));
                auto compiled = lower_native_rdd_execution(wrapper, {p::PlanId(number), 0}, p::SessionId(number + 200));
                const bool has_expand = std::any_of(compiled.query.stages.begin(), compiled.query.stages.end(), [](const auto &stage) {
                    if (!stage.native_fragment) return false;
                    if (stage.native_fragment->format_version == 82) return true;
                    if (!is_native_region(*stage.native_fragment)) return false;
                    const auto region = decode_native_region(*stage.native_fragment);
                    return std::any_of(region.nodes.begin(), region.nodes.end(), [](const auto &node) {
                        return node.fragment.format_version == 82;
                    });
                });
                const auto expected_stages = count_star ? 2U : 1U;
                if (!compiled.query.validation || validate_plan(compiled.query).size() != expected_stages || !has_expand)
                    throw std::runtime_error("default zero-field LocalRelation lost actual Expand execution: count=" +
                        std::to_string(count_star) + " stages=" + std::to_string(compiled.query.stages.size()));
                Rows expected = count_star ? Rows{"10"} : Rows(10, "7");
                checks.push_back({std::move(compiled), directory.path / ("expand-default-local-" + std::to_string(number)),
                    std::move(expected), 0, "default LocalRelation zero-field fallback changed multiplicity"});
            }
            session->conf()->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
            for (unsigned source = 0; source < 8; ++source) for (unsigned consumer = 0; consumer < 10; ++consumer) {
                LP seed = make<c::Range>(0, 6, 1, 3);
                Rows seed_rows{"0", "1", "2", "3", "4", "5"};
                size_t partitions = 3;
                if (source == 1) {
                    seed = local_input(); seed_rows = {"NULL", "2", "2", "1", "7"};
                } else if (source == 2) {
                    seed = make<c::OneRowRelation>(); seed_rows = {"7"}; partitions = 1;
                } else if (source == 3) {
                    seed = make<c::Range>(0, 0, 1, 3); seed_rows.clear(); partitions = 0;
                } else if (source == 4 || source == 7) {
                    seed = source_only(session, fixed); seed_rows = {"NULL", "2", "2", "1", "7"}; partitions = 1;
                    if (source == 7) {
                        seed = make<c::Filter>(c::Literal::false_literal(), seed); seed_rows.clear();
                    }
                } else if (source == 5) {
                    seed = make<c::Repartition>(2, false, make<c::Union>(seed, local_input())); partitions = 2;
                    seed_rows.insert(seed_rows.end(), {"NULL", "2", "2", "1", "7"});
                } else if (source == 6) {
                    seed = make<c::LocalRelation>(c::LogicalPlan::Attributes{
                        make<c::AttributeReference>("value", d::LogicalType::BIGINT, true)});
                    seed_rows.clear(); partitions = 0;
                }
                const auto key = make<c::AttributeReference>("expanded", d::LogicalType::BIGINT, true);
                const auto value = seed->output().empty() ? c::Expression::Ptr(make<c::Literal>(d::Value::BIGINT(7))) :
                    c::Expression::Ptr(seed->output()[0]);
                const bool zero_business = consumer == 7 || consumer == 9;
                c::Expand::Projections projections = zero_business ? c::Expand::Projections(2) :
                    c::Expand::Projections{{value}, {make<c::Literal>(d::Value(d::LogicalType::BIGINT))}};
                LP logical = make<c::Expand>(std::move(projections), zero_business ? c::LogicalPlan::Attributes{} :
                    c::LogicalPlan::Attributes{key}, seed);
                Rows expected_rows = seed_rows;
                expected_rows.insert(expected_rows.end(), seed_rows.size(), "NULL");
                size_t expected_count = expected_rows.size();
                bool exact_rows = true;
                if (consumer == 1) {
                    logical = make<c::Filter>(make<c::IsNotNull>(key), logical);
                    logical = make<c::Project>(c::Project::ProjectList{
                        make<c::Alias>(key, "duplicate"), make<c::Alias>(key, "duplicate")}, logical);
                    expected_rows.clear();
                    for (const auto &cell : seed_rows) if (cell != "NULL") expected_rows.push_back(cell + '|' + cell);
                    expected_count = expected_rows.size();
                } else if (consumer == 2 || consumer == 8) {
                    if (consumer == 8) {
                        CatalystExpressionCompiler compiler(*session->connection(), c::AttributeSeq(logical->output()));
                        logical = make<c::Sort>(c::SortOrder::Ordering{compiler.bind_order(
                            make<c::SortOrder>(key, c::SortDirection::descending(), c::NullOrdering::nulls_last()))}, false, logical);
                    }
                    logical = make<c::LocalLimit>(make<c::Literal>(d::Value::INTEGER(1)), logical);
                    expected_count = seed_rows.empty() ? 0 : partitions; exact_rows = false;
                } else if (consumer == 3) {
                    CatalystExpressionCompiler compiler(*session->connection(), c::AttributeSeq(logical->output()));
                    logical = make<c::Sort>(c::SortOrder::Ordering{compiler.bind_order(
                        make<c::SortOrder>(key, c::SortDirection::descending(), c::NullOrdering::nulls_last()))}, false, logical);
                } else if (consumer == 4) {
                    logical = make<c::GlobalLimit>(make<c::Literal>(d::Value::INTEGER(1)), logical);
                    expected_count = seed_rows.empty() ? 0 : 1; exact_rows = false;
                } else if (consumer == 5) {
                    logical = make<c::Repartition>(1, true, logical);
                } else if (consumer == 6) {
                    logical = make<c::RepartitionByExpression>(c::LogicalPlan::Expressions{key}, logical, 2);
                } else if (zero_business) {
                    if (consumer == 9) {
                        logical = make<c::LocalLimit>(make<c::Literal>(d::Value::INTEGER(1)), logical);
                        expected_count = seed_rows.empty() ? 0 : partitions;
                    }
                    logical = make<c::Project>(c::Project::ProjectList{
                        make<c::Alias>(make<c::Literal>(d::Value::BIGINT(7)), "value")}, logical);
                    expected_rows.assign(expected_count, "7");
                }
                auto query = make<e::QueryExecution>(session, logical);
                auto wrapper = cast<e::SQLPlanningRDD>(query->to_rdd());
                auto root = cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
                const auto find_expand = [&](const auto &self, NativeBatchPlanningRDD::Ptr input) -> Borrow<NativeNarrowPlanningRDD> {
                    if (cast<e::ExpandExec>(input->region())) return cast<NativeNarrowPlanningRDD>(input);
                    for (auto child : input->inputs()) if (auto found = self(self, cast<NativeBatchPlanningRDD>(child))) return found;
                    return {};
                };
                const auto actual = find_expand(find_expand, root);
                check(actual && actual->get_num_partitions() == int32_t(partitions) &&
                    *actual->partitions() == *actual->parent()->partitions() && !actual->partitioner() &&
                    actual->region()->output_partitioning()->num_partitions() == 0 && actual->region()->output_ordering().empty(),
                    "Expand changed its real seed partitions or inherited unproved Hash/ordering");
                const auto number = uint64_t(1000 + source * 10 + consumer + (optional ? 0 : 100));
                auto compiled = lower_native_rdd_execution(wrapper, {p::PlanId(number), 0}, p::SessionId(number + 200));
                const bool shuffle = consumer >= 4 && consumer <= 6;
                const auto expected_stages = shuffle ? 2U : 1U;
                const auto expected_tasks = shuffle ? (consumer == 6 ? 2U : 1U) : partitions;
                if (!compiled.query.validation || validate_plan(compiled.query).size() != expected_stages ||
                        compiled.query.stages.size() != expected_stages ||
                        compiled.query.stages.back().tasks.size() != expected_tasks)
                    throw std::runtime_error("Expand composition changed its graph: source=" + std::to_string(source) +
                        " consumer=" + std::to_string(consumer) + " optional=" + std::to_string(optional) +
                        " stages=" + std::to_string(compiled.query.stages.size()) +
                        " result_tasks=" + std::to_string(compiled.query.stages.back().tasks.size()));
                // Preserve this existing fixture's 120-second budget: every
                // source/consumer/options combination lowers and validates;
                // execute representatives for each seed, consumer, empty and
                // zero-business family instead of 48 repeated cluster jobs.
                const bool execute_case = optional ? (source == 0 || consumer == 0 || consumer == 7 ||
                    (source == 3 && (consumer == 4 || consumer == 6)) || (source == 7 && consumer == 2)) :
                    (source == 0 && (consumer == 2 || consumer == 6 || consumer == 7 || consumer == 9));
                if (!execute_case) continue;
                if (exact_rows) std::sort(expected_rows.begin(), expected_rows.end());
                checks.push_back({std::move(compiled), directory.path / ("expand-composition-" + std::to_string(number)),
                    exact_rows ? std::optional<Rows>(std::move(expected_rows)) : std::nullopt, expected_count,
                    "Expand composition changed NULL/duplicate rows, multiplication or per-partition slicing"});
            }
        }
    });
    host.collect(); host.close();
    WorkerServer first({"127.0.0.1", 0}, "127.0.0.1", directory.path / "expand-composition-worker-a"); first.start();
    WorkerServer second({"127.0.0.1", 0}, "127.0.0.1", directory.path / "expand-composition-worker-b"); second.start();
    auto database = fixture_planning_database();
    d::Connection reader(*database);
    const auto instance = std::make_shared<DuckDBInstance>((directory.path/"expand-direct-worker-spill").string(), ExecutorResources{});
    for (const auto &entry : checks) {
        Rows actual;
        if (entry.execution.query.stages.size() == 1) actual = worker_execute(entry.execution, entry.directory, instance, reader);
        else {
            test::RegisteredCoordinator coordinator(entry.directory, {first.endpoint(), second.endpoint()});
            const auto path = coordinator.execute(entry.execution.query);
            auto result = reader.Query("SELECT * FROM read_parquet(" + sql_string(path.string()) + ")");
            if (result->HasError()) result->ThrowError();
            while (auto chunk = result->Fetch()) for (d::idx_t row = 0; row < chunk->size(); ++row)
                actual.push_back(chunk->GetValue(0, row).IsNull() ? "NULL" : chunk->GetValue(0, row).ToString());
            std::sort(actual.begin(), actual.end());
        }
        check(entry.expected ? actual == *entry.expected : actual.size() == entry.expected_size, entry.message);
    }
}
void metrics_completion(const Directory &directory) {
    std::optional<NativeRDDExecution> compiled;
    std::optional<CompiledQuery> variant_plan;
    NativeJobCompilation::MetricsPreparation captured_metrics;
    e::AggregatingAccumulator::NativePtr original;
    Directory input_directory;
    const auto fixed = files(input_directory);
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &) {
        auto thread = util::ThreadContext::bind_root(); test::initialize_planner_conf();
        auto session = make<Session>(directory.path / "metrics-services");
        auto input = session->read(fixed);
        auto connection = session->connection_owner();
        auto count = bind_native_count_star(*connection.get())->to_aggregate_expression();
        auto sum = bind_native_sum(*connection.get(), input->output()[0])->to_aggregate_expression();
        auto avg = bind_native_catalyst_aggregate(*connection.get(), "avg", {input->output()[0]})->to_aggregate_expression();
        auto logical = make<c::CollectMetrics>("observed", c::CollectMetrics::Metrics{
            make<c::Alias>(count, "n"), make<c::Alias>(sum, "sum"), make<c::Alias>(avg, "avg")}, input, 27);
        auto query = make<e::QueryExecution>(session, logical);
        auto wrapper = cast<e::SQLPlanningRDD>(query->to_rdd());
        auto physical = cast<e::CollectMetricsExec>(query->executed_plan());
        check(bool(physical), "logical CollectMetrics did not reach its actual physical node");
        original = physical->accumulator();
        compiled = lower_native_rdd_execution(wrapper, {p::PlanId(188), 0}, p::SessionId(189));
        // Only the variant contains metrics; both saved bases deliberately
        // describe the metric-free version. A stale hint must not hide the
        // variant's authentic original accumulator during Job capture.
        auto variant_query = compiled->query;
        for (auto &stage : variant_query.stages) {
            const auto measured = stage.native_fragment.value();
            stage.native_fragment = strip_task_metrics(measured);
            stage.native_variants = {measured};
            const auto empty = make_task_computation_base(*stage.native_fragment);
            stage.checked_computations = {empty, empty};
            for (auto &task : stage.tasks) task.native_variant = 1;
        }
        PlanValidationReuse reuse;
        validate_plan_reusing(variant_query, compiled->query.validation, variant_query.validation, reuse);
        const auto checked = make_plan_snapshot_from_validation(variant_query, "variant-metrics", variant_query.validation);
        for (const auto &stage : checked->plan().stages) {
            check(checked->task_base(stage.id, 0)->computation()->metrics().empty() &&
                !checked->task_base(stage.id, 1)->computation()->metrics().empty() &&
                native_job_detail::stage_has_metrics(*checked, stage),
                "validated variant-only metrics were hidden by the template or stale hints");
        }
        const auto recaptured = capture_native_job_compilation(wrapper->sql_core(), variant_query, {}, {});
        captured_metrics = recaptured->make_metrics_completion();
        variant_query.native_job = recaptured;
        variant_query.adaptive.reset(); // This case exercises the fixed variant, without an AQE policy.
        variant_plan = std::move(variant_query);
    });
    host.collect(); host.close();
    const auto &stage = compiled->query.stages.front();
    check(bool(captured_metrics), "variant capture retained its original metric completion adapter");
    for (const auto &task : stage.tasks) {
        auto spec = plan_task_spec(compiled->query, stage, task, {"metrics-local", stage.id, task.id, 0},
            directory.path / "metrics-local" / std::to_string(task.id));
        check(required_task_protocol(spec) == lemo::current_task_protocol && !task_protocol_compatible(spec, lemo::current_task_protocol + 1), "old Worker admitted metric computation");
        const auto decoded = decode_task_spec(encode_task_spec(spec));
        check(same_native_task_fragment(*task_native_fragment(spec), *task_native_fragment(decoded)), "Task lost metric definition");
        auto base = make_task_computation_base(*task_native_fragment(spec));
        const auto restored = protobuf::definition_from_wire(protobuf::definition_to_wire(*base));
        check(same_native_task_fragment(base->fragment(), restored->fragment()), "protobuf lost frozen metric binding");
        fs::create_directories(spec.output_directory.parent_path()); execute_task(spec);
        auto result = read_result_manifest(spec.output_directory / "manifest.txt");
        validate_result_layout(spec, result);
        const auto legacy = decode_result_manifest(encode_result_manifest(result));
        const auto wire = protobuf::from_wire(protobuf::to_wire(result));
        check(!result.metrics.empty() && legacy.metrics.size() == result.metrics.size() && wire.metrics.size() == result.metrics.size(),
            "result transport lost metric states");
        check(captured_metrics(spec, result, true)(), "metric completion did not commit");
        const auto before = original->value()->GetValue(0, 0).ToString();
        check(captured_metrics(spec, result, true)() && original->value()->GetValue(0, 0).ToString() == before,
            "duplicate result receipt appended metrics");
        ++spec.identity.attempt_id; result.identity = spec.identity;
        check(captured_metrics(spec, result, true)() && original->value()->GetValue(0, 0).ToString() == before,
            "ResultTask recomputation appended an already finished output");
        auto bad = result; bad.metrics[0].definition = std::string(64, 'f');
        rejects([&] { validate_result_layout(spec, bad); }, "unknown or duplicate");
        bad = result; bad.metrics[0].zero = false; bad.metrics[0].path.clear();
        rejects([&] { validate_result_layout(spec, bad); }, "invalid Task metric state file");
        bad = result; bad.metrics.clear();
        rejects([&] { validate_result_layout(spec, bad); }, "missing Task metric completion receipt");
    }
    auto value = original->value();
    check(value->GetValue(0, 0).ToString() == "6" && value->GetValue(1, 0).ToString() == "90" &&
        value->GetValue(2, 0).GetValue<double>() == 22.5, "completed NULL/duplicate input metrics differ from fixed row bag");
    // A successful non-Result recomputation appends; repeated delivery does not.
    original->reset(); e::MetricsCompletion maps({original});
    const auto &task = stage.tasks.front();
    auto spec = plan_task_spec(compiled->query, stage, task, {"metrics-local", stage.id, task.id, 0},
        directory.path / "metrics-local" / std::to_string(task.id));
    auto result = read_result_manifest(spec.output_directory / "manifest.txt");
    check(maps.prepare(spec, result, false)(), "map metrics did not commit");
    const auto n = original->value()->GetValue(0, 0).GetValue<int64_t>();
    ++spec.identity.attempt_id; result.identity = spec.identity;
    check(maps.prepare(spec, result, false)() && maps.prepare(spec, result, false)() &&
        original->value()->GetValue(0, 0).GetValue<int64_t>() == 2 * n, "map recomputation or duplicate delivery changed source count policy");
    original->reset();
    WorkerServer worker({"127.0.0.1", 0}, "127.0.0.1", directory.path / "metrics-worker"); worker.start();
    {
        auto missing = *variant_plan;
        auto native = std::make_shared<NativeJobCompilation>(*missing.native_job);
        native->make_metrics_completion = {};
        missing.native_job = std::move(native);
        test::RegisteredCoordinator rejected(directory.path / "metrics-missing-adapter", {worker.endpoint()});
        rejects([&] { rejected.execute(missing); }, "completion adapter");
    }
    test::RegisteredCoordinator coordinator(directory.path / "metrics-network", {worker.endpoint()});
    const auto path = coordinator.execute(*variant_plan);
    DuckDBExecutor reader((directory.path / "metrics-reader").string());
    check(reader.query("SELECT * FROM read_parquet(" + sql_string(path.string()) + ")").rows == 6,
        "metrics changed remote business row count");
    value = original->value();
    check(value->GetValue(0, 0).ToString() == "6" && value->GetValue(1, 0).ToString() == "90" &&
        value->GetValue(2, 0).GetValue<double>() == 22.5, "registered Worker metric completion lost native state");
    input_directory.success = true;
}

void generate_output_rows_metrics(const Directory &directory, const std::vector<Endpoint> &workers,
        bool positional=false, bool map_input=false, bool inline_input=false, bool stack_input=false,
        test::SharedWorkerFixture *shared=nullptr) {
    Directory inputs=shared?Directory(shared->inputs):Directory();
    const auto fixed=shared?prepared_rdd_files(inputs.path):files(inputs); // a/b/a, six rows after the real key filter.
    const std::string family = stack_input ? "stack-generate-metrics-" :
        inline_input ? "inline-generate-metrics-" : map_input ?
        (positional ? "map-posgenerate-metrics-" : "map-generate-metrics-") :
        (positional ? "posgenerate-metrics-" : "generate-metrics-");
    struct Scenario { bool fixed_array; int shape; bool outer; int local_bound; };
    std::vector<Scenario> scenarios;
    for (bool fixed_array : {false, true}) for (int shape = 0; shape < (stack_input ? 4 : inline_input ? 5 : 3); ++shape)
        for (bool outer : {false, true}) for (int local_bound : {-1, 0, 1}) {
            if (((map_input || stack_input) && fixed_array) || (fixed_array && shape == 1) ||
                (local_bound >= 0 && (fixed_array || shape != 0 || outer))) continue;
            scenarios.push_back({fixed_array, shape, outer, local_bound});
        }
    const auto run_scenario = [&](size_t index, DuckDBExecutor &reader, const std::shared_ptr<d::DuckDB> &database,
            const std::shared_ptr<DuckDBInstance> &instance) {
        const auto [fixed_array, shape, outer, local_bound] = scenarios[index];
        const auto name = family + std::to_string(index);
        const bool keep_position=positional && outer;
        const int64_t expected=local_bound==0?0:stack_input?6*(shape==1?2:shape==2?1:3):shape==0?18:(inline_input && shape>=3)?6:outer?6:0;
        const uint64_t visible=local_bound==0?0:local_bound==1?3:stack_input?(shape==0 || shape==1?12:shape==2?6:18):shape==0?(inline_input?6:fixed_array?12:8):(inline_input && shape>=3)?6:outer?6:0;
        std::optional<NativeRDDExecution> compiled;
        e::metric::SQLMetric::Ptr original;
        e::PlanningHeapHost host;
        host.invoke([&](e::PlanningOwnerAccess &access) {
            auto thread=util::ThreadContext::bind_root();test::initialize_planner_conf();
            auto session=make<Session>(directory.path/(name+"-services"), std::nullopt, database);
            auto active=session->activate_query();
            auto base=make<e::QueryExecution>(session,session->read(fixed));
            auto child=base->executed_plan();const auto value=child->output()[0];
            c::Expression::Ptr array;
            if (inline_input) {
                const auto record=d::LogicalType::STRUCT({{"left_value",d::LogicalType::BIGINT},
                    {"right_value",d::LogicalType::BIGINT}});
                const auto null_fields=d::Value::STRUCT(record,{d::Value(d::LogicalType::BIGINT),d::Value(d::LogicalType::BIGINT)});
                d::vector<d::Value> records;
                if (shape==0) records={d::Value::STRUCT(record,{d::Value::BIGINT(7),d::Value::BIGINT(11)}),
                    d::Value(record),null_fields};
                else if (shape==3) records={null_fields};
                else if (shape==4) records={d::Value(record)};
                array=make<c::Literal>(shape==2?d::Value(fixed_array?d::LogicalType::ARRAY(record,3):d::LogicalType::LIST(record)):
                    fixed_array?d::Value::ARRAY(record,std::move(records)):d::Value::LIST(record,std::move(records)));
            } else if (map_input) {
                if (shape==0) array=make<c::CreateMap>(c::Expression::Children{
                    make<c::Literal>(d::Value("z")),value,
                    make<c::Literal>(d::Value("a")),value,
                    make<c::Literal>(d::Value("q")),make<c::Literal>(d::Value(value->data_type()))});
                else array=make<c::Literal>(shape==1?d::Value::MAP(d::LogicalType::VARCHAR,value->data_type(),{},{}):
                    d::Value(d::LogicalType::MAP(d::LogicalType::VARCHAR,value->data_type())));
            } else if (fixed_array) array=make<c::Literal>(shape==0?d::Value::ARRAY(value->data_type(),
                {d::Value::BIGINT(10),d::Value::BIGINT(10),d::Value(value->data_type())}):
                d::Value(d::LogicalType::ARRAY(value->data_type(),3)));
            else if (shape==0) array=make<c::CreateArray>(c::Expression::Children{
                value,value,make<c::Literal>(d::Value(value->data_type()))});
            else array=make<c::Literal>(shape==1?d::Value::LIST(value->data_type(),{}):
                d::Value(d::LogicalType::LIST(value->data_type())));
            Borrow<c::Generator> generator;
            if (stack_input) {
                const int32_t count=shape==1?2:shape==2?1:3;
                auto rows=make<c::Literal>(d::Value::INTEGER(count));
                const auto null_value=make<c::Literal>(d::Value(value->data_type()));
                c::Expression::Children args{rows};
                if (shape==1) args.insert(args.end(),{null_value,null_value,null_value,null_value});
                else {
                    args.push_back(value);args.push_back(make<c::Literal>(d::Value::BIGINT(11)));
                    if (shape!=2) {
                        args.push_back(value);args.push_back(make<c::Literal>(d::Value::BIGINT(22)));
                        args.push_back(null_value); // Sixth value is absent: native Stack must pad NULL.
                    }
                }
                generator=make<c::Stack>(args,c::NativeStackBinding{rows,count});
            } else if (inline_input) generator=make<c::Inline>(array);
            else if (positional) generator=make<c::PosExplode>(array);
            else generator=make<c::Explode>(array);
            auto fields=c::LocalRelation::from_schema(access,c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
            if (map_input) check(fields.size()==size_t(positional?3:2) &&
                !fields[positional?1:0]->nullable(),"Map Generate lost its non-NULL key schema");
            if (outer) for (auto &field:fields) field=field->with_nullability(true);
            if (positional) check(fields.size()==size_t(map_input?3:2) && fields[0]->data_type()==d::LogicalType::INTEGER &&
                fields[0]->nullable()==outer,"PosExplode position schema lost its Int/outer NULL contract");
            auto generated=make<e::GenerateExec>(generator,e::SparkPlan::Attributes{value},outer,fields,child);
            original=generated->metrics().at("numOutputRows");
            auto copied=cast<e::GenerateExec>(generated->make_copy({child}));
            check(copied->metrics().at("numOutputRows")->id()!=original->id(),"ordinary Generate copy shared a runtime metric");
            auto child_view=child->make_copy(child->children().to_vector());
            check(generated->with_native_input(child_view)->metrics().at("numOutputRows")==original,
                "native Generate input alignment replaced its original metric");
            // Filter reads the element, not PosExplode's position. Ordinary
            // cases drop all generated slots; outer cases retain position
            // and Map key/value slots for independent SQL bag comparison.
            e::SparkPlan::Ptr filtered=generated;
            if (shape==0) filtered=make<e::FilterExec>(make<c::IsNotNull>(fields.back()),generated);
            e::ProjectExec::NamedList projects{make<c::Alias>(value,"retained")};
            if (keep_position) projects.push_back(make<c::Alias>(fields[0],"pos"));
            if ((inline_input || stack_input) && outer) {
                projects.push_back(make<c::Alias>(fields[0],"left_value"));
                projects.push_back(make<c::Alias>(fields[1],"right_value"));
            }
            if (map_input && outer) {
                projects.push_back(make<c::Alias>(fields[positional?1:0],"entry_key"));
                projects.push_back(make<c::Alias>(fields.back(),"entry_value"));
            }
            e::SparkPlan::Ptr root=make<e::ProjectExec>(projects,filtered);
            if (local_bound>=0) root=make<e::LocalLimitExec>(local_bound,root);
            root->foreach([&](const e::SparkPlan::Ptr &node) { node->bind_rdd_backend(session->native_backend()); });
            auto wrapper=make<e::SQLPlanningRDD>(root->execute(),*session->conf());
            compiled=lower_native_rdd_execution(wrapper,{p::PlanId(288),0},p::SessionId(289));
            check(original->value()==0,"planning or COUNT state preparation changed the driver metric");
        });
        host.close(); // Completion must retain no planning root.
        e::MetricsCompletion gate({}, {original});
        const auto &stage=compiled->query.stages.front();
        check(compiled->query.stages.size()==1 && stage.tasks.size()==3,"row metric changed the source Task/Stage domain");
        std::vector<TaskSpec> specs;
        for (const auto &task:stage.tasks) {
            auto spec=plan_task_spec(compiled->query,stage,task,{name,stage.id,task.id,0},
                directory.path/name/std::to_string(task.id));
            const auto bindings=task_metrics_bindings(*task_native_fragment(spec));
            check(bindings.size()==1 && bindings[0].accumulator==original->id() && bindings[0].definition.input_columns==0,
                "Generate lost its original metric ID or counted business values instead of rows");
            auto roundtrip=decode_task_spec(encode_task_spec(spec));
            check(same_native_task_fragment(*task_native_fragment(spec),*task_native_fragment(roundtrip)),
                "Generate Task roundtrip changed the certified count marker");
            specs.push_back(std::move(spec));
        }
        fs::create_directories(specs.front().output_directory.parent_path());
        for (auto &spec : specs) {
            DuckDBExecutor executor(instance);
            execute_task(spec, &executor);
            auto result=read_result_manifest(spec.output_directory/"manifest.txt");
            validate_result_layout(spec,result);
            const auto before=original->value();
            const auto &receipt=result.metrics.front();
            std::shared_ptr<const NativeMetricsStateData> state;
            if (!receipt.zero) state=NativeMetricsStateData::copy(*original->read_native_row_count_state(receipt.path.string()));
            NativeTaskMetricContribution contribution{original->id(),receipt.definition,state};
            for (bool killed:{false,true}) {
                TaskContextImpl context(0,0,0,0,0,1,{},std::make_shared<LocalProperties>(),{},{},1);
                context.record_native_metric(contribution);
                if (killed) context.mark_interrupted("Generate metric cancellation");
                else context.mark_task_failed(std::make_exception_ptr(std::runtime_error("Generate metric failure")));
                context.mark_task_completed();
                rejects([&] { context.completed_native_metrics(); },"successful Task completion");
                check(original->value()==before,"failed or cancelled private state changed the driver SQLMetric");
            }
            auto update=std::dynamic_pointer_cast<e::metric::SQLMetric>(
                original->native_metric_update(receipt.definition,state));
            check(update && update->id()==original->id() && !update->is_at_driver_side() && original->value()==before,
                "native Task SQLMetric update lost metadata or modified the original before completion");
            { auto discarded=gate.prepare(spec,result,true);check(original->value()==before,"uncommitted metric preparation published rows"); }
            auto commit=gate.prepare(spec,result,true);
            check(commit() && commit() && gate.prepare(spec,result,true)(),"same metric receipt was not idempotent");
            const auto accepted=original->value();
            if (!receipt.zero) {
                auto conflicting=result;conflicting.metrics[0].sha256=std::string(64,'a');
                rejects([&] { gate.prepare(spec,conflicting,true); },"conflicting metric completion");
                check(original->value()==accepted,"conflicting receipt changed the SQLMetric");
            }
            ++spec.identity.attempt_id;result.identity=spec.identity;
            check(gate.prepare(spec,result,true)() && original->value()==accepted,"ResultTask recomputation counted its output twice");
            auto bad=result;bad.metrics[0].definition=std::string(64,'f');
            rejects([&] { gate.prepare(spec,bad,true); },"unknown or duplicate");
        }
        const auto valid_count=[&] { return local_bound==1 ? original->value()>=int64_t(visible) && original->value()<=18 :
            original->value()==expected; };
        check(valid_count(),"Generate metric lost actual output rows before Filter/Project/Limit");
        if (shape==0 && local_bound<0) {
            original->reset();e::MetricsCompletion maps({}, {original});
            const auto &task=stage.tasks.front();
            auto spec=plan_task_spec(compiled->query,stage,task,{name,stage.id,task.id,0},directory.path/name/std::to_string(task.id));
            auto result=read_result_manifest(spec.output_directory/"manifest.txt");
            check(maps.prepare(spec,result,false)(),"Generate map metric did not commit");
            const auto first=original->value();check(first>0,"Generate map fixture had no output rows to count");
            ++spec.identity.attempt_id;result.identity=spec.identity;
            check(maps.prepare(spec,result,false)() && maps.prepare(spec,result,false)() && original->value()==2*first,
                "successful map recomputation or duplicate delivery changed Spark accumulator policy");
        }
        original->reset();
        test::RegisteredCoordinator coordinator(directory.path/(name+"-network"), workers);
        const auto output=coordinator.execute(compiled->query);
        check(reader.query("SELECT * FROM read_parquet("+sql_string(output.string())+")").rows==visible,
            "Generate metric changed the actual filtered/projected business row bag");
        const auto source="read_parquet(["+sql_string((inputs.path/"a.parquet").string())+","+
            sql_string((inputs.path/"b.parquet").string())+","+sql_string((inputs.path/"a.parquet").string())+"])";
        const auto list=shape==0?(fixed_array?"[10,10,NULL::BIGINT]":"[s.value,s.value,NULL::BIGINT]"):
            shape==1?"[]::BIGINT[]":"NULL::BIGINT[]";
        const auto map=shape==0?"map(['z','a','q'],[s.value,s.value,NULL::BIGINT])":
            shape==1?"map([]::VARCHAR[],[]::BIGINT[])":"NULL::MAP(VARCHAR,BIGINT)";
        const std::string record_type="STRUCT(left_value BIGINT,right_value BIGINT)";
        const auto null_record="NULL::"+record_type;
        const std::string null_fields="struct_pack(left_value:=NULL::BIGINT,right_value:=NULL::BIGINT)";
        const auto records=shape==0?"[struct_pack(left_value:=7::BIGINT,right_value:=11::BIGINT),"+null_record+","+null_fields+"]":
            shape==1?"[]::"+record_type+"[]":shape==2?"NULL::"+record_type+"[]":
            "["+(shape==3?null_fields:null_record)+"]";
        const auto collection=inline_input?records:map_input?"map_entries("+std::string(map)+")":std::string(list);
        const std::string stack_rows=shape==1?"(NULL::BIGINT,NULL::BIGINT),(NULL::BIGINT,NULL::BIGINT)":
            shape==2?"(s.value,11::BIGINT)":"(s.value,11::BIGINT),(s.value,22::BIGINT),(NULL::BIGINT,NULL::BIGINT)";
        const auto generate=stack_input?"(VALUES "+stack_rows+") g(left_value,right_value)":
            "UNNEST("+collection+")"+(positional?" WITH ORDINALITY g(element,ordinality)":" g(element)");
        const auto reference="SELECT s.value"+std::string(keep_position?",CAST(g.ordinality-1 AS INTEGER)":"")+
            (map_input && outer?",g.element.key,g.element.value":"")+
            (inline_input && outer?",g.element.left_value,g.element.right_value":"")+
            (stack_input && outer?",g.left_value,g.right_value":"")+
            " FROM "+source+" s "+(outer?"LEFT JOIN LATERAL ":"CROSS JOIN LATERAL ")+
            generate+
            (outer?" ON TRUE":"")+" WHERE s.key IS NOT NULL"+
            (shape==0?(stack_input?" AND g.right_value IS NOT NULL":inline_input?" AND g.element.right_value IS NOT NULL":map_input?" AND g.element.value IS NOT NULL":" AND g.element IS NOT NULL"):"")+
            (local_bound==0?" AND FALSE":"");
        const auto actual="SELECT * FROM read_parquet("+sql_string(output.string())+")";
        const auto difference="WITH e AS MATERIALIZED ("+reference+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM a EXCEPT ALL SELECT * FROM e)"+
            (local_bound==1?"":" UNION ALL (SELECT * FROM e EXCEPT ALL SELECT * FROM a)");
        check(reader.query(difference).rows==0,"Generate metrics changed duplicate/NULL result values");
        check(valid_count(),"two Worker completion did not merge the original Generate SQLMetric");
    };
    // Two independent scenario lanes share the same registered Worker set.
    // Each scenario keeps its own planning owner, Task files and accumulator.
    const auto run_lane = [&](size_t lane) {
        DuckDBExecutor reader((directory.path/(family+"reader-"+std::to_string(lane))).string());
        auto database = fixture_planning_database();
        const auto spill = directory.path/(family+"direct-worker-"+std::to_string(lane));
        const auto instance = std::make_shared<DuckDBInstance>(spill.string(), ExecutorResources{});
        for (size_t index = lane; index < scenarios.size(); index += 2)
            run_scenario(index, reader, database, instance);
    };
    auto other_lane = std::async(std::launch::async, [&] {
        auto thread = util::ThreadContext::bind_root();
        run_lane(1);
    });
    run_lane(0);
    other_lane.get();
    check(scenarios.size()==size_t(stack_input?10:inline_input?20:map_input?8:12),
        "Generate metric matrix lost a source type or early-limit case");
    inputs.success=true;
}

void actual_ep(const Directory &directory,const TableDefinition &fixed,const fs::path &input_root) {
    std::vector<NativeCheck> checks;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread_context=util::ThreadContext::bind_root();
        test::initialize_planner_conf();

    enum class FixedOutput { Default, Frontend, DifferentId };
    for (int shape = 0; shape < 4; ++shape) for (const auto layout :
            {FixedOutput::Default, FixedOutput::Frontend, FixedOutput::DifferentId}) {
        const auto name = "fixed-handoff-" + std::to_string(shape) +
            (layout == FixedOutput::Default ? "-default" : layout == FixedOutput::Frontend ? "-frontend" : "-different-id");
        auto fixed_session = make<Session>(directory.path/name, std::optional<int32_t>{},
            std::shared_ptr<d::DuckDB>{}, true);
        auto active = fixed_session->activate_query();
        auto base_query = make<e::QueryExecution>(fixed_session, source_only(fixed_session, fixed));
        auto base_wrapper = cast<e::SQLPlanningRDD>(base_query->to_rdd());
        auto source = cast<NativeDataSourcePlanningRDD>(base_wrapper->sql_rdd());
        check(bool(source), "fixed handoff requires its actual Scan RDD");
        e::PlanningRDD::Ptr view = source;
        const auto attributes = source->region()->output();
        if (shape == 2 || shape == 3) {
            view = fixed_session->native_backend()->filter(
                make<e::FilterExec>(make<c::IsNotNull>(attributes[0]), source->region()), source);
        }
        if (shape == 1 || shape == 3) {
            e::ProjectExec::NamedList projection;
            for (const auto &attribute : view->region()->output()) projection.push_back(make<c::Alias>(attribute, "duplicate"));
            view = fixed_session->native_backend()->project(make<e::ProjectExec>(projection, view->region()), view);
        }
        auto root = cast<NativeBatchPlanningRDD>(view);
        auto wrapper = make<e::SQLPlanningRDD>(view, *fixed_session->conf());
        check(has_native_fixed_binding_environment(*root->services()), "fixed handoff did not install frozen production services");
        auto storage = prepare_native_rdd_output_schema(*root);
        if (layout != FixedOutput::Default) {
            for (auto &field : storage) {
                field.name = "__pg_col_" + std::to_string(field.id);
                field.nullable = true;
            }
        }
        if (layout == FixedOutput::DifferentId) storage[0].id = 101;
        check(fixed_session->trace()->compilations == 0, "fixed planning compiled before EP lowering");
        const auto index = uint32_t(shape)*3 + uint32_t(layout);
        auto lowered = lower_native_rdd_execution(wrapper, {p::PlanId(200 + index),0},
            p::SessionId(210 + index), storage);
        const auto count = layout == FixedOutput::DifferentId ? 2 : 1;
        check(stage_output_schema(lowered.query.stages.front(), lowered.query.result_port) == storage,
            "fixed direct handoff changed the public output schema");
        check(fixed_session->trace()->compilations == count && fixed_session->splits()->value == 1 &&
            fixed_session->trace()->executors == 0 && fixed_session->trace()->leases == 0 &&
            fixed_session->trace()->resolutions == 0,
            "fixed EP/sealing lost exact reuse or performed execution, location resolution or another split");
        check(e::export_execution_rdd(wrapper) == wrapper->sql_core() && fixed_session->trace()->compilations == count,
            "fixed repeat export recompiled or replaced its actual core");
        const auto partitions = source->source_partitions();
        const auto &tasks = lowered.query.stages.front().tasks;
        check(lowered.query.stages.size() == 1 && tasks.size() == partitions.size(), "fixed handoff changed its source domain");
        for (size_t i = 0; i < partitions.size(); ++i) {
            const auto part = partitions[i];
            const auto located = native_fixed_uri_input(*part, 1).resolve_locations([](const std::string &uri) { return uri; });
            const auto &slices = part->partition().slices;
            check(tasks[i].inputs.size() == slices.size() && located.locations.size() == slices.size() &&
                located.ranges.size() == slices.size() && located.port == 1, "fixed handoff changed URI/range multiplicity or port");
            for (size_t j = 0; j < slices.size(); ++j) {
                const auto &original = part->input()->ranges().at(slices[j].range);
                const auto uri = p::fixed_source_uri(original.location);
                const auto rows = slices[j].rows ? slices[j].rows : original.rows;
                const auto expected_range = rows ? std::optional<ParquetReadRange>(ParquetReadRange{rows->begin, rows->end}) : std::nullopt;
                check(!tasks[i].inputs[j].producer && tasks[i].inputs[j].uri == uri && tasks[i].inputs[j].range == expected_range &&
                    located.locations[j] == uri && located.ranges[j] == expected_range,
                    "fixed handoff changed an exact selected URI/range occurrence");
            }
        }
        {
            NativeRDDCompilationReuseScope scope;
            scope.request_direct_output(*root);
            const auto compiled = compile_native_rdd_region(*root, storage);
            NativeRDDRegionSelection selection{root,{}};
            for (const auto &input : root->task_inputs()) selection.inputs.push_back({input.boundary,input.owner});
            check(selection.inputs.size() == 1, "fixed reuse fixture lost its single actual source cutoff");
            NativeRDDCompiledRegion found;
            check(compiled.source_port == 1 && NativeRDDCompilationReuseScope::find_compilation(selection, compiled.output_layout->storage_schema(), found) &&
                found.computation == compiled.computation, "actual fixed source compilation did not publish its exact reusable artifact");
            auto changed = selection; changed.inputs[0].role = NativeRDDRegionInputRole::SourceComputationOutput;
            check(!NativeRDDCompilationReuseScope::find_compilation(changed, compiled.output_layout->storage_schema(), found),
                "fixed reuse accepted another input role");
            changed = selection; changed.inputs[0].storage_schema = prepare_native_rdd_output_schema(*source);
            check(!NativeRDDCompilationReuseScope::find_compilation(changed, compiled.output_layout->storage_schema(), found),
                "fixed reuse ignored an independent storage declaration");
            StorageSchema direct;
            for (const auto &attribute : root->region()->output()) {
                const auto id = uint32_t(direct.size() + 1);
                direct.push_back({id, "__native_rdd_slot_" + std::to_string(id),
                    storage.at(id - 1).type, attribute->nullable()});
            }
            const bool hit = NativeRDDCompilationReuseScope::find_compilation(selection, direct, found);
            check(hit == (layout != FixedOutput::DifferentId), "direct signature ignored the fixed field IDs");
            if (layout == FixedOutput::Frontend) {
                check(found.output_layout->is_default_storage() && found.output_layout->storage_schema() == direct &&
                    found.computation != compiled.computation && found.computation->fragment().output_schema == direct &&
                    compiled.computation->fragment().output_schema == storage &&
                    found.computation->fragment().payload == compiled.computation->fragment().payload,
                    "fixed handoff failed to issue independent signatures for the same operator tree");
            }
        }
        Rows expected;
        for (unsigned file : {0U,1U,0U}) for (unsigned i = 0; i < 5000; ++i) {
            if ((shape == 2 || shape == 3) && i % 17 == 0) continue;
            expected.push_back((i % 17 ? std::to_string(i + file*5000) : "NULL") + "|" +
                (i % 3 ? std::to_string(i*10) : "NULL"));
        }
        std::sort(expected.begin(), expected.end());
        checks.push_back({std::move(lowered),directory.path/name,std::move(expected),0,
            "fixed Scan/Project/Filter handoff changed NULLs, duplicates or selected source coverage"});
    }
    for (const bool custom_storage : {false, true}) {
        const auto name = custom_storage ? "inputless-custom" : "inputless-default";
        // Direct execution and Task replay both publish real output artifacts.
        // Keep their attempt directories independent.
        auto leaf_session = make<Session>(directory.path/(std::string(name)+"-direct"));
        auto logical = make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(make<c::Literal>(d::Value(int64_t(17))), "answer")}, make<c::OneRowRelation>());
        auto leaf_query = make<e::QueryExecution>(leaf_session, logical);
        auto leaf_wrapper = cast<e::SQLPlanningRDD>(leaf_query->to_rdd());
        auto leaf = cast<NativeBatchPlanningRDD>(leaf_wrapper->sql_rdd());
        auto storage = prepare_native_rdd_output_schema(*leaf);
        if (custom_storage) storage[0].name = "explicit_direct_boundary";
        check(leaf_session->trace()->compilations == 0, "inputless planning compiled before lowering");
        auto lowered = lower_native_rdd_execution(leaf_wrapper, {p::PlanId(custom_storage ? 190 : 188),0},
            p::SessionId(custom_storage ? 191 : 189), storage);
        const auto expected_compilations = custom_storage ? 2 : 1;
        check(leaf_session->trace()->compilations == expected_compilations &&
            leaf_session->trace()->executors == 0 && leaf_session->trace()->leases == 0,
            ("inputless handoff recompiled an equivalent contract or reused an explicit storage override: custom_storage=" +
             std::to_string(custom_storage) + " compilations=" + std::to_string(leaf_session->trace()->compilations.load()) +
             " expected=" + std::to_string(expected_compilations)).c_str());
        check(e::export_execution_rdd(leaf_wrapper) == leaf_wrapper->sql_core() &&
            leaf_session->trace()->compilations == expected_compilations,
            "inputless handoff did not publish the original sealed core");
        auto task = std::make_shared<Context>(0, leaf->get_num_partitions());
        Rows direct_rows;
        try {
            auto core = leaf->native_core();
            direct_rows = drain(core->compute(*core->partitions()->at(0), *task));
            task->mark_task_completed();
        } catch (...) {
            try { task->mark_task_completed(); } catch (...) {}
            throw;
        }
        check(direct_rows == Rows{"17"} && leaf_session->trace()->compilations == expected_compilations,
            "inputless sealed capsule changed its result or compiled during direct compute");
        checks.push_back({std::move(lowered),directory.path/name,Rows{"17"},0,
            "inputless handoff changed its native result"});
    }
    auto session=make<Session>(directory.path/"services");session->conf()->set_conf_string("spark.sql.optimizer.maxIterations","101");
    session->set_source_split(NativeFixedSplitProvider::make(access,std::tuple<>{},
        [](e::PlanningOwnerAccess &,const std::tuple<> &,p::SourcePartitionDomain domain){
        auto split=p::parquet_source_domain_partitions(domain,1);
        for(size_t i=0;i<split.size();++i)split[i].id=100+uint32_t(i)*7;
        return split;
    }));
    auto query=make<e::QueryExecution>(session,session->read(fixed));auto wrapper=cast<e::SQLPlanningRDD>(query->to_rdd());
    auto root=cast<NativeBatchPlanningRDD>(wrapper->sql_rdd());
    const StorageSchema pg_schema{{101,"pg_value",{},true},{109,"pg_key_a",{},true},{111,"pg_key_b",{},true}};
    auto ambient=std::make_shared<sql::internal::SQLConf>();ambient->set_conf_string("spark.sql.optimizer.maxIterations","7");
    sql::internal::SQLConf::ExistingScope wrong_conf(ambient);
    check(session->trace()->compilations==0,"planning must remain uncompiled before native export");
    const auto sealed=e::export_execution_rdd(wrapper);
    check(sealed==wrapper->sql_core() && session->trace()->compilations==1 &&
        session->trace()->compilation_conf=="101" && sql::internal::SQLConf::get()==ambient,
        "owner export must seal the same core with captured config and restore ambient config");
    check(e::export_execution_rdd(wrapper)==sealed && session->trace()->compilations==1,
        "repeat native export must reuse the sealed program");
    auto compiled=lower_native_rdd_execution(wrapper,{p::PlanId(80),0},p::SessionId(81),pg_schema);
    check(sql::internal::SQLConf::get()==ambient && session->trace()->compilation_conf=="101" && session->trace()->compilations==2 &&
        session->trace()->executors==0 && session->trace()->leases==0 && session->splits()->value==1,"EP compilation used ambient config, executed, recompiled or re-split input");
    check(compiled.query.stages.size()==1 && compiled.query.stages[0].tasks.size()==root->get_num_partitions() &&
        compiled.query.stages[0].native_fragment->output_schema==pg_schema && compiled.public_schema.fields.size()==3 &&
        compiled.public_schema.fields[0].name=="duplicate" && compiled.public_schema.fields[1].name=="duplicate" &&
        compiled.output_expr_ids[0]==root->region()->output()[0]->expr_id() && compiled.result.bindings[2].target_ordinal==2,
        "EP lost chosen PG storage schema, public labels, ExprIds or duplicate output ordinals");
    check(compiled.query.snapshots.size()==1 && compiled.query.snapshots[0].snapshot_id==42 &&
        compiled.query.stages[0].native_fragment->payload.find(directory.path.string())==std::string::npos &&
        compiled.query.stages[0].native_fragment->payload.find(input_root.string())==std::string::npos,"EP snapshot/payload source boundaries changed");
    for(const auto &task:compiled.query.stages[0].tasks) {
        check(task.id<root->get_num_partitions() && task.input_ports.size()==1 && task.input_ports[0].port==1,"source split ID escaped into Task/port identity");
        for(const auto &input:task.inputs)check(!input.producer && input.range.has_value(),"narrow region materialized or discarded selected rowgroup range");
    }
    Rows expected;
    for(unsigned file:{0U,1U,0U})for(unsigned i=0;i<5000;++i)if(i%17) {
        const auto key=std::to_string(i+file*5000);expected.push_back((i%3?std::to_string(i*10):"NULL")+"|"+key+"|"+key);
    }
    std::sort(expected.begin(),expected.end());
    checks.push_back({compiled,directory.path/"worker",expected,0,
        "actual Worker execution changed fixed rowgroup coverage, NULLs or duplicate occurrences"});
    checks.push_back({compiled,directory.path/"replay",expected,0,"Worker replay changed selected source input or re-split it"});
    check(session->splits()->value==1,"Worker replay must consume the original fixed source selection");
    auto bad=pg_schema;bad[0].type={StorageTypeId::Varchar};
    rejects([&]{lower_native_rdd_execution(wrapper,{p::PlanId(82),0},p::SessionId(83),bad);},"type/nullability");
    bad=pg_schema;bad[0].nullable=false;
    rejects([&]{lower_native_rdd_execution(wrapper,{p::PlanId(82),0},p::SessionId(83),bad);},"type/nullability");
    bad=pg_schema;bad.pop_back();
    rejects([&]{lower_native_rdd_execution(wrapper,{p::PlanId(82),0},p::SessionId(83),bad);},"width");
    session->trace()->fail_compile=true;
    rejects([&]{lower_native_rdd_execution(wrapper,{p::PlanId(82),0},p::SessionId(83));},"actual compile service failure");
    check(sql::internal::SQLConf::get()==ambient,"failed factory did not restore ambient config");
    rejects([&]{lower_native_rdd_execution(root,{p::PlanId(82),0},p::SessionId(83));},"true SQLExecutionRDD");
    auto nested=make<e::SQLPlanningRDD>(wrapper,*session->conf());
    rejects([&]{lower_native_rdd_execution(nested,{p::PlanId(82),0},p::SessionId(83));},"known native Source/Narrow");
    bad_external_contract(wrapper);
    const auto zero_node=make<e::ProjectExec>(e::ProjectExec::NamedList{},root->region());
    const auto zero_rdd=session->native_backend()->project(zero_node,root);
    const auto zero_wrapper=make<e::SQLPlanningRDD>(zero_rdd,*session->conf());
    const auto before_zero=session->trace()->compilations.load();
    rejects([&]{lower_native_rdd_execution(zero_wrapper,{p::PlanId(82),0},p::SessionId(83));},"zero-column public result");
    check(session->trace()->compilations==before_zero,"public zero-column rejection ran native factory or published its private carrier");
    auto plain_session=make<Session>(directory.path/"plain");
    auto plain=make<e::QueryExecution>(plain_session,source_only(plain_session,fixed));auto plain_wrapper=plain->to_rdd();
    auto plain_ep=lower_native_rdd_execution(plain_wrapper,{p::PlanId(84),0},p::SessionId(85));
    check(plain_ep.query.stages.size()==1,"pure Scan Source computation changed its Stage domain");
    Rows plain_expected;
    for (const int file : {0,1,0}) for (int64_t row=0;row<5000;++row)
        plain_expected.push_back((row%17 ? std::to_string(row+file*5000) : "NULL")+"|"+
            (row%3 ? std::to_string(row*10) : "NULL"));
    std::sort(plain_expected.begin(),plain_expected.end());
    checks.push_back({plain_ep,directory.path/"plain-worker",plain_expected,15000,"pure Scan Source computation failed actual Worker execution"});
    auto empty=fixed;empty.files.clear();empty.file_statistics.clear();empty.file_row_groups.clear();empty.empty_source=true;
    auto empty_session=make<Session>(directory.path/"empty");auto empty_query=make<e::QueryExecution>(empty_session,source_only(empty_session,empty));
    auto empty_ep=lower_native_rdd_execution(empty_query->to_rdd(),{p::PlanId(86),0},p::SessionId(87));
    check(empty_ep.query.stages[0].tasks.size()==1 && empty_ep.query.stages[0].tasks[0].inputs[0].empty,
        "typed empty EP lost its genuine source partition");
    checks.push_back({empty_ep,directory.path/"empty-worker",Rows{},0,"typed empty EP fabricated file/rows or lost its genuine source partition"});

    });
    host.collect();
    host.close();
    verify_native_checks(checks);
}
}
// Structural and qualification regression source; execution is intentionally
// deferred when the authoring session prohibits compilation and tests.
void cartesian_partition_pairs(const Directory &directory, const TableDefinition &fixed) {
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &access) {
    const auto thread = util::ThreadContext::bind_root();
    test::initialize_planner_conf();
    auto session=make<Session>(directory.path/"cartesian");
    auto left_query=make<e::QueryExecution>(session,source_only(session,fixed));
    auto right_query=make<e::QueryExecution>(session,source_only(session,fixed));
    auto left_wrapper=cast<e::SQLPlanningRDD>(left_query->to_rdd());
    auto right_wrapper=cast<e::SQLPlanningRDD>(right_query->to_rdd());
    auto captured=left_wrapper->sql_core()->captured_execution_conf_scope();
    auto left=cast<NativeBatchPlanningRDD>(left_wrapper->sql_rdd());
    const auto right=cast<NativeBatchPlanningRDD>(right_wrapper->sql_rdd());
    auto empty_left_node=make<e::EmptyRelationExec>(make<c::LocalRelation>(left->region()->output()));
    auto empty_right_node=make<e::EmptyRelationExec>(make<c::LocalRelation>(right->region()->output()));
    const auto empty_left=cast<NativeBatchPlanningRDD>(session->native_backend()->empty_relation(empty_left_node));
    const auto empty_right=cast<NativeBatchPlanningRDD>(session->native_backend()->empty_relation(empty_right_node));
    for(unsigned side=0;side<3;++side) {
        const auto l=side==1?left:empty_left;
        const auto r=side==0?right:empty_right;
        auto physical=make<e::joins::CartesianProductExec>(l->region(),r->region(),std::nullopt);
        auto result=session->native_backend()->cartesian_product(physical,l,r);
        auto empty=cast<NativeEmptyPlanningRDD>(result);
        check(empty && empty->get_num_partitions()==0 && empty->dependencies()->empty() &&
            empty->inputs().empty() && empty->region()->fast_equals(*physical),
            "zero-partition Cartesian must retain schema and prune all execution dependencies");
        auto wrapped=make<e::SQLPlanningRDD>(empty,*session->conf());
        auto plan=lower_native_rdd_execution(wrapped,{p::PlanId(600+side),0},p::SessionId(610+side));
        check(plan.query.stages.size()==1 && plan.query.stages.front().tasks.empty() &&
            plan.query.stages.front().exchanges.empty() && plan.result.columns.size()==physical->output().size(),
            "zero-partition Cartesian created Tasks or Shuffle preparation");
    }
    const auto input_attributes=left->region()->output();
    auto input_project=make<e::ProjectExec>(e::ProjectExec::NamedList{input_attributes[1],input_attributes[0]},left->region());
    left=cast<NativeBatchPlanningRDD>(session->native_backend()->project(input_project,left));
    auto node=make<e::joins::CartesianProductExec>(left->region(),right->region(),std::nullopt);
    const auto product=cast<NativeCartesianPlanningRDD>(session->native_backend()->cartesian_product(node,left,right));
    const auto width=right->get_num_partitions();
    check(product && product->get_num_partitions()==left->get_num_partitions()*width,
        "Cartesian did not preserve the complete M x N domain");
    const auto dependencies=product->dependencies();
    check(dependencies->size()==2,"Cartesian requires exactly two actual narrow dependencies");
    for(int32_t id=0;id<product->get_num_partitions();++id) {
        const auto partition=std::dynamic_pointer_cast<const NativeCartesianRDDPartition>(product->partitions()->at(id));
        check(partition && partition->left()==left->partitions()->at(id/width) &&
            partition->right()==right->partitions()->at(id%width),"Cartesian lost its actual parent partition identities");
        for(size_t side=0;side<2;++side) {
            const auto dependency=std::dynamic_pointer_cast<rdd::NarrowDependency<d::DataChunk>>(dependencies->at(side));
            check(dependency && dependency->rdd_node()==product->input(side)->native_core() &&
                dependency->get_parents(id)==std::vector<int32_t>{side?id%width:id/width},
                "Cartesian narrow dependency selected another parent map");
        }
    }
    auto wrapper=make<e::SQLPlanningRDD>(product,*session->conf());
    auto compiled=lower_native_rdd_execution(wrapper,{p::PlanId(290),0},p::SessionId(291));
    check(compiled.query.stages.size()==3,"Cartesian must own two preparation stages and one pair stage");
    const auto &stage=compiled.query.stages.back();
    check(stage.native_fragment && stage.native_fragment->format_version==53 &&
        stage.native_fragment->partition_pairs && stage.tasks.size()==size_t(product->get_num_partitions()),
        "Cartesian pair stage lost its native format53 contract");
    for(const auto &task:stage.tasks) {
        check(task.input_ports.size()==2 && task.inputs.size()==2,"Cartesian task must read exactly one map on each side");
        for(size_t side=0;side<2;++side) {
            const auto &port=task.input_ports[side];const auto &input=task.inputs.at(port.inputs.front());
            const uint32_t map=side?task.partition_id.value()%uint32_t(width):task.partition_id.value()/uint32_t(width);
            check(port.kind==PartitionReadKind::PartitionPairs && input.shuffle &&
                input.shuffle->map_begin==map && input.shuffle->map_end==map+1,
                "Cartesian Task read an entire input instead of its selected map");
        }
    }
    auto missing=compiled.query;missing.stages.back().tasks.pop_back();
    (void)failure([&] { validate_plan(missing); });
    auto duplicate=compiled.query;duplicate.stages.back().tasks.back().inputs=duplicate.stages.back().tasks.front().inputs;
    (void)failure([&] { validate_plan(duplicate); });
    const auto attributes=product->region()->output();
    auto projection=make<e::ProjectExec>(e::ProjectExec::NamedList{attributes[3],attributes[0]},product->region());
    auto projected=session->native_backend()->project(projection,product);
    auto projected_wrapper=make<e::SQLPlanningRDD>(projected,*session->conf());
    auto projected_plan=lower_native_rdd_execution(projected_wrapper,{p::PlanId(292),0},p::SessionId(293));
    check(projected_plan.query.stages.size()==3 && projected_plan.query.stages.back().tasks.size()==stage.tasks.size(),
        "Cartesian Project consumer changed the materialized input or pair domain");
    auto missing_upper=projected_plan.query;missing_upper.stages.back().tasks.pop_back();
    (void)failure([&] { validate_plan(missing_upper); });
    });
    host.collect();host.close();
}
void cartesian_conditions(const Directory &directory) {
    DuckDBExecutor oracle((directory.path/"cartesian-oracle").string());
    const auto left_file=directory.path/"cartesian-left.parquet",right_file=directory.path/"cartesian-right.parquet";
    oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20),(3,30))t(key,value)) TO "+
        sql_string(left_file.string())+" (FORMAT PARQUET)");
    oracle.query("COPY (SELECT * FROM (VALUES (1::BIGINT,15::BIGINT),(2,25),(NULL,30))t(key,value)) TO "+
        sql_string(right_file.string())+" (FORMAT PARQUET)");
    const auto left_fixed=discover_parquet_table({left_file,left_file});
    const auto right_fixed=discover_parquet_table({right_file,right_file,right_file});
    const std::string left_sql="read_parquet(["+sql_string(left_file.string())+","+sql_string(left_file.string())+"])",
        right_sql="read_parquet(["+sql_string(right_file.string())+","+sql_string(right_file.string())+","+sql_string(right_file.string())+"])";
    const std::vector<std::string> predicates{
        "l.value < r.value", "l.key = r.key AND l.value < r.value",
        "l.value < r.value OR r.key IS NULL", "FALSE", "NULL::BOOLEAN", "TRUE",
        "l.value < r.value", "l.value < r.value"};
    std::vector<NativeRDDExecution> plans;
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &) {
        const auto thread = util::ThreadContext::bind_root();
        test::initialize_planner_conf();
        auto session=make<Session>(directory.path/"cartesian-conditions");
        auto left_query=make<e::QueryExecution>(session,source_only(session,left_fixed));
        auto right_query=make<e::QueryExecution>(session,source_only(session,right_fixed));
        const auto left_wrapper=cast<e::SQLPlanningRDD>(left_query->to_rdd());
        const auto right_wrapper=cast<e::SQLPlanningRDD>(right_query->to_rdd());
        auto captured=left_wrapper->sql_core()->captured_execution_conf_scope();
        const auto left=cast<NativeBatchPlanningRDD>(left_wrapper->sql_rdd());
        const auto original_right=cast<NativeBatchPlanningRDD>(right_wrapper->sql_rdd());
        auto attributes=left->region()->output();const auto right_attributes=original_right->region()->output();
        attributes.insert(attributes.end(),right_attributes.begin(),right_attributes.end());
        d::DuckDB database(nullptr);d::Connection connection(database);
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq(attributes));
        const auto less=compiler.bind_comparison(make<c::LessThan>(attributes[1],attributes[3]));
        const auto equal=compiler.bind_equality(make<c::EqualTo>(attributes[0],attributes[2]));
        const std::vector<c::Expression::Ptr> conditions{less,make<c::And>(equal,less),
            make<c::Or>(less,make<c::IsNull>(attributes[2])),make<c::Literal>(d::Value::BOOLEAN(false)),
            make<c::Literal>(d::Value(d::LogicalType::BOOLEAN)),make<c::Literal>(d::Value::BOOLEAN(true)),less,less};
        for(size_t index=0;index<conditions.size();++index) {
            auto right=original_right;
            if(index==6) {
                auto empty=make<e::FilterExec>(make<c::Literal>(d::Value::BOOLEAN(false)),right->region());
                right=cast<NativeBatchPlanningRDD>(session->native_backend()->filter(empty,right));
            }
            auto physical=make<e::joins::CartesianProductExec>(left->region(),right->region(),conditions[index]);
            auto product=cast<NativeCartesianPlanningRDD>(session->native_backend()->cartesian_product(physical,left,right));
            check(product && product->region()->fast_equals(*physical),"Cartesian lost its complete ON expression");
            NativeBatchPlanningRDD::Ptr root=product;
            if(index==7) {
                auto project=make<e::ProjectExec>(e::ProjectExec::NamedList{attributes[3],attributes[0]},product->region());
                root=cast<NativeBatchPlanningRDD>(session->native_backend()->project(project,product));
            }
            auto wrapper=make<e::SQLPlanningRDD>(root,*session->conf());
            plans.push_back(lower_native_rdd_execution(wrapper,{p::PlanId(300+index),0},p::SessionId(400+index)));
            const auto &plan=plans.back().query;
            check(plan.stages.size()==3 && plan.stages.back().tasks.size()==
                size_t(left->get_num_partitions()*right->get_num_partitions()),"conditional Cartesian changed its M x N Stage/Task domain");
            auto missing=plan;missing.stages.back().tasks.pop_back();
            (void)failure([&] { validate_plan(missing); });
        }
        auto invalid=make<e::joins::CartesianProductExec>(left->region(),original_right->region(),make<c::Literal>(d::Value::BIGINT(1)));
        auto invalid_rdd=session->native_backend()->cartesian_product(invalid,left,original_right);
        auto invalid_wrapper=make<e::SQLPlanningRDD>(invalid_rdd,*session->conf());
        rejects([&] { lower_native_rdd_execution(invalid_wrapper,{p::PlanId(500),0},p::SessionId(501)); },
            "Native join ON condition must be resolved BOOLEAN");
    });
    host.collect();host.close();
    WorkerServer first({"127.0.0.1",0},"127.0.0.1",directory.path/"cartesian-worker-a");first.start();
    WorkerServer second({"127.0.0.1",0},"127.0.0.1",directory.path/"cartesian-worker-b");second.start();
    // Runtime receives only the immutable plans after the planning heap closes.
    // Replaying one plan also exercises selected Shuffle ownership afresh.
    for(size_t iteration=0;iteration<=plans.size();++iteration) {
        const size_t index=iteration==plans.size()?0:iteration;
        test::RegisteredCoordinator coordinator(directory.path/("cartesian-run-"+std::to_string(iteration)),
            {first.endpoint(),second.endpoint()});
        const auto result=coordinator.execute(plans[index].query);
        const auto select=index==7?"r.value,l.key":"l.key,l.value,r.key,r.value";
        const auto right=index==6?"(SELECT * FROM "+right_sql+" WHERE FALSE)":right_sql;
        const auto expected="SELECT "+std::string(select)+" FROM "+left_sql+" l JOIN "+right+" r ON "+predicates[index];
        const auto actual="SELECT * FROM read_parquet("+sql_string(result.string())+")";
        check(oracle.query("WITH e AS MATERIALIZED ("+expected+"),a AS MATERIALIZED ("+actual+") "
            "(SELECT * FROM e EXCEPT ALL SELECT * FROM a) UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e)").rows==0,
            "conditional Cartesian Worker result differs from independent DuckDB row bag");
    }
}
namespace {
TableDefinition prepare_rdd_source_inputs(DuckDBExecutor &writer,const fs::path &input_root) {
    const auto a=input_root/"a.parquet",b=input_root/"b.parquet";
    for(unsigned file=0;file<2;++file)writer.query("COPY (SELECT CASE WHEN i%17=0 THEN NULL ELSE i+"+std::to_string(file*5000)+
        " END::BIGINT key,CASE WHEN i%3=0 THEN NULL ELSE i*10 END::BIGINT value FROM range(5000)t(i)) TO "+sql_string((file?b:a).string())+" (FORMAT PARQUET,ROW_GROUP_SIZE 2048)");
    auto fixed=discover_parquet_table({a,b,a});fixed.snapshot=SourceSnapshot{"uuid",11,"hdfs://nn/metadata-11.json",42};
    return fixed;
}
void run_rdd_source_case(const Directory &work,const TableDefinition &fixed,const fs::path &inputs,const std::string &mode) {
    if(mode=="--sampling") sample_composition(work,fixed,inputs);
    else if(mode=="--composition") {
        union_cutoff_ordinals(work,fixed,inputs);
        basic_composition(work,fixed);
        cartesian_partition_pairs(work,fixed);
        cartesian_conditions(work);
    } else if(mode.empty()) actual_ep(work,fixed,inputs);
    else throw std::invalid_argument("unknown shared RDD source case");
}
void run_shared_rdd_source_cases() {
    TableDefinition fixed;
    std::map<std::string,test::SharedWorkerCase> cases;
#define LEMO_IT_SHARED_CASE(family, binary, host_mode, name, selector) \
    if(std::string(#family)=="rdd_source")cases.emplace(#name,[&](test::SharedWorkerFixture &fixture,const fs::path &root) { \
        Directory work(root);run_rdd_source_case(work,fixed,fixture.inputs,selector); \
    });
#include "../../../../tests/support/it_shared_cases.def"
#undef LEMO_IT_SHARED_CASE
    test::serve_shared_worker_cases([&](test::SharedWorkerFixture &fixture) {
        fixed=prepare_rdd_source_inputs(fixture.oracle(),fixture.inputs);
        fixture.release_preparation_oracle();
    },cases,false);
}
void run_generate_metrics(const Directory &directory,const std::vector<Endpoint> &workers,
        const std::string &mode,test::SharedWorkerFixture *shared=nullptr) {
    if(mode!="--generate-metrics" && mode!="--map-generate-metrics" && mode!="--inline-stack-metrics")
        throw std::invalid_argument("unknown shared Generate metric case");
            if (mode == "--generate-metrics") {
                generate_output_rows_metrics(directory,workers,false,false,false,false,shared);
                generate_output_rows_metrics(directory,workers,true,false,false,false,shared);
            } else if (mode == "--map-generate-metrics") {
                generate_output_rows_metrics(directory,workers,false,true,false,false,shared);
                generate_output_rows_metrics(directory,workers,true,true,false,false,shared);
            } else {
                generate_output_rows_metrics(directory,workers,false,false,true,false,shared);
                generate_output_rows_metrics(directory,workers,false,false,false,true,shared);
            }
}
void run_shared_rdd_cases() {
    std::map<std::string,test::SharedWorkerCase> cases;
#define LEMO_IT_SHARED_CASE(family, binary, host_mode, name, selector) \
    if(std::string(#family)=="rdd_inputs")cases.emplace(#name,[](test::SharedWorkerFixture &fixture,const fs::path &root) { \
        const std::string mode(selector);Directory work(root); \
        if(mode=="--sample-aggregate")sample_aggregate_composition(work,SampleAggregatePart::Base,&fixture); \
        else if(mode=="--sample-count-star")sample_aggregate_composition(work,SampleAggregatePart::CountStar,&fixture); \
        else if(mode=="--sample-count-value")sample_aggregate_composition(work,SampleAggregatePart::CountValue,&fixture); \
        else if(mode=="--sample-count-other")sample_aggregate_composition(work,SampleAggregatePart::CountOther,&fixture); \
        else run_generate_metrics(work,fixture.endpoints(),mode,&fixture); \
    });
#include "../../../../tests/support/it_shared_cases.def"
#undef LEMO_IT_SHARED_CASE
    test::serve_shared_worker_cases([](test::SharedWorkerFixture &fixture) {
        prepare_rdd_base_inputs(fixture.oracle(),fixture.inputs);
        prepare_sample_inputs(fixture.oracle(),fixture.inputs);
        fixture.release_preparation_oracle();
    },cases);
}
} // namespace

int main(int argc, char **argv) {
    try {
        const std::string mode = argc == 2 ? argv[1] : "";
        if (argc > 2 || (argc == 2 && mode != "--shared-rdd-source-cases" && mode != "--shared-rdd-input-cases" && mode != "--sampling" && mode != "--sample-aggregate" &&
                mode != "--sample-count-star" && mode != "--sample-count-value" &&
                mode != "--sample-count-other" && mode != "--composition" && mode != "--metrics" &&
                mode != "--generate-metrics" && mode != "--map-generate-metrics" &&
                mode != "--inline-stack-metrics" && mode != "--expand"))
            throw std::invalid_argument("unknown native RDD fixture mode");
        auto thread_root=util::ThreadContext::bind_root();
        if(mode=="--shared-rdd-input-cases") {run_shared_rdd_cases();return 0;}
        if(mode=="--shared-rdd-source-cases") {run_shared_rdd_source_cases();return 0;}
        Directory directory;
        if (mode == "--metrics") {
            metrics_completion(directory);
        } else if (mode == "--expand") {
            expand_composition(directory);
        } else if (mode == "--generate-metrics" || mode == "--map-generate-metrics" ||
                mode == "--inline-stack-metrics") {
            WorkerServer first({"127.0.0.1",0}, "127.0.0.1", directory.path/"generate-metrics-worker-a");
            WorkerServer second({"127.0.0.1",0}, "127.0.0.1", directory.path/"generate-metrics-worker-b");
            first.start();
            second.start();
            const std::vector<Endpoint> workers{first.endpoint(), second.endpoint()};
            run_generate_metrics(directory,workers,mode);
        } else if (mode == "--sample-aggregate") {
            sample_aggregate_composition(directory, SampleAggregatePart::Base);
        } else if (mode == "--sample-count-star") {
            sample_aggregate_composition(directory, SampleAggregatePart::CountStar);
        } else if (mode == "--sample-count-value") {
            sample_aggregate_composition(directory, SampleAggregatePart::CountValue);
        } else if (mode == "--sample-count-other") {
            sample_aggregate_composition(directory, SampleAggregatePart::CountOther);
        } else {
            DuckDBExecutor writer((directory.path/"writer").string());
            auto fixed=prepare_rdd_source_inputs(writer,directory.path);
            if (mode == "--sampling") {
                sample_composition(directory,fixed,directory.path);
            } else if (mode == "--composition") {
                union_cutoff_ordinals(directory,fixed,directory.path);
                basic_composition(directory,fixed);
                cartesian_partition_pairs(directory,fixed);
                cartesian_conditions(directory);
            } else {
                actual_ep(directory,fixed,directory.path);
            }
        }
        directory.success=true;
        std::cout<<"native RDD to validated Worker EP passed\n";
        return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
