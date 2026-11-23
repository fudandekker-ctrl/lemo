#include <cstdlib>
#include <unistd.h>
#include "../rdd/context_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "cspark/execution/query_execution.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/spark_optimizer.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/native_planning/catalyst_analyzer_settings.hpp"
#include "cspark/native_planning/catalyst_optimizer_settings.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/analysis/function_resolution.hpp"
#include "cspark/catalyst/analysis/function_registry.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/executor/executor.hpp"
#include <duckdb/common/identifier.hpp>
#include <algorithm>
#include <atomic>
#include <iostream>
#include <mutex>
namespace {
using namespace cspark;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
namespace fs = std::filesystem;
using LP = c::LogicalPlan::Ptr;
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
        auto pattern=(fs::temp_directory_path()/"cspark-query-native-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("native QueryExecution fixture directory");path=pattern;
    }
    ~Directory() {
        if (success) {std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"native QueryExecution fixture retained: "<<path<<'\n';
    }
};
class SparkHost final : public test::RDDProvenanceContext {
public: int32_t new_rdd_id() override { return next_++; }
private: std::atomic<int32_t> next_{0};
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
    std::mutex mutex;
    std::vector<std::weak_ptr<DuckDBExecutor>> engines;
};
class CompileSession final : public NativeRDDCompileSession {
public:
    CompileSession() : database_(nullptr), connection_(database_) {}
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_; d::Connection connection_;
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
    Services(fs::path root, std::shared_ptr<Trace> trace)
        : root_(std::move(root)), trace_(std::move(trace)), context_(std::make_shared<SparkHost>()) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++trace_->compilations;
        if (trace_->fail_compile.exchange(false)) throw std::runtime_error("actual compile service failure");
        return std::make_unique<CompileSession>();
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
    const std::shared_ptr<SparkHost> context_;
};
class Hints final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
};
// Resolved metadata only. This fixture installs no namespace/view lookup; an
// accidental dependency on one is a real failure, not a fabricated database.
class MetadataCatalog final : public c::SessionCatalog {
public:
    MetadataCatalog() : SessionCatalog(std::make_shared<c::SimpleFunctionRegistry>()) {}
    std::string get_current_database() const override { throw std::logic_error("namespace unavailable in resolved metadata fixture"); }
    void set_current_database(const std::string &) override { throw std::logic_error("no fixture namespace mutation"); }
    void set_current_database_with_name_check(const std::string &,const std::function<void(const std::string &)> &) override { throw std::logic_error("no fixture namespace mutation"); }
};
class Plugin final : public c::CatalogPlugin {
public:
    void initialize(std::string,c::CaseInsensitiveStringMap) override { throw std::logic_error("resolved fixture does not initialize catalogs"); }
    std::string name() const override { return "spark_catalog"; }
};
class ReadAnalyzer final : public c::Analyzer {
public: using Analyzer::Analyzer;
protected:
    bool is_view(const std::vector<std::string> &) const override { throw c::UnsupportedAnalysisPath("view metadata unavailable in resolved read fixture"); }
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
// Test-owned Session facade only. Analyzer/Optimizer/Planner are the original
// assemblies. Cache substitution represents this fixture's zero cache entries;
// it is not an identity implementation installed in the production Session.
class Session final : public e::QueryExecutionSession {
public:
    explicit Session(const fs::path &root) : connection(std::make_shared<d::Connection>(database)),
            conf(test::initialize_planner_conf()), trace(std::make_shared<Trace>()),
            services(std::make_shared<Services>(root,trace)), splits(std::make_shared<std::atomic<int>>(0)) {
        configure_exclusions(conf);
        sql::internal::SQLConf::ExistingScope active(conf);
        auto catalog=std::make_shared<MetadataCatalog>();
        manager=std::make_shared<c::CatalogManager>(std::make_shared<Plugin>(),catalog);
        auto hints=std::make_shared<Hints>();
        analysis=std::make_shared<ReadAnalyzer>(manager,make_native_read_analyzer_settings(connection,manager,hints,conf,
            [](const std::string &left,const std::string &right){return d::Identifier(left)==d::Identifier(right);}));
        optimization=std::make_shared<e::SparkOptimizer>(manager,catalog,std::make_shared<sql::ExperimentalMethods>(),
            make_native_read_optimizer_settings(connection,manager,hints,conf));
        e::SparkPlannerSettings settings;settings.join_selection.join_selection.num_shuffle_partitions=2;
        e::SparkPlannerBackend backend;backend.hint_error_handler=hints;
        planning=std::make_shared<e::SparkPlanner>(settings,backend,std::make_shared<sql::ExperimentalMethods>());
        native_backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    }
    struct Scope final : ActiveScope {
        Scope(std::shared_ptr<sql::internal::SQLConf> conf,int &depth) : conf_scope(std::move(conf)),depth(depth) {++depth;}
        ~Scope() override {--depth;}
        sql::internal::SQLConf::ExistingScope conf_scope;
        int &depth;
    };
    std::unique_ptr<ActiveScope> activate() const override {
        ++activations;if (reject_activation) return {};return std::make_unique<Scope>(conf,active);
    }
    std::shared_ptr<const c::Analyzer> analyzer() const override {check(active>0,"Analyzer requires actual active conf");return analysis;}
    std::shared_ptr<const c::Optimizer> optimizer() const override {check(active>0,"Optimizer requires actual active conf");return optimization;}
    std::shared_ptr<const e::SparkPlanner> planner() const override {check(active>0,"Planner requires actual active conf");++planner_calls;return planning;}
    std::optional<e::NativeBatchPreparationOptions> native_batch_preparation_options() const override {
        check(active>0,"profile snapshot requires planning scope");++option_calls;
        if (profile_error) std::rethrow_exception(profile_error);
        return native_enabled?std::optional<e::NativeBatchPreparationOptions>(native_options):std::nullopt;
    }
    std::shared_ptr<const e::SparkPlanRDDBackend> native_rdd_backend() const override {
        check(active>0,"backend snapshot requires planning scope");++backend_calls;return native_backend;
    }
    std::shared_ptr<const sql::internal::SQLConf> sql_conf() const override {
        check(active>0,"native to_rdd requires active session through SQLConf capture");++conf_calls;
        if (conf_error) std::rethrow_exception(conf_error);return conf;
    }
    LogicalRules plan_normalization_rules() const override {return {};}
    LP use_cached_data(const LP &plan) const override {check(active>0,"fixture cache lookup requires active conf");++cache_calls;return plan;}
    bool unsupported_operation_check_enabled() const override {return false;}
    void check_for_batch(const LP &) const override {throw std::logic_error("optional unsupported-operation checker is not installed in fixture");}
    void analysis_error(const e::QueryExecution &,std::exception_ptr) const override {++analysis_errors;}
    LP read(const TableDefinition &fixed) const {
        BoundRelation descriptor{9,"orders","o",fixed};
        descriptor.definition.files.clear();descriptor.definition.object_uris.clear();
        descriptor.definition.file_statistics.clear();descriptor.definition.file_row_groups.clear();
        auto counter=splits;
        auto provider=make_native_fixed_read_builder({{"orders",fixed}},[counter](physical::SourcePartitionDomain domain){
            ++*counter;return physical::fixed_source_domain_partitions(domain);
        });
        auto relation=c::DataSourceV2Relation::create(std::make_shared<NativeQueryTable>(descriptor,provider));
        auto attrs=relation->output();
        return std::make_shared<c::Project>(c::Project::ProjectList{
            std::make_shared<c::Alias>(attrs[1],"duplicate"),std::make_shared<c::Alias>(attrs[0],"duplicate"),
            std::make_shared<c::Alias>(attrs[0],"duplicate")},
            std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(attrs[0]),relation));
    }
    d::DuckDB database{nullptr};
    const std::shared_ptr<d::Connection> connection;
    const std::shared_ptr<sql::internal::SQLConf> conf;
    std::shared_ptr<c::CatalogManager> manager;
    std::shared_ptr<const c::Analyzer> analysis;
    std::shared_ptr<const c::Optimizer> optimization;
    std::shared_ptr<const e::SparkPlanner> planning;
    const std::shared_ptr<Trace> trace;
    const std::shared_ptr<Services> services;
    const std::shared_ptr<std::atomic<int>> splits;
    std::shared_ptr<const e::SparkPlanRDDBackend> native_backend;
    e::NativeBatchPreparationOptions native_options;
    bool native_enabled=true,reject_activation=false;
    std::exception_ptr conf_error,profile_error;
    mutable int active=0,activations=0,cache_calls=0,planner_calls=0,option_calls=0,backend_calls=0,conf_calls=0,analysis_errors=0;
};
class Events final : public c::QueryPlanningTrackerCallback {
public:
    void analyzed(c::QueryPlanningTracker &,const LP &) override {++analyses;}
    void ready_for_execution(c::QueryPlanningTracker &tracker) override {
        ++ready;check(tracker.phases().size()==3,"native ready must retain the three original phase names");
    }
    int analyses=0,ready=0;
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
    auto session=std::make_shared<Session>(directory.path/"read");
    auto events=std::make_shared<Events>();auto tracker=std::make_shared<c::QueryPlanningTracker>(events);
    e::QueryExecution query(session,session->read(fixed),tracker);
    check(session->option_calls==0 && session->backend_calls==0,"profile providers were read eagerly by QueryExecution constructor");
    auto prepared=query.executed_plan();
    check(query.analyzed()->analyzed() && !prepared->exists([](const e::SparkPlan::Ptr &node){return bool(std::dynamic_pointer_cast<const e::PlanLater>(node));}) &&
        *session->splits==0 && session->conf_calls==0 && session->option_calls==1 && session->backend_calls==1,
        "original analysis/planner resolution/preparations consumed rows or failed lazy profile snapshot");
    session->native_options.adaptive_execution=true;session->native_backend.reset(); // provider drift must not change this query
    const auto phase_count=tracker->phases().size();
    auto wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(query.to_rdd());
    auto narrow=wrapper?std::dynamic_pointer_cast<NativeNarrowRDD>(wrapper->sql_rdd):nullptr;
    check(wrapper && narrow && narrow->source_rdd().get_num_partitions()==3 && *session->splits==1 &&
        session->conf_calls==1 && session->option_calls==1 && session->backend_calls==1 && events->analyses==1 && events->ready==1 &&
        session->active==0 && tracker->phases().size()==phase_count && query.to_rdd()==wrapper,
        "native to_rdd lost original wrapper/lineage, active scope, phase count or frozen same-query backend");
    const auto parts=wrapper->partitions();Rows rows;
    for (int32_t i=0;i<3;++i) {
        auto context=std::make_shared<Context>(i,3);auto iterator=wrapper->iterator(*parts->at(i),*context);
        auto batch=drain(iterator);rows.insert(rows.end(),batch.begin(),batch.end());context->mark_task_completed();iterator.reset();
    }
    std::sort(rows.begin(),rows.end());Rows expected{"NULL|1|1","NULL|1|1","20|2|2","20|2|2","20|2|2","30|3|3"};std::sort(expected.begin(),expected.end());
    check(rows==expected && *session->splits==1 && session->trace->compilations==3 && session->trace->live_leases==0 &&
        !session->trace->lease_closed_while_active,"real Analyzer/Optimizer/Planner/QueryExecution to native Task changed rows/NULLs/duplicates or lease lifetime");
}
void failure_boundaries(const Directory &directory,const TableDefinition &fixed) {
    auto missing=std::make_shared<Session>(directory.path/"missing");missing->native_backend.reset();
    e::QueryExecution query(missing,missing->read(fixed));
    const auto one=failure([&]{query.to_rdd();}),two=failure([&]{query.to_rdd();});
    check(one==two && missing->backend_calls==1 && missing->conf_calls==0 && *missing->splits==0 && missing->active==0,
        "missing native backend failure did not precede parent/SQLConf or retain LazyTry identity");
    rejects([&]{query.to_rdd();},"native RDD backend unavailable");
    auto inactive=std::make_shared<Session>(directory.path/"inactive");
    e::QueryExecution inactive_query(inactive,inactive->read(fixed));inactive_query.executed_plan();
    inactive->reject_activation=true;
    const auto scope_error=failure([&]{inactive_query.to_rdd();});
    check(failure([&]{inactive_query.to_rdd();})==scope_error && inactive->conf_calls==0 && *inactive->splits==0,
        "native execution construction did not retain its failed active-scope LazyTry boundary");
    rejects([&]{inactive_query.to_rdd();},"session activation scope unavailable");
    auto bad_conf=std::make_shared<Session>(directory.path/"conf");
    bad_conf->conf_error=std::make_exception_ptr(std::runtime_error("actual SQLConf provider failure"));
    e::QueryExecution conf_query(bad_conf,bad_conf->read(fixed));
    const auto conf_error=failure([&]{conf_query.to_rdd();});
    check(conf_error==bad_conf->conf_error && failure([&]{conf_query.to_rdd();})==conf_error &&
        *bad_conf->splits==1 && bad_conf->conf_calls==1 && bad_conf->active==0,
        "native to_rdd changed parent-before-conf evaluation or cached failure behavior");
    auto bad_profile=std::make_shared<Session>(directory.path/"profile");
    bad_profile->profile_error=std::make_exception_ptr(std::runtime_error("actual profile provider failure"));
    e::QueryExecution profile_query(bad_profile,bad_profile->read(fixed));
    check(failure([&]{profile_query.executed_plan();})==bad_profile->profile_error &&
        failure([&]{profile_query.executed_plan();})==bad_profile->profile_error && bad_profile->option_calls==1 &&
        bad_profile->backend_calls==0 && bad_profile->conf_calls==0 && bad_profile->active==0,
        "profile snapshot failure escaped its original planning/LazyTry scope");
    auto general=std::make_shared<Session>(directory.path/"general");general->native_enabled=false;
    e::QueryExecution general_query(general,general->read(fixed));
    rejects([&]{general_query.executed_plan();},"complete QueryExecution.scala");
    check(general->backend_calls==0 && general->conf_calls==0,"general profile silently installed a native backend");
    for (bool one_row : {false,true}) {
        auto source_free=std::make_shared<Session>(directory.path/(one_row?"one-row":"local"));
        LP logical = one_row ? std::static_pointer_cast<const c::LogicalPlan>(std::make_shared<c::OneRowRelation>()) :
            std::static_pointer_cast<const c::LogicalPlan>(std::make_shared<c::Filter>(
                std::make_shared<c::Literal>(d::Value::BOOLEAN(false)), source_free->read(fixed)));
        e::QueryExecution refused(source_free,logical);
        // A constant-false real read reaches LocalTableScan; OneRow has no
        // physical strategy yet. Both refuse at their actual owning boundary.
        rejects([&]{refused.to_rdd();}, one_row ? "No plan for" : "native LocalTableScan empty/zero-partition input is not yet supported");
        check(source_free->trace->executors==0 && source_free->conf_calls==0,"uninstalled source-free RDD fabricated data or an empty native input");
    }
}
}
int main() {
    try {Directory directory;auto fixed=files(directory);actual_query(directory,fixed);failure_boundaries(directory,fixed);
        directory.success=true;std::cout<<"native QueryExecution read chain passed\n";return 0;
    } catch (const std::exception &error) {std::cerr<<error.what()<<'\n';return 1;}
}
