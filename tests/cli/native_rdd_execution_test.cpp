#include <cstdlib>
#include <unistd.h>
#include "cspark/rdd/native_spark_context.hpp"
#include "cspark/cli/native_read_planning.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "cspark/execution/query_execution.hpp"
#include "cspark/cli/native_rdd_execution.hpp"
#include "cspark/master/execution_regions.hpp"
#include "cspark/worker/task_execution.hpp"
#include "cspark/plan/source_inputs.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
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
#include "cspark/catalyst/expressions/bound_attribute.hpp"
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
        auto pattern=(fs::temp_directory_path()/"cspark-rdd-ep-XXXXXX").string();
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
struct Trace {
    std::atomic<int> compilations{0}, executors{0}, leases{0}, live_leases{0}, resolutions{0};
    std::atomic<bool> lease_closed_while_active{false}, fail_compile{false}, fail_lease{false};
    std::string compilation_conf;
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
        : root_(std::move(root)), trace_(std::move(trace)), context_(std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture())) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++trace_->compilations;
        trace_->compilation_conf = sql::internal::SQLConf::get()->get_conf_string("spark.sql.optimizer.maxIterations").value_or("unset");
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
    const std::shared_ptr<NativeSparkContext> context_;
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
        auto provider=make_native_fixed_read_builder({{"orders",fixed}},[counter,policy=source_split](physical::SourcePartitionDomain domain){
            ++*counter;return policy(domain);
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
    physical::SourceDomainSplitProvider source_split = physical::fixed_source_domain_partitions;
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
namespace p = physical;
namespace pc = p::compilation;
Rows worker_execute(const NativeRDDExecution &compiled,const fs::path &directory) {
    fs::create_directories(directory);
    check(compiled.query.validation && validate_plan(compiled.query).size()==1,"native RDD EP was not formally validated");
    Rows rows;d::DuckDB database(nullptr);d::Connection reader(database);
    const auto &stage=compiled.query.stages.front();
    for (const auto &task : stage.tasks) {
        auto spec=plan_task_spec(compiled.query,stage,task,{"native-rdd-ep",stage.id,task.id,0},directory/std::to_string(task.id));
        execute_task(spec); // Original Worker binding, restore, execution and publication.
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
LP source_only(const std::shared_ptr<Session> &session,const TableDefinition &fixed) {
    BoundRelation descriptor{9,"orders","o",fixed};descriptor.definition.files.clear();descriptor.definition.object_uris.clear();
    descriptor.definition.file_statistics.clear();descriptor.definition.file_row_groups.clear();
    auto counter=session->splits;
    auto read=make_native_fixed_read_builder({{"orders",fixed}},[counter](p::SourcePartitionDomain domain){++*counter;return p::fixed_source_domain_partitions(domain);});
    return c::DataSourceV2Relation::create(std::make_shared<NativeQueryTable>(descriptor,read));
}
void bad_external_contract(const std::shared_ptr<e::SQLExecutionRDD> &wrapper) {
    auto root=std::dynamic_pointer_cast<NativeBatchRDD>(wrapper->sql_rdd);
    auto captured=wrapper->captured_execution_conf_scope();auto compiled=compile_native_rdd_region(*root);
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
    for(auto physical=root->region();!std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(physical);physical=physical->children()[0])steps.push_back(physical);
    std::reverse(steps.begin(),steps.end());p::LocalRegionSpec spec;
    for(const auto &step:steps) {
        const p::RegionRef ref{session,p::RegionId(1+spec.steps.size())};node.regions.push_back(ref);
        spec.steps.push_back({std::dynamic_pointer_cast<const e::ProjectExec>(step)?p::LocalStepKind::Project:p::LocalStepKind::Filter,ref});
    }
    p::FragmentRequest request;request.identity=identity;request.session=session;request.kind=p::PhysicalNodeKind::PartitionLocal;
    request.node=node;request.selected_node=std::make_shared<p::PartitionLocalNode>(node,spec);request.output_schema=compiled.computation->fragment().output_schema;
    p::FragmentInput external;external.port=0;external.producer=input.producer;external.columns=inputs;external.source_columns=inputs;
    external.bindings=input.bindings;external.schema=root->source_rdd().input()->definition().schema;request.inputs={external};
    auto check_bad=[&](p::FragmentRequest selected,const std::string &expected,bool called) {
        pc::PhysicalComputationPlan graph;graph.identity=identity;graph.session=session;graph.execution.result_stage=1;
        pc::PhysicalComputation body;body.id=1;body.request=std::move(selected);pc::ComputationPartition task;task.id=0;
        const auto part=std::dynamic_pointer_cast<const NativeSourceRDDPartition>(root->partitions()->front());
        const auto &source=*part->input()->input();
        p::append_fixed_source_inputs(task.inputs,task.input_ports,{source.ranges(),source.definition().empty_source},part->input()->partition(),source.definition().parquet_read_schema,0);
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
void union_cutoff_ordinals(const Directory &directory,const TableDefinition &fixed) {
    auto session=std::make_shared<Session>(directory.path/"union-cutoff-services");
    e::QueryExecution source_query(session,source_only(session,fixed));
    const auto source_wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(source_query.to_rdd());
    const auto source=std::dynamic_pointer_cast<NativeDataSourceRDD>(source_wrapper->sql_rdd);
    check(bool(source),"Union cutoff fixture lost its actual fixed-source RDD");
    auto captured=source_wrapper->captured_execution_conf_scope();
    const auto attributes=source->region()->output();
    auto repeated_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{attributes[0],attributes[0]},source->region());
    auto distinct_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{attributes[1],attributes[0]},source->region());
    auto repeated=session->native_backend->project(repeated_node,source);
    auto distinct=session->native_backend->project(distinct_node,source);
    auto union_node=std::make_shared<e::UnionExec>(e::SparkPlan::Children{repeated_node,distinct_node});
    auto united=std::dynamic_pointer_cast<NativeUnionRDD>(session->native_backend->union_all(union_node,{repeated,distinct}));
    check(united && united->get_num_partitions()==source->get_num_partitions()*2,
        "Union cutoff changed the complete actual branch occurrence domain");
    const auto common=united->region()->output();
    check(common.size()==2 && common[0]->expr_id()==common[1]->expr_id() &&
        c::AttributeSeq(common).index_of(common[1]->expr_id())==0,
        "Union cutoff fixture lost the actual repeated ExprId/first-ordinal binding");
    auto common_wrapper=std::make_shared<e::SQLExecutionRDD>(united,*session->conf);
    auto common_ep=lower_native_rdd_execution(common_wrapper,{p::PlanId(280),0},p::SessionId(281));
    check(common_ep.result.columns.size()==2 && common_ep.result.columns[0].value!=common_ep.result.columns[1].value,
        "Union common positions collapsed before the upper consumer");
    const auto input="read_parquet(["+sql_string((directory.path/"a.parquet").string())+","+
        sql_string((directory.path/"b.parquet").string())+","+sql_string((directory.path/"a.parquet").string())+"])";
    auto expected=[&](const std::string &sql) {
        auto result=session->connection->Query(sql);if(result->HasError())result->ThrowError();
        Rows rows;
        while(auto chunk=result->Fetch())for(d::idx_t row=0;row<chunk->size();++row) {
            const auto first=chunk->GetValue(0,row),second=chunk->GetValue(1,row);
            rows.push_back((first.IsNull()?"NULL":first.ToString())+std::string("|")+(second.IsNull()?"NULL":second.ToString()));
        }
        std::sort(rows.begin(),rows.end());return rows;
    };
    auto project_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(common[1],"selected"),std::make_shared<c::Alias>(common[0],"selected")},united->region());
    auto projected=session->native_backend->project(project_node,united);
    auto projected_wrapper=std::make_shared<e::SQLExecutionRDD>(projected,*session->conf);
    auto project_ep=lower_native_rdd_execution(projected_wrapper,{p::PlanId(282),0},p::SessionId(283));
    check(project_ep.query.stages.size()==1 && project_ep.query.stages[0].tasks.size()==size_t(united->get_num_partitions()) &&
        project_ep.result.columns.size()==2 && project_ep.result.columns[0].value==project_ep.result.columns[1].value &&
        project_ep.output_expr_ids[0]!=common[0]->expr_id() && project_ep.output_expr_ids[1]!=common[0]->expr_id() &&
        project_ep.public_schema.fields[0].name=="selected" && project_ep.public_schema.fields[1].name=="selected",
        "Union upper Project lost its actual output/provenance or added materialization");
    check(worker_execute(project_ep,directory.path/"union-cutoff-project")==expected(
        "SELECT key,key FROM "+input+" UNION ALL SELECT value,value FROM "+input),
        "Union upper Project did not bind repeated ExprId to the actual first common ordinal");
    auto filter_node=std::make_shared<e::FilterExec>(std::make_shared<c::IsNull>(common[1]),united->region());
    auto filtered=session->native_backend->filter(filter_node,united);
    auto filtered_wrapper=std::make_shared<e::SQLExecutionRDD>(filtered,*session->conf);
    auto filter_ep=lower_native_rdd_execution(filtered_wrapper,{p::PlanId(284),0},p::SessionId(285));
    check(filter_ep.query.stages.size()==1 && filter_ep.query.stages[0].tasks.size()==size_t(united->get_num_partitions()) &&
        filter_ep.result.columns.size()==2 && filter_ep.result.columns[0].value!=filter_ep.result.columns[1].value &&
        filter_ep.output_expr_ids[0]==common[0]->expr_id() && filter_ep.output_expr_ids[1]==common[1]->expr_id(),
        "Union upper Filter collapsed positional outputs with the same ExprId");
    check(worker_execute(filter_ep,directory.path/"union-cutoff-filter")==expected(
        "SELECT key,key FROM "+input+" WHERE key IS NULL UNION ALL SELECT value,key FROM "+input+" WHERE value IS NULL"),
        "Union upper Filter changed first-ordinal predicate binding or a distinct common output slot");
}
void actual_ep(const Directory &directory,const TableDefinition &fixed) {
    auto session=std::make_shared<Session>(directory.path/"services");session->conf->set_conf_string("spark.sql.optimizer.maxIterations","101");
    session->source_split=[](p::SourcePartitionDomain domain){
        auto split=p::parquet_source_domain_partitions(domain,1);
        for(size_t i=0;i<split.size();++i)split[i].id=100+uint32_t(i)*7;
        return split;
    };
    e::QueryExecution query(session,session->read(fixed));auto wrapper=std::dynamic_pointer_cast<e::SQLExecutionRDD>(query.to_rdd());
    auto root=std::dynamic_pointer_cast<NativeBatchRDD>(wrapper->sql_rdd);
    const Schema pg_schema{{101,"pg_value",{},true},{109,"pg_key_a",{},true},{111,"pg_key_b",{},true}};
    auto ambient=std::make_shared<sql::internal::SQLConf>();ambient->set_conf_string("spark.sql.optimizer.maxIterations","7");
    sql::internal::SQLConf::ExistingScope wrong_conf(ambient);
    auto compiled=lower_native_rdd_execution(wrapper,{p::PlanId(80),0},p::SessionId(81),pg_schema);
    check(sql::internal::SQLConf::get()==ambient && session->trace->compilation_conf=="101" && session->trace->compilations==1 &&
        session->trace->executors==0 && session->trace->leases==0 && *session->splits==1,"EP compilation used ambient config, executed, recompiled or re-split input");
    check(compiled.query.stages.size()==1 && compiled.query.stages[0].tasks.size()==root->get_num_partitions() &&
        compiled.query.stages[0].native_fragment->output_schema==pg_schema && compiled.public_schema.fields.size()==3 &&
        compiled.public_schema.fields[0].name=="duplicate" && compiled.public_schema.fields[1].name=="duplicate" &&
        compiled.output_expr_ids[0]==root->region()->output()[0]->expr_id() && compiled.result.bindings[2].target_ordinal==2,
        "EP lost chosen PG storage schema, public labels, ExprIds or duplicate output ordinals");
    check(compiled.query.snapshots.size()==1 && compiled.query.snapshots[0].snapshot_id==42 &&
        compiled.query.stages[0].native_fragment->payload.find(directory.path.string())==std::string::npos,"EP snapshot/payload source boundaries changed");
    for(const auto &task:compiled.query.stages[0].tasks) {
        check(task.id<root->get_num_partitions() && task.input_ports.size()==1 && task.input_ports[0].port==1,"source split ID escaped into Task/port identity");
        for(const auto &input:task.inputs)check(!input.producer && input.range.has_value(),"narrow region materialized or discarded selected rowgroup range");
    }
    Rows expected;
    for(unsigned file:{0U,1U,0U})for(unsigned i=0;i<5000;++i)if(i%17) {
        const auto key=std::to_string(i+file*5000);expected.push_back((i%3?std::to_string(i*10):"NULL")+"|"+key+"|"+key);
    }
    std::sort(expected.begin(),expected.end());
    check(worker_execute(compiled,directory.path/"worker")==expected,"actual Worker execution changed fixed rowgroup coverage, NULLs or duplicate occurrences");
    check(worker_execute(compiled,directory.path/"replay")==expected && *session->splits==1,"Worker replay changed selected source input or re-split it");
    auto bad=pg_schema;bad[0].type={TypeKind::Varchar};
    rejects([&]{lower_native_rdd_execution(wrapper,{p::PlanId(82),0},p::SessionId(83),bad);},"type/nullability");
    bad=pg_schema;bad[0].nullable=false;
    rejects([&]{lower_native_rdd_execution(wrapper,{p::PlanId(82),0},p::SessionId(83),bad);},"type/nullability");
    bad=pg_schema;bad.pop_back();
    rejects([&]{lower_native_rdd_execution(wrapper,{p::PlanId(82),0},p::SessionId(83),bad);},"width");
    session->trace->fail_compile=true;
    rejects([&]{lower_native_rdd_execution(wrapper,{p::PlanId(82),0},p::SessionId(83));},"actual compile service failure");
    check(sql::internal::SQLConf::get()==ambient,"failed factory did not restore ambient config");
    rejects([&]{lower_native_rdd_execution(root,{p::PlanId(82),0},p::SessionId(83));},"true SQLExecutionRDD");
    auto original=wrapper->sql_rdd;wrapper->sql_rdd=std::make_shared<e::SQLExecutionRDD>(original,*session->conf);
    rejects([&]{lower_native_rdd_execution(wrapper,{p::PlanId(82),0},p::SessionId(83));},"known native Source/Narrow");
    wrapper->sql_rdd=original;
    bad_external_contract(wrapper);
    const auto zero_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{},root->region());
    const auto zero_rdd=session->native_backend->project(zero_node,root);
    const auto zero_wrapper=std::make_shared<e::SQLExecutionRDD>(zero_rdd,*session->conf);
    const auto before_zero=session->trace->compilations.load();
    rejects([&]{lower_native_rdd_execution(zero_wrapper,{p::PlanId(82),0},p::SessionId(83));},"zero-column public result");
    check(session->trace->compilations==before_zero,"public zero-column rejection ran native factory or published its private carrier");
    auto plain_session=std::make_shared<Session>(directory.path/"plain");
    e::QueryExecution plain(plain_session,source_only(plain_session,fixed));auto plain_wrapper=plain.to_rdd();
    auto plain_ep=lower_native_rdd_execution(plain_wrapper,{p::PlanId(84),0},p::SessionId(85));
    check(plain_ep.query.stages.size()==1 && worker_execute(plain_ep,directory.path/"plain-worker").size()==15000,"pure Scan Source computation failed actual Worker execution");
    auto empty=fixed;empty.files.clear();empty.file_statistics.clear();empty.file_row_groups.clear();empty.empty_source=true;
    auto empty_session=std::make_shared<Session>(directory.path/"empty");e::QueryExecution empty_query(empty_session,source_only(empty_session,empty));
    auto empty_ep=lower_native_rdd_execution(empty_query.to_rdd(),{p::PlanId(86),0},p::SessionId(87));
    check(empty_ep.query.stages[0].tasks.size()==1 && empty_ep.query.stages[0].tasks[0].inputs[0].empty &&
        worker_execute(empty_ep,directory.path/"empty-worker").empty(),"typed empty EP fabricated file/rows or lost its genuine source partition");
}
}
int main() {
    try {
        auto thread_root=util::ThreadContext::bind_root();
        Directory directory;DuckDBExecutor writer((directory.path/"writer").string());
        const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
        for(unsigned file=0;file<2;++file)writer.query("COPY (SELECT CASE WHEN i%17=0 THEN NULL ELSE i+"+std::to_string(file*5000)+
            " END::BIGINT key,CASE WHEN i%3=0 THEN NULL ELSE i*10 END::BIGINT value FROM range(5000)t(i)) TO "+sql_string((file?b:a).string())+" (FORMAT PARQUET,ROW_GROUP_SIZE 2048)");
        auto fixed=discover_parquet_table({a,b,a});fixed.snapshot=SourceSnapshot{"uuid",11,"hdfs://nn/metadata-11.json",42};
        actual_ep(directory,fixed);union_cutoff_ordinals(directory,fixed);directory.success=true;std::cout<<"native RDD to validated Worker EP passed\n";return 0;
    } catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}
}
