#include <cstdlib>
#include <unistd.h>
#include "../rdd/context_fixture.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/query_execution.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/execution/native_preparations.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/executor/executor.hpp"
#include <duckdb.hpp>
#include <algorithm>
#include <atomic>
#include <future>
#include <iostream>
#include <mutex>

namespace {
using namespace cspark;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); } catch (const std::exception &error) {
        check(std::string(error.what()).find(message) != std::string::npos, "unexpected native RDD failure"); return;
    }
    throw std::runtime_error("expected native RDD rejection: " + message);
}
struct Directory {
    fs::path path; bool success = false;
    Directory() {
        auto pattern = (fs::temp_directory_path()/"cspark-native-rdd-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("native RDD fixture directory"); path = pattern;
    }
    ~Directory() {
        if (success) { std::error_code error; fs::remove_all(path,error); }
        else std::cerr << "native RDD fixture retained: " << path << '\n';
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
class InterruptOnRegistration final : public Context {
public:
    InterruptOnRegistration() : Context(0,3) {}
    using Context::add_task_completion_listener;
    TaskContext &add_task_completion_listener(std::shared_ptr<util::TaskCompletionListener> listener) override {
        auto &result = TaskContextImpl::add_task_completion_listener(std::move(listener));
        if (++registered_ == 2) mark_interrupted("resource creation cancelled");
        return result;
    }
private: int registered_ = 0;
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
class ForwardedFixedScan final : public c::Scan {
public:
    ForwardedFixedScan(c::PlanSchema schema, c::Batch::Ptr other, std::shared_ptr<std::atomic<int>> calls)
        : schema_(std::move(schema)), other_(std::move(other)), calls_(std::move(calls)) {}
    c::PlanSchema read_schema() const override { return schema_; }
    std::string description() const override { return "NativeFixedScan"; }
    c::Batch::Ptr to_batch() const override { ++*calls_; return other_; }
private:
    const c::PlanSchema schema_;
    const c::Batch::Ptr other_;
    const std::shared_ptr<std::atomic<int>> calls_;
};
// A Master-side owner has real planning capability and no task-local engine.
class PlanningServices final : public NativeRDDPlanningServices {
public:
    explicit PlanningServices(std::shared_ptr<SparkContext> context) : context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations;
        return std::make_unique<CompileSession>();
    }
    mutable int compilations = 0;
private:
    const std::shared_ptr<SparkContext> context_;
};
class Hints final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
};
e::SparkPlannerBackend planner_backend() {
    e::SparkPlannerBackend backend;
    backend.hint_error_handler = std::make_shared<Hints>(); return backend;
}
e::SparkPlan::Ptr planned(const TableDefinition &fixed, const std::shared_ptr<std::atomic<int>> &splits) {
    BoundRelation descriptor{9,"orders","o",fixed};
    descriptor.definition.files.clear(); descriptor.definition.object_uris.clear();
    descriptor.definition.file_statistics.clear(); descriptor.definition.file_row_groups.clear();
    auto provider = make_native_fixed_read_builder({{"orders",fixed}}, [splits](physical::SourcePartitionDomain domain) {
        ++*splits; auto result = physical::fixed_source_domain_partitions(domain);
        // Source split IDs are independent of Spark's contiguous RDD indices.
        for (auto &split : result) split.id = 70 + split.id*9;
        return result;
    });
    auto table = std::make_shared<NativeQueryTable>(descriptor,provider);
    auto relation = c::DataSourceV2Relation::create(table);
    auto columns = relation->output();
    auto filter = std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(columns[0]),relation);
    auto logical = std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(columns[1],"duplicate"), std::make_shared<c::Alias>(columns[0],"duplicate"),
        std::make_shared<c::Alias>(columns[0],"duplicate")},filter);
    auto optimized = e::datasources::v2::V2ScanRelationPushDown().apply(logical);
    e::SparkPlannerSettings settings; settings.join_selection.join_selection.num_shuffle_partitions = 2;
    auto planner = std::make_shared<e::SparkPlanner>(settings,planner_backend(),std::make_shared<sql::ExperimentalMethods>());
    auto physical = e::QueryExecution::create_spark_plan(*planner,optimized);
    return e::prepare_native_batch_plan(physical->clone());
}
using Rows = std::vector<std::string>;
Rows drain(const std::shared_ptr<Iterator<d::DataChunk>> &iterator) {
    Rows rows;
    while (iterator->has_next()) {
        check(iterator->has_next(), "native prepared-value protocol lost a batch");
        auto chunk = iterator->next();
        for (d::idx_t row=0;row<chunk->size();++row) {
            std::string result;
            for (d::idx_t col=0;col<chunk->ColumnCount();++col) {
                if (col) result += '|'; const auto value=chunk->GetValue(col,row);
                result += value.IsNull()?"NULL":value.ToString();
            }
            rows.push_back(std::move(result));
        }
    }
    std::sort(rows.begin(),rows.end()); return rows;
}
void actual_lineage(const Directory &directory) {
    DuckDBExecutor writer((directory.path/"writer").string());
    const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    for (unsigned file=0;file<2;++file)
        writer.query("COPY (SELECT CASE WHEN i%17=0 THEN NULL ELSE i+"+std::to_string(file*5000)+
            " END::BIGINT key,CASE WHEN i%3=0 THEN NULL ELSE i*10 END::BIGINT value FROM range(5000)t(i)) TO "+
            sql_string((file?b:a).string())+" (FORMAT PARQUET,ROW_GROUP_SIZE 2048)");
    auto fixed=discover_parquet_table({a,b,a});
    fixed.snapshot=SourceSnapshot{"uuid",11,"hdfs://nn/metadata-11.json",42};
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto trace=std::make_shared<Trace>(); auto services=std::make_shared<Services>(directory.path/"tasks",trace);
    auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    auto physical=planned(fixed,splits);
    check(*splits==0,"planning/preparations split fixed input eagerly");
    physical->bind_rdd_backend(backend); physical->bind_rdd_backend(backend);
    auto rdd=std::dynamic_pointer_cast<NativeNarrowRDD>(physical->execute());
    check(bool(rdd) && physical->execute()==rdd && *splits==1,"SparkPlan did not cache its real RDD or split once");
    check(rdd->region().get()!=physical.get() && rdd->region()->output().size()==3 &&
        rdd->region()->output()[0]->name()=="duplicate" && rdd->region()->output()[1]->name()=="duplicate",
        "detached physical region lost duplicate public output ordinals");
    auto deps=rdd->dependencies();
    check(deps->size()==1 && bool(std::dynamic_pointer_cast<cspark::rdd::OneToOneDependency<d::DataChunk>>(deps->at(0))) &&
        std::dynamic_pointer_cast<cspark::rdd::NarrowDependencyNode>(deps->at(0))->get_parents(2)==std::vector<int32_t>({2}),
        "native narrow lineage lacks its actual one-to-one dependency");
    const auto &source=rdd->source_rdd();
    check(source.dependencies()->empty() && source.get_num_partitions()==3,"source RDD dependency/domain changed");
    const auto parts=rdd->partitions();
    for (size_t i=0;i<parts->size();++i) {
        const auto part=std::dynamic_pointer_cast<const NativeSourceRDDPartition>(parts->at(i));
        check(part && part->index()==int32_t(i) && part->input()->partition().id==70+i*9,
            "source split IDs were incorrectly used as Spark partition indices");
    }
    Rows rows;
    for (int32_t i=0;i<3;++i) {
        auto context=std::make_shared<Context>(i,3);
        auto iterator=rdd->iterator(*parts->at(i),*context);
        auto values=drain(iterator); rows.insert(rows.end(),values.begin(),values.end());
        check(trace->live_leases==1,"typed input lease did not survive native EOF");
        context->mark_task_completed(); check(trace->live_leases==1,"Task completion released a still-owned input lease");
        iterator.reset(); check(trace->live_leases==0,"input lease leaked after native iterator closure");
        std::weak_ptr<Context> lifetime=context;context.reset();
        check(lifetime.expired(),"Task completion listener retains a Context through input services/lease");
    }
    Rows expected;
    for (unsigned file : {0U,1U,0U}) for (unsigned i=0;i<5000;++i) if (i%17) {
        const auto key=std::to_string(i+file*5000);
        expected.push_back((i%3?std::to_string(i*10):"NULL")+"|"+key+"|"+key);
    }
    std::sort(rows.begin(),rows.end());std::sort(expected.begin(),expected.end());
    check(rows==expected && *splits==1 && trace->compilations==3 && trace->executors==3 && !trace->lease_closed_while_active,
        "whole-region native RDD execution changed NULLs/duplicates/projection/filter, split policy or lease closure order");
    // Compilation failures and location failures are attempt-local, not EOF or
    // cached execution failures. The already built RDD and partition stay fixed.
    trace->fail_compile=true;
    auto failed=std::make_shared<Context>(0,3);
    rejects([&]{rdd->compute(*parts->at(0),*failed);},"actual compile service failure");
    failed->mark_task_failed(std::make_exception_ptr(std::runtime_error("compile")));failed->mark_task_completed();
    trace->fail_lease=true;
    auto failed_lease=std::make_shared<Context>(0,3);
    rejects([&]{rdd->compute(*parts->at(0),*failed_lease);},"actual input lease failure");
    failed_lease->mark_task_completed();
    auto context=std::make_shared<Context>(0,3);auto iterator=rdd->compute(*parts->at(0),*context);
    check(drain(iterator).size()==expected.size()/3 && *splits==1,"attempt retry re-split or lost fixed partition contents");
    context->mark_task_completed();iterator.reset();
    // Each simultaneous attempt receives an independent executor/session.
    auto parallel=[&](int i) {
        auto task=std::make_shared<Context>(i,3);auto result=rdd->compute(*parts->at(i),*task);
        auto count=drain(result).size();task->mark_task_completed();result.reset();return count;
    };
    auto first=std::async(std::launch::async,parallel,0), second=std::async(std::launch::async,parallel,1);
    check(first.get()+second.get()==2*(expected.size()/3) && !trace->lease_closed_while_active,"parallel attempts shared an executor or lost native results");
    auto during_open=std::make_shared<InterruptOnRegistration>();
    rejects([&]{rdd->compute(*parts->at(0),*during_open);},"resource creation cancelled");
    check(trace->live_leases==1,"failed NativeTaskIterator open dropped a still-active State input lease");
    during_open->mark_task_completed();
    std::weak_ptr<InterruptOnRegistration> interrupted_lifetime=during_open;during_open.reset();
    check(interrupted_lifetime.expired(),"failed iterator-open resource listeners form a TaskContext ownership cycle");
    check(trace->live_leases==0 && !trace->lease_closed_while_active,
        "resource-creation interruption closed the lease before Task completion closed State");
    Context borrowed(0,3);
    rejects([&]{rdd->compute(*parts->at(0),borrowed);},"shared TaskContext");
    auto wrong=std::make_shared<Context>(1,3);
    rejects([&]{rdd->compute(*parts->at(0),*wrong);},"differs from its TaskContext");
    auto foreign=std::make_shared<NativeSourceRDDPartition>(0,
        std::dynamic_pointer_cast<const NativeSourceRDDPartition>(parts->at(0))->input());
    rejects([&]{rdd->compute(*foreign,*std::make_shared<Context>(0,3));},"foreign source partition");
    rejects([&]{physical->bind_rdd_backend(backend);},"execution started");
    std::weak_ptr<const e::SparkPlan> original=physical;physical.reset();
    check(original.expired(),"SparkPlan LazyTry and native RDD region form an ownership cycle");
    // Cancellation and early completion use the existing NativeTaskIterator
    // lifetime, keeping the selected URI lease until after its stream closes.
    auto cancel_context=std::make_shared<Context>(0,3);auto cancel=rdd->compute(*parts->at(0),*cancel_context);
    check(cancel->has_next(),"cancellation fixture lacks a real native batch");
    cancel_context->mark_interrupted("stop narrow Task");
    rejects([&]{cancel->has_next();},"stop narrow Task");
    cancel.reset();cancel_context->mark_task_completed();
    std::weak_ptr<Context> cancelled_lifetime=cancel_context;cancel_context.reset();
    check(cancelled_lifetime.expired(),"cancelled TaskContext is retained after native completion");
    check(trace->live_leases==0 && !trace->lease_closed_while_active,"cancelled native region released its lease before engine cleanup");
}
void binding_and_empty(const Directory &directory) {
    auto trace=std::make_shared<Trace>();auto services=std::make_shared<Services>(directory.path/"empty",trace);
    auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services), other=std::make_shared<NativeSparkPlanRDDBackend>(services);
    TableDefinition empty({},{{7,"key",{},true},{9,"value",{},true}});empty.empty_source=true;
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto missing=planned(empty,splits);
    rejects([&]{missing->execute();},"RDD backend unavailable");
    rejects([&]{missing->bind_rdd_backend(backend);},"execution started");
    auto physical=planned(empty,splits);
    auto leaf=physical;
    while (!leaf->children().empty()) leaf=leaf->children()[0];
    auto actual_scan = std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(leaf);
    check(bool(actual_scan), "fixture leaf is the actual fixed Scan");
    auto foreign = empty;
    foreign.empty_source = false;
    foreign.files = {directory.path / "must-not-read-foreign.parquet"};
    BoundRelation foreign_relation{91, "other_orders", "foreign", foreign};
    auto foreign_builder = make_native_fixed_read_builder({{"other_orders", foreign}})(
        foreign_relation, c::CaseInsensitiveStringMap{});
    auto foreign_batch = foreign_builder->build()->to_batch();
    auto forwarded_calls = std::make_shared<std::atomic<int>>(0);
    auto forwarded = std::make_shared<ForwardedFixedScan>(actual_scan->scan()->read_schema(), foreign_batch, forwarded_calls);
    auto forged = std::make_shared<e::datasources::v2::BatchScanExec>(actual_scan->output(), forwarded,
        e::SparkPlan::Expressions{}, std::nullopt, actual_scan->table());
    forged->bind_rdd_backend(backend);
    rejects([&] { forged->execute(); }, "actual fixed-source Scan");
    check(*forwarded_calls == 0, "foreign source reached Batch before native identity verification");
    leaf->bind_rdd_backend(backend);
    rejects([&]{physical->bind_rdd_backend(other);},"conflicting RDD backend");
    // Failed whole-tree binding did not install `other` on the root.
    physical->bind_rdd_backend(backend);
    auto rdd=std::dynamic_pointer_cast<NativeBatchRDD>(physical->execute());
    check(rdd && rdd->get_num_partitions()==1,"fixed typed empty lost its one-partition RDD contract");
    auto context=std::make_shared<Context>(0,1);auto iterator=rdd->compute(*rdd->partitions()->at(0),*context);
    check(!iterator->has_next() && trace->resolutions==0,"typed empty located a URI or produced phantom data");
    context->mark_task_completed();iterator.reset();
    auto typed=std::dynamic_pointer_cast<const NativeSourceRDDPartition>(rdd->partitions()->at(0));
    auto uris=native_fixed_uri_input(*typed->input(),1);
    rejects([&]{uris.resolve_locations({});},"location resolver");
    check(uris.selected_uris().empty(),"typed empty phase wrapper invented a selected URI");
    auto planning = std::make_shared<PlanningServices>(services->spark_context());
    auto planning_backend = std::make_shared<NativeSparkPlanRDDBackend>(planning);
    auto planning_plan = planned(empty, std::make_shared<std::atomic<int>>(0));
    planning_plan->bind_rdd_backend(planning_backend);
    auto planning_rdd = std::dynamic_pointer_cast<NativeBatchRDD>(planning_plan->execute());
    check(planning_rdd && planning_rdd->get_num_partitions() == 1,
        "Master planning capability must construct the actual lineage without task-local services");
    auto missing_task_services = std::make_shared<Context>(0, 1);
    rejects([&] { planning_rdd->compute(*planning_rdd->partitions()->at(0), *missing_task_services); },
        "actual task-local execution services");
    check(planning->compilations == 0, "compute must refuse absent execution capability before compilation");
    missing_task_services->mark_task_completed();
    rejects([&]{std::make_shared<NativeSparkPlanRDDBackend>(nullptr);},"real planning services");
}
}
int main() {
    try {
        Directory directory;actual_lineage(directory);binding_and_empty(directory);
        directory.success=true;std::cout<<"native Source/Narrow RDD contracts passed\n";return 0;
    } catch (const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
