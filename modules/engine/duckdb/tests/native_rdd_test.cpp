#include "gtest_runner.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/spark_task/generate.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/cli/metrics_completion.hpp"
#include "lemo/spark_task/metrics.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "native_rdd_fixture.hpp"
#include <cstdlib>
#include <unistd.h>
#include "../../../query/rdd/tests/context_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/executor/executor.hpp"
#include <duckdb.hpp>
#include <algorithm>
#include <atomic>
#include <future>
#include <iostream>
#include <mutex>
#include <limits>

namespace {
using namespace lemo;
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
        auto pattern = (fs::temp_directory_path()/"lemo-native-rdd-XXXXXX").string();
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
using Trace=test::native_query::Trace;
using Services=test::native_query::Services;
using CompileSession=test::native_query::CompileSession;
using Counter=test::native_rdd::Counter;
class ForwardedFixedScan final : public c::Scan {
    friend struct c::NodeFactory<ForwardedFixedScan>;
    using GCArgs=std::tuple<c::QualifiedNative<c::PlanSchema>,cppgc::Member<const c::Batch>,c::QualifiedNative<Counter>>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::PlanSchema schema,c::Batch::Ptr other,Counter calls) {
        return {c::qualify_native(std::move(schema)),access.member(other),c::qualify_native(calls)};
    }
public:
    ForwardedFixedScan(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept:Scan(access),fields_(std::move(args)){}
    c::PlanSchema read_schema() const override{return fields_.get<0>().get();}
    std::string description() const override{return "NativeFixedScan";}
    c::Batch::Ptr to_batch() const override{fields_.get<2>().get().increment();auto access=e::CurrentAccess::get();return access.local(fields_.get<1>());}
    void Trace(cppgc::Visitor *visitor) const override{Scan::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<c::QualifiedNative<c::PlanSchema>,cppgc::Member<const c::Batch>,c::QualifiedNative<Counter>> fields_;
};
// A Master-side owner has real planning capability and no task-local engine.
class PlanningServices final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<PlanningServices> create(std::shared_ptr<Services> services) {
        Services::validate(services);auto value=std::shared_ptr<PlanningServices>(new PlanningServices(std::move(services)));value->owner_=value;return value;
    }
    static void validate(const std::shared_ptr<PlanningServices> &value) {
        if(!value)throw std::invalid_argument("missing Narrow planning services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner))throw std::invalid_argument("foreign Narrow planning services");
        Services::validate(value->services_);
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations;
        return std::make_unique<CompileSession>();
    }
    mutable int compilations = 0;
private:
    explicit PlanningServices(std::shared_ptr<Services> services):services_(std::move(services)),context_(services_->spark_context()){}
    const std::shared_ptr<Services> services_;
    const std::shared_ptr<SparkContext> context_;
    std::weak_ptr<PlanningServices> owner_;
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::PlanningServices>> {
    static std::shared_ptr<::PlanningServices> prepare(std::shared_ptr<::PlanningServices> value){validate(value);return value;}
    static void validate(const std::shared_ptr<::PlanningServices> &value){::PlanningServices::validate(value);}
};
}
namespace {
class Hints final : public c::HintErrorHandler {
    friend struct c::NodeFactory<Hints>;
    using GCArgs=std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Hints(e::PlanningOwnerAccess &access,GCArgs &&) noexcept:HintErrorHandler(access){}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) const override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) const override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) const override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
};
e::SparkPlannerBackend::Ptr planner_backend() {
    return test::native_rdd::make<test::native_rdd::PlannerBackend>(NativePlanningConnection{},test::native_rdd::make<Hints>());
}
e::SparkPlan::Ptr planned(const TableDefinition &fixed, Counter splits, std::optional<double> sample = {}, int64_t seed = 7) {
    BoundRelation descriptor{9,"orders","o",fixed};
    descriptor.definition.files.clear(); descriptor.definition.object_uris.clear();
    descriptor.definition.file_statistics.clear(); descriptor.definition.file_row_groups.clear();
    auto access=e::CurrentAccess::get();
    using Capture=std::tuple<c::QualifiedNative<Counter>>;
    auto split=NativeFixedSplitProvider::make(access,Capture{c::qualify_native(splits)},
        [](e::PlanningOwnerAccess &,const Capture &capture,physical::SourcePartitionDomain domain) {
            std::get<0>(capture).get().increment();auto result=physical::fixed_source_domain_partitions(domain);
            for(auto &split:result)split.id=70+split.id*9;
            return result;
        });
    auto provider=make_native_fixed_read_builder(access,{{"orders",fixed}},split);
    auto table = test::native_rdd::make<NativeQueryTable>(descriptor,provider);
    auto relation = c::DataSourceRelation::create(access, table);
    auto columns = relation->output();
    auto filter = test::native_rdd::make<c::Filter>(test::native_rdd::make<c::IsNotNull>(columns[0]),relation);
    c::LogicalPlan::Ptr logical = test::native_rdd::make<c::Project>(c::Project::ProjectList{
        test::native_rdd::make<c::Alias>(columns[1],"duplicate"), test::native_rdd::make<c::Alias>(columns[0],"duplicate"),
        test::native_rdd::make<c::Alias>(columns[0],"duplicate")},filter);
    if (sample) logical = test::native_rdd::make<c::Sample>(0.0, *sample, false, seed, logical);
    auto optimized = test::native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(logical);
    e::SparkPlannerSettings settings; settings.join_selection.join_selection.num_shuffle_partitions = 2;
    auto planner = test::native_rdd::make<e::SparkPlanner>(settings,planner_backend(),test::native_rdd::make<sql::ExperimentalMethods>());
    auto physical = e::QueryExecution::create_spark_plan(*planner,optimized);
    return e::prepare_native_batch_plan(physical->clone());
}
using Rows = std::vector<std::string>;
Rows drain(const std::shared_ptr<Iterator<d::DataChunk>> &iterator, bool sort_rows = true) {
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
    if (sort_rows) std::sort(rows.begin(),rows.end()); return rows;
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
    auto splits=Counter::create();
    auto services=Services::create(directory.path/"tasks");auto trace=services->trace();
    e::PlanningHeapHost heap;
    std::shared_ptr<NativeNarrowRDD> core;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto backend=test::native_rdd::backend(services);
        auto physical=planned(fixed,splits);
        check(splits.value()==0,"planning/preparations split fixed input eagerly");
        physical->bind_rdd_backend(backend); physical->bind_rdd_backend(backend);
        auto rdd=test::native_rdd::cast<NativeNarrowPlanningRDD>(physical->execute());
        check(bool(rdd) && physical->execute()==rdd && splits.value()==1,"SparkPlan did not cache its real RDD or split once");
        auto project=test::native_rdd::cast<e::ProjectExec>(physical);
        auto filtered=test::native_rdd::cast<NativeNarrowPlanningRDD>(rdd->parent());
        check(project && filtered,"native lineage fixture must retain its Project/Filter chain");
        rejects([&] { (void)backend->project(project,filtered->parent()); },"foreign RDD or changed output");
        check(rdd->region()!=physical && rdd->region()->output().size()==3 &&
            rdd->region()->output()[0]->name()=="duplicate" && rdd->region()->output()[1]->name()=="duplicate",
            "detached physical region lost duplicate public output ordinals");
        auto deps=rdd->dependencies();
        check(deps->size()==1 && bool(std::dynamic_pointer_cast<lemo::rdd::OneToOneDependency<d::DataChunk>>(deps->at(0))) &&
            std::dynamic_pointer_cast<lemo::rdd::NarrowDependencyNode>(deps->at(0))->get_parents(2)==std::vector<int32_t>({2}),
            "native narrow lineage lacks its actual one-to-one dependency");
        auto source=rdd->source_rdd();
        check(source->dependencies()->empty() && source->get_num_partitions()==3,"source RDD dependency/domain changed");
        const auto parts=rdd->partitions();
        for (size_t i=0;i<parts->size();++i) {
            const auto part=std::dynamic_pointer_cast<const NativeSourceRDDPartition>(parts->at(i));
            check(part && part->index()==int32_t(i) && source->source_partitions()[i]->partition().id==70+i*9,
                "source split IDs were incorrectly used as Spark partition indices");
        }
        physical->bind_rdd_backend(backend);
        check(physical->execute()==rdd && splits.value()==1,"same backend confirmation replayed an executed subtree");
        auto conflicting=test::native_rdd::backend(services);
        rejects([&]{physical->bind_rdd_backend(conflicting);},"execution started");
        auto sibling=planned(fixed,Counter::create());sibling->bind_rdd_backend(conflicting);
        auto mixed=test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{physical,sibling});
        rejects([&]{mixed->bind_rdd_backend(backend);},"conflicting RDD backend");
        rejects([&]{mixed->execute();},"backend unavailable");
        physical->bind_rdd_backend(backend);
        sibling->bind_rdd_backend(conflicting);
        const auto before=trace->compilations.load();
        core=test::native_rdd::export_core<NativeNarrowRDD>(rdd);
        check(trace->compilations==before+1,"owner seals Narrow direct computation once");
        test::native_rdd::export_core<NativeNarrowRDD>(rdd);
        check(trace->compilations==before+1,"repeated Narrow export recompiles");
        auto failed_plan=planned(fixed,Counter::create());failed_plan->bind_rdd_backend(backend);
        auto failed_rdd=test::native_rdd::cast<NativeNarrowPlanningRDD>(failed_plan->execute());
        trace->fail_compile=true;
        rejects([&]{test::native_rdd::export_core<NativeNarrowRDD>(failed_rdd);},"actual compile service failure");
    });
    heap.collect();heap.close();
    const auto compiled_count=trace->compilations.load();
    const auto parts=core->partitions();
    Rows rows;
    for (int32_t i=0;i<3;++i) {
        auto context=std::make_shared<Context>(i,3);
        auto iterator=core->iterator(*parts->at(i),*context);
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
    check(rows==expected && splits.value()==1 && trace->compilations==compiled_count && trace->executors==3 && !trace->lease_closed_while_active,
        "whole-region native RDD execution changed NULLs/duplicates/projection/filter, split policy or lease closure order");
    // Location failure stays attempt-local; compile failure was already
    // exercised at owner export before any Task could receive the core.
    trace->fail_lease=true;
    auto failed_lease=std::make_shared<Context>(0,3);
    rejects([&]{core->compute(*parts->at(0),*failed_lease);},"actual input lease failure");
    failed_lease->mark_task_completed();
    auto context=std::make_shared<Context>(0,3);auto iterator=core->compute(*parts->at(0),*context);
    check(drain(iterator).size()==expected.size()/3 && splits.value()==1,"attempt retry re-split or lost fixed partition contents");
    context->mark_task_completed();iterator.reset();
    // Each simultaneous attempt receives an independent executor/session.
    auto parallel=[&](int i) {
        auto task=std::make_shared<Context>(i,3);auto result=core->compute(*parts->at(i),*task);
        auto count=drain(result).size();task->mark_task_completed();result.reset();return count;
    };
    auto first=std::async(std::launch::async,parallel,0), second=std::async(std::launch::async,parallel,1);
    check(first.get()+second.get()==2*(expected.size()/3) && !trace->lease_closed_while_active,"parallel attempts shared an executor or lost native results");
    auto during_open=std::make_shared<InterruptOnRegistration>();
    rejects([&]{core->compute(*parts->at(0),*during_open);},"resource creation cancelled");
    check(trace->live_leases==1,"failed NativeTaskIterator open dropped a still-active State input lease");
    during_open->mark_task_completed();
    std::weak_ptr<InterruptOnRegistration> interrupted_lifetime=during_open;during_open.reset();
    check(interrupted_lifetime.expired(),"failed iterator-open resource listeners form a TaskContext ownership cycle");
    check(trace->live_leases==0 && !trace->lease_closed_while_active,
        "resource-creation interruption closed the lease before Task completion closed State");
    Context borrowed(0,3);
    rejects([&]{core->compute(*parts->at(0),borrowed);},"shared TaskContext");
    auto wrong=std::make_shared<Context>(1,3);
    rejects([&]{core->compute(*parts->at(0),*wrong);},"differs from its TaskContext");
    auto foreign=std::make_shared<NativeSourceRDDPartition>(0,
        std::dynamic_pointer_cast<const NativeSourceRDDPartition>(parts->at(0))->input(),std::vector<std::string>{});
    rejects([&]{core->compute(*foreign,*std::make_shared<Context>(0,3));},"foreign source partition");
    check(trace->compilations==compiled_count,"parallel native attempts entered planning compiler");
    // Cancellation and early completion use the existing NativeTaskIterator
    // lifetime, keeping the selected URI lease until after its stream closes.
    auto cancel_context=std::make_shared<Context>(0,3);auto cancel=core->compute(*parts->at(0),*cancel_context);
    check(cancel->has_next(),"cancellation fixture lacks a real native batch");
    cancel_context->mark_interrupted("stop narrow Task");
    rejects([&]{cancel->has_next();},"stop narrow Task");
    cancel.reset();cancel_context->mark_task_completed();
    std::weak_ptr<Context> cancelled_lifetime=cancel_context;cancel_context.reset();
    check(cancelled_lifetime.expired(),"cancelled TaskContext is retained after native completion");
    check(trace->live_leases==0 && !trace->lease_closed_while_active,"cancelled native region released its lease before engine cleanup");
}
void expand_consumers(const Directory &directory) {
    DuckDBExecutor writer((directory.path/"expand-writer").string());
    const auto file=directory.path/"expand-input.parquet";
    writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,10::BIGINT),(1,NULL),(2,20),(2,20))t(key,value)) TO "+
        sql_string(file.string())+" (FORMAT PARQUET)");
    const auto fixed=discover_parquet_table({file,file,file});
    auto services=Services::create(directory.path/"expand-tasks");
    e::PlanningHeapHost heap;
    std::shared_ptr<NativeNarrowRDD> core;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto backend=test::native_rdd::backend(services);
        const auto build=[&](bool duplicate_id) {
            const auto seed=planned(fixed,Counter::create());
            const auto fields=seed->output();
            auto nil=test::native_rdd::make<c::Literal>(d::Value(d::LogicalType::BIGINT));
            return test::native_rdd::make<e::ExpandExec>(e::ExpandExec::Projections{
                {fields[0],nil},{nil,fields[1]}},e::SparkPlan::Attributes{
                    fields[0]->with_nullability(true),duplicate_id?fields[0]->with_nullability(true):fields[1]->with_nullability(true)},seed);
        };
        const auto expand=build(false);
        const auto fields=expand->output();
        auto filtered=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(fields[1]),expand);
        const auto output=filtered->output();
        auto projected=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            test::native_rdd::make<c::Alias>(output[1],"duplicate"),
            test::native_rdd::make<c::Alias>(output[0],"duplicate"),
            test::native_rdd::make<c::Alias>(output[1],"duplicate")},filtered);
        projected->bind_rdd_backend(backend);
        const auto rdd=test::native_rdd::cast<NativeNarrowPlanningRDD>(projected->execute());
        check(rdd && native_expand_input(*rdd) && rdd->get_num_partitions()==3,
            "Expand consumer lost its actual native lineage/partition domain");
        const auto compiled=compile_native_rdd_region(*rdd);
        check(is_native_region(compiled.computation->fragment()) && compiled.computation->validation_class()==93,
            "Expand consumer did not reuse the existing native Region capability");
        core=test::native_rdd::export_core<NativeNarrowRDD>(rdd);
        auto unsafe=build(true);
        auto bad_filter=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(unsafe->output()[0]),unsafe);
        bad_filter->bind_rdd_backend(backend);
        rejects([&]{bad_filter->execute();},"duplicate-ExprId nullable refinement");
        auto zero=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{},build(false));
        zero->bind_rdd_backend(backend);
        auto zero_rdd=test::native_rdd::cast<NativeNarrowPlanningRDD>(zero->execute());
        const auto zero_body=compile_native_rdd_region(*zero_rdd);
        check(zero_body.output_layout->row_carrier_ordinal().has_value() &&
            zero_body.output_layout->business_attributes().empty(), "Expand zero-column consumer lost its real row-domain proof");
    });
    heap.collect();heap.close();
    Rows actual;
    const auto parts=core->partitions();
    const auto compiled=services->trace()->compilations.load();
    for(size_t i=0;i<parts->size();++i) {
        auto context=std::make_shared<Context>(int32_t(i),3);
        auto iterator=core->iterator(*parts->at(i),*context);
        auto rows=drain(iterator);actual.insert(actual.end(),rows.begin(),rows.end());
        context->mark_task_completed();iterator.reset();
    }
    Rows expected;
    for(unsigned copy=0;copy<3;++copy)for(const auto *row:{"1|NULL|1","2|NULL|2","2|NULL|2"})expected.emplace_back(row);
    std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
    check(actual==expected && services->trace()->compilations==compiled,
        "Expand direct consumer changed values/NULLs/duplicates or compiled after owner release");
}
void collection_generate_source_domains(const Directory &directory, unsigned collection_mode) {
    const bool map_input = collection_mode == 1;
    const bool inline_input = collection_mode == 2;
    for (unsigned shape = 0; shape < 3; ++shape) for (unsigned collection_kind = 0; collection_kind < 3; ++collection_kind)
        for (bool outer : {false, true}) {
        auto services = Services::create(directory.path / (std::string(inline_input ? "inline-generate-" : map_input ? "map-generate-" : "array-generate-") + std::to_string(shape) + "-" +
            std::to_string(collection_kind) + (outer ? "-outer" : "-inner")));
        e::PlanningHeapHost heap;
        std::shared_ptr<NativeNarrowRDD> core;
        const size_t input_rows = shape == 0 ? 4 : shape == 1 ? 0 : 1;
        const size_t partitions = shape == 0 ? 6 : shape == 1 ? 0 : 1;
        heap.invoke([&](e::PlanningOwnerAccess &access) {
            auto thread_root = util::ThreadContext::bind_root();
            auto backend = test::native_rdd::backend(services);
            e::SparkPlan::Ptr seed;
            if (shape == 2) seed = test::native_rdd::make<e::RDDScanExec>();
            else seed = test::native_rdd::make<e::RangeExec>(test::native_rdd::make<c::Range>(0, shape == 0 ? 4 : 0, 1, 6));
            const auto record = d::LogicalType::STRUCT({{"count", d::LogicalType::INTEGER},
                {"payload", d::LogicalType::LIST(d::LogicalType::INTEGER)}});
            const auto type = inline_input ? d::LogicalType::LIST(record) : map_input ?
                d::LogicalType::MAP(d::LogicalType::VARCHAR, d::LogicalType::INTEGER) : d::LogicalType::LIST(d::LogicalType::INTEGER);
            d::Value value(type);
            if (collection_kind != 2) {
                auto values = collection_kind == 0 ? d::vector<d::Value>{d::Value::INTEGER(7), d::Value(d::LogicalType::INTEGER), d::Value::INTEGER(7)} : d::vector<d::Value>{};
                if (inline_input) {
                    d::vector<d::Value> records;
                    if (collection_kind == 0) records = {
                        d::Value::STRUCT(record, {d::Value::INTEGER(7), d::Value::LIST(d::LogicalType::INTEGER, {d::Value::INTEGER(1), d::Value(d::LogicalType::INTEGER)})}),
                        d::Value(record), d::Value::STRUCT(record, {d::Value::INTEGER(7), d::Value::LIST(d::LogicalType::INTEGER, {})})};
                    value = d::Value::LIST(record, std::move(records));
                } else if (map_input) value = d::Value::MAP(d::LogicalType::VARCHAR, d::LogicalType::INTEGER,
                    collection_kind == 0 ? d::vector<d::Value>{d::Value("z"), d::Value("a"), d::Value("q")} : d::vector<d::Value>{}, std::move(values));
                else value = d::Value::LIST(d::LogicalType::INTEGER, std::move(values));
            }
            auto payload = test::native_rdd::make<c::Alias>(test::native_rdd::make<c::Literal>(value), "items");
            auto projected = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{payload}, seed);
            c::PlanningBorrow<const c::Generator> generator;
            if (inline_input) generator = test::native_rdd::make<c::Inline>(payload->to_attribute());
            else generator = test::native_rdd::make<c::PosExplode>(payload->to_attribute());
            auto fields = c::LocalRelation::from_schema(access, c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
            if (outer) for (auto &field : fields) field = field->with_nullability(true);
            auto generate = test::native_rdd::make<e::GenerateExec>(generator, e::SparkPlan::Attributes{}, outer, fields, projected);
            auto filter = test::native_rdd::make<e::FilterExec>(c::Literal::true_literal(), generate);
            e::ProjectExec::NamedList results{
                test::native_rdd::make<c::Alias>(fields[inline_input ? 0 : map_input ? 2 : 1], "element"),
                test::native_rdd::make<c::Alias>(fields[inline_input ? 1 : 0], inline_input ? "payload" : "position")};
            if (map_input) results.push_back(test::native_rdd::make<c::Alias>(fields[1], "key"));
            e::SparkPlan::Ptr result = test::native_rdd::make<e::ProjectExec>(results, filter);
            if (inline_input && collection_kind == 0 && shape == 2) {
                auto zero = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{}, filter);
                result = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
                    test::native_rdd::make<c::Alias>(test::native_rdd::make<c::Literal>(d::Value::BIGINT(1)), "witness")}, zero);
            }
            result->bind_rdd_backend(backend);
            auto rdd = test::native_rdd::cast<NativeNarrowPlanningRDD>(result->execute());
            check(rdd && rdd->get_num_partitions() == int32_t(partitions) && native_expand_input(*rdd),
                "collection Generate/P/F changed its actual partition domain or lost its complete output cutoff");
            (void)compile_native_rdd_region(*rdd);
            core = test::native_rdd::export_core<NativeNarrowRDD>(rdd);
        });
        heap.collect(); heap.close();
        const auto compiled = services->trace()->compilations.load();
        for (unsigned attempt = 0; attempt < 2; ++attempt) {
            Rows actual, expected;
            for (size_t i = 0; i < partitions; ++i) {
                auto task = std::make_shared<Context>(int32_t(i), int32_t(partitions));
                auto iterator = core->compute(*core->partitions()->at(i), *task);
                auto rows = drain(iterator); actual.insert(actual.end(), rows.begin(), rows.end());
                task->mark_task_completed(); iterator.reset();
            }
            for (size_t i = 0; i < input_rows; ++i) {
                if (collection_kind == 0) {
                    if (inline_input && shape == 2) expected.insert(expected.end(), {"1", "1", "1"});
                    else if (inline_input) expected.insert(expected.end(), {"7|[1, NULL]", "NULL|NULL", "7|[]"});
                    else if (map_input) expected.insert(expected.end(), {"7|0|z", "NULL|1|a", "7|2|q"});
                    else expected.insert(expected.end(), {"7|0", "NULL|1", "7|2"});
                } else if (outer) expected.push_back(map_input ? "NULL|NULL|NULL" : "NULL|NULL");
            }
            std::sort(actual.begin(), actual.end()); std::sort(expected.begin(), expected.end());
            check(actual == expected, "collection Generate/P/F lost positions, NULLs, duplicate values or empty-domain semantics");
        }
        check(services->trace()->compilations == compiled && services->trace()->live_leases == 0,
            "collection Generate Task retried compilation or retained native input resources after owner release");
    }
}
void stack_generate_source_domains(const Directory &directory) {
    for (unsigned shape = 0; shape < 4; ++shape) for (bool outer : {false,true}) {
        auto services = Services::create(directory.path / ("stack-generate-" + std::to_string(shape) + (outer ? "-outer" : "-inner")));
        e::PlanningHeapHost heap;
        std::shared_ptr<NativeNarrowRDD> core;
        const size_t partitions = shape == 0 ? 6 : shape == 1 ? 0 : 1;
        heap.invoke([&](e::PlanningOwnerAccess &access) {
            auto thread_root = util::ThreadContext::bind_root();
            auto backend = test::native_rdd::backend(services);
            e::SparkPlan::Ptr seed;
            if (shape >= 2) seed = test::native_rdd::make<e::RDDScanExec>();
            else seed = test::native_rdd::make<e::RangeExec>(test::native_rdd::make<c::Range>(0,shape == 0 ? 4 : 0,1,6));
            c::Expression::Ptr value = seed->output().empty() ? c::Expression::Ptr(test::native_rdd::make<c::Literal>(d::Value::BIGINT(7))) : c::Expression::Ptr(seed->output()[0]);
            auto session = services->open_compile_session();
            lemo::CatalystExpressionCompiler compiler(session->connection(),c::AttributeSeq(seed->output()));
            auto generator = compiler.bind_stack(test::native_rdd::make<c::Stack>(c::Expression::Children{
                test::native_rdd::make<c::Literal>(d::Value::INTEGER(2)),value,
                test::native_rdd::make<c::Literal>(d::Value("x")),test::native_rdd::make<c::Literal>(d::Value::BIGINT(9))}));
            auto fields = c::LocalRelation::from_schema(access,c::PlanSchema{generator->element_schema_annotations()->fields()})->output();
            auto generate = test::native_rdd::make<e::GenerateExec>(generator,seed->output(),outer,fields,seed);
            auto filter = test::native_rdd::make<e::FilterExec>(c::Literal::true_literal(),generate);
            e::SparkPlan::Ptr result;
            if (shape == 3) {
                auto zero = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{},filter);
                result = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
                    test::native_rdd::make<c::Alias>(test::native_rdd::make<c::Literal>(d::Value::BIGINT(1)),"witness")},zero);
            } else result = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
                test::native_rdd::make<c::Alias>(fields[0],"value"),test::native_rdd::make<c::Alias>(fields[1],"text")},filter);
            result->bind_rdd_backend(backend);
            auto rdd = test::native_rdd::cast<NativeNarrowPlanningRDD>(result->execute());
            check(rdd && rdd->get_num_partitions() == int32_t(partitions) && native_expand_input(*rdd),
                "Stack/P/F lost its actual input partitions or complete-output cutoff");
            (void)compile_native_rdd_region(*rdd);
            core = test::native_rdd::export_core<NativeNarrowRDD>(rdd);
        });
        heap.collect(); heap.close();
        const auto compiled = services->trace()->compilations.load();
        for (unsigned attempt = 0; attempt < 2; ++attempt) {
            Rows actual;
            for (size_t i = 0; i < partitions; ++i) {
                auto task = std::make_shared<Context>(int32_t(i),int32_t(partitions));
                auto iterator = core->compute(*core->partitions()->at(i),*task);
                auto rows = drain(iterator); actual.insert(actual.end(),rows.begin(),rows.end());
                task->mark_task_completed(); iterator.reset();
            }
            Rows expected;
            if (shape == 0) expected = {"0|x","1|x","2|x","3|x","9|NULL","9|NULL","9|NULL","9|NULL"};
            if (shape == 2) expected = {"7|x","9|NULL"};
            if (shape == 3) expected = {"1","1"};
            std::sort(actual.begin(),actual.end()); std::sort(expected.begin(),expected.end());
            check(actual == expected,"Stack changed row-major values/NULL padding, empty inputs or zero-field row cardinality");
        }
        check(services->trace()->compilations == compiled && services->trace()->live_leases == 0,
            "Stack Task reentered planning or retained native resources after owner release");
    }
}
void expand_source_domains(const Directory &directory) {
    // N input rows and G nonempty projection groups produce N*G rows.
    // A zero-column group still contributes one tuple; a zero-partition seed
    // contributes no Task. Source recipes retain their original sparse slices.
    for (unsigned shape=0; shape<6; ++shape) for (bool zero_output : {false,true}) {
        auto services=Services::create(directory.path/("expand-domain-"+std::to_string(shape)+(zero_output?"-zero":"-value")));
        e::PlanningHeapHost heap;
        std::shared_ptr<NativeNarrowRDD> core;
        const size_t rows=shape==0?4:shape==2?1:shape==4?3:0;
        const size_t partitions=shape==0?6:shape==2?1:shape==4?3:0;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto thread_root=util::ThreadContext::bind_root();
            auto backend=test::native_rdd::backend(services);
            e::SparkPlan::Ptr seed;
            if (shape<2) seed=test::native_rdd::make<e::RangeExec>(test::native_rdd::make<c::Range>(0,shape==0?4:0,1,6));
            else if (shape==2) seed=test::native_rdd::make<e::RDDScanExec>();
            else if (shape==3) seed=test::native_rdd::make<e::EmptyRelationExec>(test::native_rdd::make<c::OneRowRelation>());
            else {
                d::DuckDB database(nullptr);
                auto connection=NativePlanningConnection::create(std::make_unique<d::Connection>(database));
                auto result=connection.get()->Query(shape==4?"SELECT * FROM (VALUES (NULL::BIGINT),(2),(2))t(k)":"SELECT NULL::BIGINT k WHERE false");
                if(result->HasError())result->ThrowError();
                std::vector<d::unique_ptr<d::DataChunk>> chunks;
                while(auto chunk=result->Fetch())chunks.push_back(std::move(chunk));
                std::vector<std::reference_wrapper<d::DataChunk>> refs;
                for(auto &chunk:chunks)refs.emplace_back(*chunk);
                auto data=catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(connection,result->GetTypes(),refs));
                seed=test::native_rdd::make<e::LocalTableScanExec>(e::SparkPlan::Attributes{
                    test::native_rdd::make<c::AttributeReference>("k",d::LogicalType::BIGINT,true)},data,
                    e::PlanningBorrow<const c::SparkDataStream>{},3);
            }
            auto seven=test::native_rdd::make<c::Literal>(d::Value::BIGINT(7));
            auto nil=test::native_rdd::make<c::Literal>(d::Value(d::LogicalType::BIGINT));
            c::Expression::Ptr value=seven;
            if(!seed->output().empty())value=seed->output()[0];
            e::ExpandExec::Projections groups=zero_output?e::ExpandExec::Projections{{},{},{}}:
                e::ExpandExec::Projections{{value},{nil}};
            auto output=zero_output?e::SparkPlan::Attributes{}:e::SparkPlan::Attributes{
                test::native_rdd::make<c::AttributeReference>("expanded",d::LogicalType::BIGINT,true)};
            auto expanded=test::native_rdd::make<e::ExpandExec>(groups,output,seed);
            e::SparkPlan::Ptr plan=expanded;
            if(zero_output) plan=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
                test::native_rdd::make<c::Alias>(seven,"value")},expanded);
            plan->bind_rdd_backend(backend);
            auto rdd=test::native_rdd::cast<NativeNarrowPlanningRDD>(plan->execute());
            check(rdd && rdd->get_num_partitions()==int32_t(partitions),"Expand source changed its actual partition domain");
            auto compiled=compile_native_rdd_region(*rdd);
            check(compiled.computation->fragment().sources.empty(),"source-free Expand fabricated file inputs");
            if(partitions>1) check(compiled.computation->region() && compiled.computation->region()->version==4,
                "partitioned Expand must retain the original recipe in an existing V4 region");
            core=test::native_rdd::export_core<NativeNarrowRDD>(rdd);
        });
        heap.collect();heap.close();
        const auto compiled=services->trace()->compilations.load();
        for(unsigned retry=0;retry<2;++retry) {
            Rows actual;
            for(size_t i=0;i<partitions;++i) {
                auto task=std::make_shared<Context>(int32_t(i),int32_t(partitions));
                auto iterator=core->compute(*core->partitions()->at(i),*task);
                auto batch=drain(iterator);actual.insert(actual.end(),batch.begin(),batch.end());
                task->mark_task_completed();iterator.reset();
            }
            check(actual.size()==rows*(zero_output?3:2),"Expand row bag confused zero columns, zero rows or zero partitions");
            if(zero_output) for(const auto &row:actual)check(row=="7","private Expand marker escaped as a business value");
            else {
                Rows expected;
                if(shape==0) expected={"0","1","2","3","NULL","NULL","NULL","NULL"};
                if(shape==2) expected={"7","NULL"};
                if(shape==4) expected={"NULL","2","2","NULL","NULL","NULL"};
                std::sort(actual.begin(),actual.end());std::sort(expected.begin(),expected.end());
                check(actual==expected,"Expand source changed NULLs, duplicates or generated values");
            }
        }
        check(services->trace()->compilations==compiled && services->trace()->live_leases==0,
            "Expand direct attempts reentered the compiler or retained an input lease");
    }
}
void sample_source_domains(const Directory &directory) {
    DuckDBExecutor writer((directory.path / "sample-writer").string());
    const auto file = directory.path / "sample-input.parquet";
    writer.query("COPY (SELECT i::BIGINT key,CASE WHEN i%5=0 THEN NULL ELSE i%19 END::BIGINT value FROM range(5000)t(i)) TO " +
        sql_string(file.string()) + " (FORMAT PARQUET,ROW_GROUP_SIZE 2048)");
    const auto fixed = discover_parquet_table({file,file});
    d::DuckDB oracle_database(nullptr); d::Connection connection(oracle_database);
    for (double fraction : {0.0,0.5,1.0}) for (unsigned shape = 0; shape < 9; ++shape) {
        auto services = Services::create(directory.path / ("sample-" + std::to_string(fraction) + "-" + std::to_string(shape)));
        e::PlanningHeapHost heap; std::shared_ptr<NativeNarrowRDD> core;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto root = util::ThreadContext::bind_root(); auto backend = test::native_rdd::backend(services);
            auto physical = planned(fixed, Counter::create(), fraction, 123);
            check(bool(test::native_rdd::cast<e::SampleExec>(physical)), "Sample LP did not select its real PP");
            if (shape == 7) {
                auto input = test::native_rdd::cast<e::SampleExec>(physical)->child();
                auto zero = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{},input);
                physical = test::native_rdd::make<e::SampleExec>(0.0,fraction,false,int64_t(123),zero);
            }
            physical->bind_rdd_backend(backend);
            auto sampled = test::native_rdd::cast<NativeNarrowPlanningRDD>(physical->execute());
            check(sampled && sampled->get_num_partitions() == 2 && sampled->region()->output_ordering().empty(),
                "Sample changed its source partitions or claimed sorting");
            const auto sorted = [&](e::SparkPlan::Ptr child, bool global = false, int32_t spill = 0) {
                c::SortOrder::Ordering order{
                    test::native_rdd::make<c::SortOrder>(child->output()[0], c::SortDirection::descending(), c::NullOrdering::nulls_last()),
                    test::native_rdd::make<c::SortOrder>(child->output()[1], c::SortDirection::descending())};
                return test::native_rdd::make<e::SortExec>(order, global, child, spill);
            };
            if (shape == 0) {
                auto global = sorted(physical, true); global->bind_rdd_backend(backend);
                rejects([&] { global->execute(); }, "OrderedDistribution");
                auto spill = sorted(physical, false, 1); spill->bind_rdd_backend(backend);
                rejects([&] { spill->execute(); }, "Sample consumers");
                auto global_limit = test::native_rdd::make<e::GlobalLimitExec>(7, physical);
                global_limit->bind_rdd_backend(backend);
                rejects([&] { global_limit->execute(); }, "native Limit");
            }
            e::SparkPlan::Ptr consumer = physical;
            if (shape == 1 || shape == 3 || shape == 6) consumer = sorted(consumer);
            if (shape == 6) consumer = test::native_rdd::make<e::ProjectExec>(
                e::ProjectExec::NamedList{consumer->output()[0],consumer->output()[1],consumer->output()[2]}, consumer);
            if (shape >= 2 && shape < 7) consumer = test::native_rdd::make<e::LocalLimitExec>(shape == 4 ? 0 : 7, consumer);
            if (shape == 5) consumer = sorted(consumer);
            if (shape == 8) {
                auto predicate = test::native_rdd::make<c::IsNotNull>(consumer->output()[0]);
                consumer = test::native_rdd::make<e::FilterExec>(predicate, consumer);
            }
            consumer->bind_rdd_backend(backend);
            sampled = test::native_rdd::cast<NativeNarrowPlanningRDD>(consumer->execute());
            if (shape == 7) {
                const auto layout = prepare_native_rdd_output_layout(sampled);
                check(layout->business_attributes().empty() && layout->business_to_storage().empty() &&
                    layout->row_carrier_ordinal() == std::optional<uint32_t>(0) && layout->storage_schema().size() == 1,
                    "zero-column Sample exposed a business attribute or lost its private carrier");
            }
            const auto compiled = compile_native_rdd_region(*sampled);
            check(compiled.computation->validation_class() == 109 && compiled.computation->region(),
                "Sample lost its independent capability or complete-input Region");
            const auto wire = encode_native_task_fragment(compiled.computation->fragment());
            check(same_native_task_fragment(decode_native_task_fragment(wire), compiled.computation->fragment()),
                "Sample Region wire roundtrip changed its contract");
            size_t samples = 0;
            for (const auto &node : compiled.computation->region()->nodes) if (is_native_sample(node.fragment)) {
                ++samples; const auto program = decode_native_sample(node.fragment);
                check(program.sample.seed == 123 && program.sample.partitions == 2 &&
                    program.sample.fraction == fraction, "Sample changed its frozen controls");
                auto bad = program.sample; bad.seed = -1;
                rejects([&] { make_native_sample(program.input, bad); }, "nonnegative");
                bad = program.sample; bad.seed = INT64_MAX;
                rejects([&] { make_native_sample(program.input, bad); }, "nonoverflowing");
                bad = program.sample; bad.fraction = std::numeric_limits<double>::quiet_NaN();
                rejects([&] { make_native_sample(program.input, bad); }, "finite probability");
            }
            check(samples == 1, "Sample was duplicated or erased from its complete parent chain");
            core = test::native_rdd::export_core<NativeNarrowRDD>(sampled);
        });
        heap.collect(); heap.close(); const auto compilations = services->trace()->compilations.load();
        for (unsigned attempt = 0; attempt < 2; ++attempt) for (uint32_t partition = 0; partition < 2; ++partition) {
            auto task = std::make_shared<Context>(int32_t(partition), 2);
            auto iterator = core->compute(*core->partitions()->at(partition), *task);
            auto actual = drain(iterator, false); task->mark_task_completed(); iterator.reset();
            const auto sql = "SELECT * FROM (SELECT value,key,key FROM read_parquet(" + sql_string(file.string()) +
                ") WHERE key IS NOT NULL) USING SAMPLE bernoulli (" + std::to_string(fraction * 100) +
                " PERCENT) REPEATABLE (" + std::to_string(123 + partition) + ")";
            std::string oracle_sql = fraction == 0 ?
                "SELECT value,key,key FROM read_parquet(" + sql_string(file.string()) + ") WHERE FALSE" : sql;
            const std::string ordering = " ORDER BY 1 DESC NULLS LAST,2 DESC";
            if (shape == 1 || shape == 3 || shape == 6) oracle_sql = "SELECT * FROM (" + oracle_sql + ")" + ordering;
            if (shape >= 2 && shape < 7) oracle_sql = "SELECT * FROM (" + oracle_sql + ") LIMIT " + (shape == 4 ? "0" : "7");
            if (shape == 5) oracle_sql = "SELECT * FROM (" + oracle_sql + ")" + ordering;
            if (shape == 7) oracle_sql = "SELECT 1::BIGINT FROM (" + oracle_sql + ")";
            if (shape == 8) oracle_sql = "SELECT * FROM (" + oracle_sql + ") WHERE value IS NOT NULL";
            auto expected = connection.Query(oracle_sql);
            if (expected->HasError()) expected->ThrowError();
            Rows oracle;
            for (d::idx_t row = 0; row < expected->RowCount(); ++row) {
                std::string value;
                for (d::idx_t column = 0; column < (shape == 7 ? 1U : 3U); ++column) {
                    if (column) value += '|'; const auto cell = expected->Collection().GetValue(column,row);
                    value += cell.IsNull() ? "NULL" : cell.ToString();
                }
                oracle.push_back(std::move(value));
            }
            check(actual == oracle, "native Sample differs from its partition-seeded DuckDB oracle or replay");
        }
        check(services->trace()->compilations == compilations && services->trace()->live_leases == 0,
            "Sample retained input resources or compiled after planning owner release");
    }
}
void collect_metrics(const Directory &directory) {
    auto services = Services::create(directory.path / "metrics");
    e::AggregatingAccumulator::NativePtr accumulator;
    std::shared_ptr<NativeNarrowRDD> core;
    std::shared_ptr<NativeNarrowRDD> limited_core;
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto root = util::ThreadContext::bind_root();
        auto backend = test::native_rdd::backend(services);
        auto range = test::native_rdd::make<e::RangeExec>(test::native_rdd::make<c::Range>(0, 6, 1, 2));
        auto session = services->open_compile_session();
        auto &connection = session->connection();
        auto count = bind_native_count_star(connection)->to_aggregate_expression();
        auto sum = bind_native_sum(connection, range->output()[0])->to_aggregate_expression();
        auto avg = bind_native_catalyst_aggregate(connection, "avg", {range->output()[0]})->to_aggregate_expression();
        auto plan = test::native_rdd::make<e::CollectMetricsExec>("observed", e::CollectMetricsExec::Metrics{
            test::native_rdd::make<c::Alias>(count, "n"), test::native_rdd::make<c::Alias>(sum, "sum"),
            test::native_rdd::make<c::Alias>(avg, "avg"),
            test::native_rdd::make<c::Alias>(test::native_rdd::make<c::IsNotNull>(avg), "present")}, range);
        plan->bind_rdd_backend(backend);
        accumulator = plan->accumulator();
        check(accumulator == plan->accumulator() && accumulator->exclude_from_heartbeat() && !accumulator->count_failed_values(),
            "metrics lost original identity or source completion-only policy");
        auto empty = accumulator->value();
        check(accumulator->is_zero() && empty->size() == 1 && empty->GetValue(0, 0).ToString() == "0" &&
            empty->GetValue(1, 0).IsNull() && empty->GetValue(2, 0).IsNull() && !empty->GetValue(3, 0).GetValue<bool>(),
            "empty metrics did not use native aggregate defaults");
        auto all_null = std::dynamic_pointer_cast<e::AggregatingAccumulator>(accumulator->copy_and_reset());
        d::DataChunk nulls; nulls.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::BIGINT});
        nulls.SetCardinality(2);
        nulls.SetValue(0, 0, d::Value(d::LogicalType::BIGINT)); nulls.SetValue(0, 1, d::Value(d::LogicalType::BIGINT));
        all_null->add(nulls); auto null_value = all_null->value();
        check(!all_null->is_zero() && null_value->GetValue(0, 0).ToString() == "2" && null_value->GetValue(1, 0).IsNull() &&
            null_value->GetValue(2, 0).IsNull(), "all-NULL rows were confused with absent input");
        auto constant = test::native_rdd::make<c::Alias>(test::native_rdd::make<c::Literal>(d::Value::BIGINT(7)), "literal");
        auto literal_definition = compile_metrics_aggregation(connection, {constant}, {});
        const auto first = range->output()[0];
        const auto duplicate = test::native_rdd::cast<c::Attribute>(first->new_instance());
        const auto repeated = compile_metrics_aggregation(connection, {constant, constant}, {first, duplicate});
        const auto repeated_input = decode_native_task_fragment(repeated.update).sources.at(0).schema;
        const auto repeated_output = decode_native_task_fragment(repeated.result).output_schema;
        check(repeated_input.size() == 2 && repeated_input[0].name != repeated_input[1].name &&
            repeated_output.size() == 2 && repeated_output[0].name != repeated_output[1].name,
            "private metrics storage must qualify repeated input names and result aliases independently");
        auto business_source = decode_native_task_fragment(literal_definition.update).sources.at(0);
        business_source.identity = "unrelated-business-source";
        register_native_fragment_source(connection, native_source_definition(business_source));
        check(literal_definition == compile_metrics_aggregation(connection, {constant}, {}) &&
            decode_native_task_fragment(literal_definition.update).sources.at(0).port == 1 &&
            decode_native_task_fragment(literal_definition.merge).sources.at(0).port == 2 &&
            decode_native_task_fragment(literal_definition.result).sources.at(0).port == 2,
            "metric programs collided with each other or the enclosing source registry");
        auto literal = e::AggregatingAccumulator::create_native(make_metrics_aggregate_kernel(std::move(literal_definition),
            NativePlanningServicesAttachment::from(c::qualify_native(services))));
        d::DataChunk tuples; tuples.InitializeEmpty({}); tuples.SetCardinality(3); literal->add(tuples);
        check(!literal->is_zero() && literal->value()->GetValue(0, 0).ToString() == "7",
            "zero-column input lost observed tuples or literal result");
        check(plan->output() == range->output() && *plan->output_partitioning() == *range->output_partitioning(),
            "metrics changed business output or partitioning");
        auto ordering = plan->output_ordering(), original = range->output_ordering();
        check(ordering.size() == original.size(), "metrics changed ordering width");
        for (size_t i = 0; i < ordering.size(); ++i)
            check(ordering[i]->fast_equals(*original[i]), "metrics changed business ordering");
        auto cutoff = test::native_rdd::make<e::LocalLimitExec>(0, plan); cutoff->bind_rdd_backend(backend);
        auto projected = test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{plan->output()[0]}, plan);
        projected->bind_rdd_backend(backend);
        rejects([&] { cutoff->execute(); }, "short-circuit consumer");
        auto limited = test::native_rdd::make<e::LocalLimitExec>(1, plan);
        limited->bind_rdd_backend(backend);
        limited_core = test::native_rdd::export_core<NativeNarrowRDD>(
            test::native_rdd::cast<NativeNarrowPlanningRDD>(limited->execute()));
        auto rdd = test::native_rdd::cast<NativeNarrowPlanningRDD>(projected->execute());
        core = test::native_rdd::export_core<NativeNarrowRDD>(rdd);
    });
    heap.collect(); heap.close();
    // Actual frozen native pipelines run after planning ownership is gone.
    auto limited_metrics = std::dynamic_pointer_cast<e::AggregatingAccumulator>(accumulator->copy_and_reset());
    Rows limited_rows;
    for (int32_t p = 0; p < 2; ++p) {
        auto task = std::make_shared<Context>(p, 2); TaskContextScope scope(task);
        auto iterator = limited_core->compute(*limited_core->partitions()->at(p), *task);
        const auto rows = drain(iterator);
        limited_rows.insert(limited_rows.end(), rows.begin(), rows.end());
        task->mark_task_completed(); iterator.reset();
        const auto candidates = task->completed_native_metrics();
        check(candidates.size() == 1, "LocalLimit lost its metric contribution");
        auto update = limited_metrics->native_metric_update(candidates.front().definition, candidates.front().state);
        limited_metrics->merge_node(*update);
    }
    const auto observed = limited_metrics->value();
    check(limited_rows == Rows({"0", "3"}) && observed->GetValue(0, 0).ToString() == "2" &&
        observed->GetValue(1, 0).ToString() == "3",
        "LocalLimit metrics must observe only the rows returned from each partition");
    Rows business;
    for (int32_t p = 0; p < 2; ++p) {
        auto task = std::make_shared<Context>(p, 2); TaskContextScope scope(task);
        auto iterator = core->compute(*core->partitions()->at(p), *task);
        const auto rows = drain(iterator); business.insert(business.end(), rows.begin(), rows.end());
        check(accumulator->is_zero() == (p == 0), "Task-local state escaped before completion");
        task->mark_task_completed(); iterator.reset();
        for (const auto &candidate : task->completed_native_metrics()) {
            auto update = accumulator->native_metric_update(candidate.definition, candidate.state);
            accumulator->merge_node(*update);
        }
    }
    std::sort(business.begin(), business.end());
    check(business == Rows({"0", "1", "2", "3", "4", "5"}), "metrics changed original Range rows");
    auto actual = accumulator->value();
    check(actual->GetValue(0, 0).ToString() == "6" && actual->GetValue(1, 0).ToString() == "15" &&
        actual->GetValue(2, 0).GetValue<double>() == 2.5 && actual->GetValue(3, 0).GetValue<bool>(),
        "native metrics failed count/sum/avg or composed finalization");
    auto copied = std::dynamic_pointer_cast<e::AggregatingAccumulator>(accumulator->copy());
    auto blank = std::dynamic_pointer_cast<e::AggregatingAccumulator>(accumulator->copy_and_reset());
    check(blank->is_zero() && !copied->is_zero(), "metric copy/reset state was aliased");
    blank->set_state(*copied);
    rejects([&] { blank->set_state(*accumulator); }, "empty target");
    blank->reset(); check(!copied->is_zero(), "reset cleared copied source state");
    copied->merge(*accumulator); copied->merge(*accumulator);
    check(copied->value()->GetValue(0, 0).ToString() == "18", "merge became idempotent instead of appending");
    const auto state = accumulator->exported_state();
    auto prepared = accumulator->prepare_merge(accumulator->definition_identity(), {state});
    accumulator->reset();
    check(!e::AggregatingAccumulator::try_commit({prepared}) && accumulator->is_zero(), "stale metric preparation committed");
    auto fresh = accumulator->prepare_merge(accumulator->definition_identity(), {state});
    check(e::AggregatingAccumulator::try_commit({fresh}) && !e::AggregatingAccumulator::try_commit({fresh}) &&
        accumulator->value()->GetValue(0, 0).ToString() == "6", "prepared state did not commit exactly once");
    rejects([&] { accumulator->prepare_merge(std::string(64, 'f'), {state}); }, "definition mismatch");
}

void binding_and_empty(const Directory &directory) {
    auto services=Services::create(directory.path/"empty");auto trace=services->trace();
    e::PlanningHeapHost heap;
    std::shared_ptr<NativeBatchRDD> core,planning_core;
    std::shared_ptr<PlanningServices> planning;
    heap.invoke([&](e::PlanningOwnerAccess &access) {
        auto thread_root=util::ThreadContext::bind_root();
        auto backend=test::native_rdd::backend(services),other=test::native_rdd::backend(services);
        {
            d::DuckDB database(nullptr);
            auto connection=NativePlanningConnection::create(std::make_unique<d::Connection>(database));
            TableDefinition source({},{{7,"key",{LogicalTypeId::Integer},true},{9,"value",{LogicalTypeId::Integer},true}});source.empty_source=true;
            auto child=planned(source,Counter::create());
            auto subquery=test::native_rdd::make<e::SubqueryExec>("bounded-subquery-preparation",child,2);
            check(!backend->subquery_ready(subquery),"a new source subquery has no completed result");
            backend->prepare_subquery(subquery);backend->prepare_subquery(subquery);
            rejects([&]{backend->collect_subquery_ready(subquery);},"not ready");
            d::vector<d::LogicalType> types;for(const auto &attribute:child->output())types.push_back(attribute->data_type());
            auto empty=std::make_shared<NativeLocalRelationData>(connection,types);
            auto completed=test::native_rdd::make<e::CollectedSubqueryResult>(catalyst_local_relation_data(empty));
            backend->install_subquery_result(subquery,completed);
            check(backend->subquery_ready(subquery) && backend->collect_subquery_ready(subquery)==completed,
                "same-query prepare publishes one immutable typed empty result");
            check(!other->subquery_ready(subquery),"another backend cannot consume a foreign preparation");
            rejects([&]{other->collect_subquery_ready(subquery);},"same-query");
            rejects([&]{backend->install_subquery_result(subquery,completed);},"already published");
        }

        TableDefinition empty({},{{7,"key",{},true},{9,"value",{},true}});empty.empty_source=true;
        auto splits=Counter::create();
        auto missing=planned(empty,splits);
        rejects([&]{missing->execute();},"RDD backend unavailable");
        rejects([&]{missing->bind_rdd_backend(backend);},"execution started");
        auto physical=planned(empty,splits);
        auto leaf=physical;
        while (!leaf->children().empty()) leaf=leaf->children()[0];
        auto actual_scan = test::native_rdd::cast<e::datasources::v2::BatchScanExec>(leaf);
        check(bool(actual_scan), "fixture leaf is the actual fixed Scan");
        auto foreign = empty;
        foreign.empty_source = false;
        foreign.files = {directory.path / "must-not-read-foreign.parquet"};
        BoundRelation foreign_relation{91, "other_orders", "foreign", foreign};
        auto foreign_builder = make_native_fixed_read_builder(access,{{"other_orders", foreign}})(
            foreign_relation, c::CaseInsensitiveStringMap{});
        auto foreign_batch = foreign_builder->build()->to_batch();
        auto forwarded_calls = Counter::create();
        auto forwarded = test::native_rdd::make<ForwardedFixedScan>(actual_scan->scan()->read_schema(), foreign_batch, forwarded_calls);
        auto forged = test::native_rdd::make<e::datasources::v2::BatchScanExec>(actual_scan->output(), forwarded,
            e::SparkPlan::Expressions{}, std::nullopt, actual_scan->table());
        forged->bind_rdd_backend(backend);
        rejects([&] { forged->execute(); }, "actual fixed-source Scan");
        check(forwarded_calls.value() == 0, "foreign source reached Batch before native identity verification");
        leaf->bind_rdd_backend(backend);
        rejects([&]{physical->bind_rdd_backend(other);},"conflicting RDD backend");
        // Failed whole-tree binding did not install `other` on the root.
        physical->bind_rdd_backend(backend);
        auto rdd=test::native_rdd::cast<NativeBatchPlanningRDD>(physical->execute());
        check(rdd && rdd->get_num_partitions()==1,"fixed typed empty lost its one-partition RDD contract");
        auto typed=std::dynamic_pointer_cast<const NativeSourceRDDPartition>(rdd->partitions()->at(0));
        auto uris=typed->input();
        rejects([&]{uris.resolve_locations({});},"location resolver");
        check(uris.selected_uris().empty(),"typed empty phase wrapper invented a selected URI");
        core=test::native_rdd::export_core<NativeBatchRDD>(rdd);
        planning=PlanningServices::create(services);
        auto planning_backend = test::native_rdd::backend(planning);
        auto planning_plan = planned(empty, Counter::create());
        planning_plan->bind_rdd_backend(planning_backend);
        auto planning_rdd = test::native_rdd::cast<NativeBatchPlanningRDD>(planning_plan->execute());
        check(planning_rdd && planning_rdd->get_num_partitions() == 1,
            "Master planning capability must construct the actual lineage without task-local services");
        const auto before_planning=planning->compilations;
        planning_core=test::native_rdd::export_core<NativeBatchRDD>(planning_rdd);
        check(planning->compilations==before_planning+1,"Master planning seals its original lineage before Task export");
        rejects([&]{test::native_rdd::backend(std::shared_ptr<Services>{});},"missing native query test services");
    });
    heap.collect();heap.close();
    auto context=std::make_shared<Context>(0,1);auto iterator=core->compute(*core->partitions()->at(0),*context);
    check(!iterator->has_next() && trace->resolutions==0,"typed empty located a URI or produced phantom data");
    context->mark_task_completed();iterator.reset();
    const auto compiled_count=planning->compilations;
    auto missing_task_services=std::make_shared<Context>(0,1);
    rejects([&]{planning_core->compute(*planning_core->partitions()->at(0),*missing_task_services);},"actual task-local execution services");
    check(planning->compilations==compiled_count,"compute must refuse absent execution capability without compilation");
    missing_task_services->mark_task_completed();
}
}

static int run_contract() {
    try {
        auto root = util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        Directory directory;
        const auto run = [](const char *name, auto test) {
            try { test(); }
            catch (const std::exception &error) {
                throw std::runtime_error(std::string(name) + ": " + error.what());
            }
        };
        run("actual lineage", [&] { actual_lineage(directory); });
        run("Expand consumers", [&] { expand_consumers(directory); });
        run("Expand source domains", [&] { expand_source_domains(directory); });
        run("collection generator 0", [&] { collection_generate_source_domains(directory, 0); });
        run("collection generator 1", [&] { collection_generate_source_domains(directory, 1); });
        run("collection generator 2", [&] { collection_generate_source_domains(directory, 2); });
        run("stack source domains", [&] { stack_generate_source_domains(directory); });
        run("sample source domains", [&] { sample_source_domains(directory); });
        run("collect metrics", [&] { collect_metrics(directory); });
        run("binding and empty", [&] { binding_and_empty(directory); });
        directory.success=true;std::cout<<"native Source/Narrow RDD contracts passed\n";return 0;
    } catch (const std::exception &error) { ADD_FAILURE() <<error.what()<<'\n';return 1; }
    return 0;
}

TEST(SparkNativeRdd, NativeRddPlanningAndExecutionLifecycle) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
