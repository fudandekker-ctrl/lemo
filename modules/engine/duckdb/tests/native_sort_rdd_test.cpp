#include "gtest_runner.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
#include "native_rdd_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <unistd.h>
#include <atomic>
#include <iostream>
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected rejection: " + text);
}
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(bool nocase=false) : database_(nullptr), connection_(database_) {
        if(nocase) {
            auto result=connection_.Query("SET default_collation = 'nocase'");
            if(result->HasError())result->ThrowError();
        }
    }
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_; d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<Services> create(std::shared_ptr<NativeSparkContext> context) {
        if(!NativeSparkContext::is_native_safe(context))throw std::invalid_argument("uncertified native ordering Context");
        auto value=std::shared_ptr<Services>(new Services(std::move(context)));value->owner_=value;return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if(!value)throw std::invalid_argument("missing native ordering services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner) || !NativeSparkContext::is_native_safe(value->context_))
            throw std::invalid_argument("foreign native ordering services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; return std::make_unique<Compile>(nocase);
    }
    mutable int compilations = 0;
    bool nocase=false;
private: explicit Services(std::shared_ptr<NativeSparkContext> context):context_(std::move(context)){}
    std::weak_ptr<Services> owner_;const std::shared_ptr<NativeSparkContext> context_;
};
class Context final : public TaskContextImpl {
public:
    Context() : TaskContextImpl(1,0,0,700,0,1,{},std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override {
        throw std::logic_error("no metrics provider in metadata fixture");
    }
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override {
        throw std::logic_error("no accumulator provider in metadata fixture");
    }
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::Services>> {
    static std::shared_ptr<::Services> prepare(std::shared_ptr<::Services> value){validate(value);return value;}
    static void validate(const std::shared_ptr<::Services> &value){::Services::validate(value);}
};
}
namespace {
using Counter=test::native_rdd::Counter;
e::PlanningBorrow<const e::datasources::v2::BatchScanExec> physical_scan(const TableDefinition &fixed,
        Counter splits) {
    BoundRelation relation{9,"orders","o",fixed};
    relation.definition.files.clear(); relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear(); relation.definition.file_row_groups.clear();
    auto access=e::CurrentAccess::get();
    using Capture=std::tuple<c::QualifiedNative<Counter>>;
    auto split=NativeFixedSplitProvider::make(access,Capture{c::qualify_native(splits)},
        [](e::PlanningOwnerAccess &,const Capture &capture,physical::SourcePartitionDomain domain){
            std::get<0>(capture).get().increment();return physical::fixed_source_domain_partitions(domain);
        });
    auto table=test::native_rdd::make<NativeQueryTable>(relation,make_native_fixed_read_builder(access,{{"orders",fixed}},split));
    auto logical = c::DataSourceRelation::create(access,table);
    auto optimized = test::native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(logical);
    auto scan = test::native_rdd::cast<c::DataSourceScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return test::native_rdd::make<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}
e::PlanningBorrow<const c::SortOrder> order(const std::shared_ptr<Services> &services,
        const e::SparkPlan::Attributes &attributes) {
    auto session=services->open_compile_session();
    c::AttributeSeq input(attributes);
    CatalystExpressionCompiler compiler(session->connection(),input);
    return compiler.bind_order(test::native_rdd::make<c::SortOrder>(attributes[0],c::SortDirection::descending(),c::NullOrdering::nulls_first()));
}
void exercise(const TableDefinition &fixed,const fs::path &directory) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([] { return util::CallSite{"native Sort test","actual narrow Sort"}; },
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create();auto scan=physical_scan(fixed,splits);
        auto source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(scan));
        auto key=test::native_rdd::make<c::SortOrder>(scan->output()[0],c::SortDirection::descending(),c::NullOrdering::nulls_first());
        auto plan=test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{key},false,scan);
        auto sorted=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(plan,source));
        check(sorted && sorted->parent()==source && sorted->partitions()->size()==source->partitions()->size() &&
            sorted->dependencies()->size()==1 && !sorted->partitioner(),"Sort changed actual partitions or invented preserved RDD partitioner");
        check(!key->native_binding() && sorted->region()->fast_equals(*plan) && sorted->sort_binding() &&
            sorted->sort_binding()->orders().size()==1 && sorted->sort_binding()->orders()[0]->native_binding() &&
            sorted->sort_binding()->input_ordinals()==std::vector<std::optional<uint32_t>>{0} && services->compilations==1,
            "Sort certificate did not bind actual metadata separately while retaining unchanged prepared identity");
        sorted->sort_binding()->validate(*plan,source->region()->output(),prepare_native_rdd_output_schema(*source));
        auto dependency=std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(sorted->dependencies()->front());
        check(dependency && dependency->rdd()==source->core() && dependency->get_parents(1)==std::vector<int32_t>{1},"Sort lost original OneToOne dependency");
        for(size_t i=0;i<source->partitions()->size();++i)
            check(sorted->partitions()->at(i)==source->partitions()->at(i),"Sort replaced its original source partition payload");
        NativeRDDRegionSelection self_cut{sorted,{{sorted->region(),sorted,{}}}};
        rejects([&]{compile_native_rdd_region(self_cut);},"cannot replace itself");
        auto compiled=compile_native_rdd_region(*sorted);
        check(compiled.computation->fragment().partitioning.scope==NativePartitionScope::RowLocal &&
            (compiled.computation->fragment().format_version==39 || compiled.computation->fragment().format_version==40),
            "local Sort lost the existing partition-local Order capability");
        check(compiled.computation && compiled.ports.size()==1 && compiled.source_port==1 && splits.value()==1 && services->compilations==2,
            "Sort did not compile as one native Task input or resplit source");
        const auto source_output=prepare_native_rdd_output_schema(*source);
        const auto source_cut=compile_native_rdd_region(NativeRDDRegionSelection{sorted,{{sorted->region()->children()[0],source,
            source_output,NativeRDDRegionInputRole::SourceComputationOutput}}});
        check(source_cut.computation && source_cut.computation->fragment().sources[0].schema==source_output,
            "Sort could not consume its actual Source computation output layout");
        for(size_t i=0;i<source->partitions()->size();++i) {
            const auto part=std::dynamic_pointer_cast<const NativeSourceRDDPartition>(source->partitions()->at(i));
            auto engine=std::make_shared<DuckDBExecutor>((directory/("read-"+std::to_string(i))).string());
            auto uri=native_fixed_uri_input(*source->source_partitions()[i],compiled.source_port);
            StorageScanSession lease(*engine,uri.selected_uris());
            auto files=uri.resolve_locations([&](const std::string &selected){return lease.location(selected);});
            auto checked=compiled.computation;
            DuckDBPlan native{[checked,files](d::Connection &connection){return restore_native_task(connection,checked->fragment(),{files},{},checked);}};
            auto stream=NativeQueryStream::open(engine,native);std::vector<std::string> actual;
            while(auto chunk=stream->fetch())for(d::idx_t row=0;row<chunk->size();++row) {
                const auto cell=chunk->GetValue(0,row), payload=chunk->GetValue(1,row);actual.push_back((cell.IsNull()?"NULL":cell.ToString())+"|"+(payload.IsNull()?"NULL":payload.ToString()));
            }
            check(actual==(i==0?std::vector<std::string>{"NULL|NULL","2|a","2|a","1|b"}:std::vector<std::string>{"3|three","0|zero"}),
                "checked Sort Task did not execute native DESC/NULLS FIRST on each actual source split");
        }
        auto global=test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{key},true,scan);
        const auto before=services->compilations;
        rejects([&]{backend->sort(global,source);},"already prepared OrderedDistribution");
        check(services->compilations==before,"unsupported global Sort opened native compiler");
        auto forced=test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{key},false,scan,1);
        auto forced_rdd=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->sort(forced,source));
        rejects([&]{compile_native_rdd_region(*forced_rdd);},"forced-spill");
        auto gather_plan=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(c::SinglePartition::instance(),scan);
        auto gather=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(gather_plan,source));
        auto global_single=test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{key},true,gather_plan);
        auto single=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(global_single,gather));
        check(single && single->get_num_partitions()==1 && !single->partitioner() && gather->partitioner(),
            "Sort must not retain source mapPartitionsInternal partitioner by default");
        check(bool(compile_native_rdd_region(*single).computation),"prepared Single global Sort did not compile");
        auto right_scan=physical_scan(fixed,splits);auto right_source=backend->data_source(right_scan);
        auto left_plan=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{scan->output()[0]},2),scan);
        auto right_plan=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{right_scan->output()[0]},2),right_scan);
        auto left=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(left_plan,source));
        auto right=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(right_plan,right_source));
        auto join_plan=test::native_rdd::make<e::joins::ShuffledHashJoinExec>(e::SparkPlan::Expressions{left_plan->output()[0]},
            e::SparkPlan::Expressions{right_plan->output()[0]},test::native_rdd::make<c::Inner>(),c::BuildRight,std::nullopt,left_plan,right_plan);
        auto join=test::native_rdd::cast<NativeJoinPlanningRDD>(backend->shuffled_hash_join(join_plan,left,right));
        auto join_sort_plan=test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{order(services,join_plan->output())},false,join_plan);
        auto join_sort=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(join_sort_plan,join));
        NativeRDDRegionSelection selected{join_sort,{{join_sort->region()->children()[0],join,prepare_native_rdd_output_schema(*join)}}};
        auto cut=compile_native_rdd_region(selected);
        check(cut.ports.size()==1 && join_sort->task_inputs().size()==2 && join_sort->partitions()->at(0)==join->partitions()->at(0),
            "Sort over Join lost actual multi-leaf lineage or recompiled Join cutoff");
        auto local_plan=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{join_sort_plan->output()[0]},join_sort_plan);
        auto local=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(local_plan,join_sort));
        NativeRDDRegionSelection above_sort{local,{{local->region()->children()[0],join_sort,prepare_native_rdd_output_schema(*join_sort)}}};
        check(compile_native_rdd_region(above_sort).ports.size()==1,"Local did not bind the actual Sort output cutoff");
        auto filter_plan=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(scan->output()[0]),scan);
        auto filter=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(filter_plan,source));
        auto project_plan=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{filter_plan->output()[0]},filter_plan);
        auto project=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(project_plan,filter));
        NativeRDDRegionSelection arbitrary{project,{{project->region()->children()[0],filter,{}}}};
        rejects([&]{compile_native_rdd_region(arbitrary);},"selected Sort region boundary");
        auto filter_sort_plan=test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{order(services,filter_plan->output())},false,filter_plan);
        auto filter_sort=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(filter_sort_plan,filter));
        NativeRDDRegionSelection sort_parent{filter_sort,{{filter_sort->region()->children()[0],filter,prepare_native_rdd_output_schema(*filter)}}};
        check(compile_native_rdd_region(sort_parent).ports.size()==1,"Sort could not bind its actual immediate narrow parent");
        auto text_key=test::native_rdd::make<c::SortOrder>(scan->output()[1],c::SortDirection::ascending());
        auto text_sort=test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{text_key},false,scan);
        services->nocase=true;
        {
            auto session=services->open_compile_session();
            c::AttributeSeq input(scan->output());
            CatalystExpressionCompiler compiler(session->connection(),input);
            auto bound=compiler.bind_order(text_key);auto compiled_order=compiler.compile_order(*bound);
            check(bound->native_binding()->prepared_type.EqualsIncludingCollation(bound->native_binding()->input_type) &&
                !dynamic_cast<const d::BoundReferenceExpression *>(compiled_order.expression.get()),
                "nocase fixture must witness a same-type hidden native ordering rewrite");
        }
        rejects([&]{backend->sort(text_sort,source);},"unchanged direct input slot");
        services->nocase=false;
        auto binary_sorted=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(text_sort,source));
        check(bool(binary_sorted->sort_binding()),"binary VARCHAR direct-slot ordering was rejected");
        services->nocase=true;
        rejects([&]{compile_native_rdd_region(*binary_sorted);},"unchanged direct input slot");
        services->nocase=false;
        auto execution=plan->clone();execution->bind_rdd_backend(backend);
        check(bool(test::native_rdd::cast<NativeNarrowPlanningRDD>(execution->execute())),"Sort doExecute did not delegate actual native narrow RDD");
    });
    heap.collect();heap.close();
}

}

static int run_contract() {
    fs::path directory;
    try {
        lemo::test::initialize_planner_conf();
        auto binding = lemo::util::ThreadContext::bind_root();
        auto pattern = (fs::temp_directory_path()/"lemo-native-sort-rdd-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("fixture directory"); directory = pattern;
        DuckDBExecutor writer((directory/"writer").string());
        auto a = directory/"a.parquet", b = directory/"b.parquet";
        writer.query("COPY (SELECT * FROM (VALUES (2::BIGINT,'a'::VARCHAR),(NULL,NULL),(1,'b'),(2,'a')) t(key,value)) TO " + sql_string(a.string()) + " (FORMAT PARQUET)");
        writer.query("COPY (SELECT * FROM (VALUES (0::BIGINT,'zero'::VARCHAR),(3,'three')) t(key,value)) TO " + sql_string(b.string()) + " (FORMAT PARQUET)");
        exercise(discover_parquet_table({a,b}),directory);
        fs::remove_all(directory);
        std::cout << "native Sort narrow RDD and checked native Task contracts passed\n"; return 0;
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what() << " fixture retained: " << directory << '\n'; return 1;
    }
    return 0;
}

TEST(NativeSortRdd, LocalSortAndNativeTaskCompilation) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
