#include "gtest_runner.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "native_rdd_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/spark_task/input.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/local_table_scan_exec.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb.hpp>
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/executor/executor.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
namespace {
using namespace lemo;
namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace a=e::aggregate;namespace fs=std::filesystem;
void check(bool condition,const char *message){if(!condition)throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text){
    try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}
    throw std::runtime_error("missing zero-column refusal: "+text);
}
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(bool nocase=false) : database_(nullptr), owner_(NativePlanningConnection::create(std::make_unique<d::Connection>(database_))) {
        if(nocase) {
            auto result=owner_.get()->Query("SET default_collation = 'nocase'");
            if(result->HasError())result->ThrowError();
        }
    }
    d::Connection &connection() override { return *owner_.get(); }
    NativePlanningConnection owner() const { return owner_; }
private: d::DuckDB database_; NativePlanningConnection owner_;
};
class Services final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<Services> create() {
        auto value=std::shared_ptr<Services>(new Services);value->owner_=value;return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if(!value)throw std::invalid_argument("missing zero-column services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner))throw std::invalid_argument("foreign zero-column services");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; return std::make_unique<Compile>(nocase);
    }
    mutable int compilations = 0;
    bool nocase=false;
private:
    Services():context_(NativeSparkContext::create_native_safe(&call_site,NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}))){}
    static util::CallSite call_site(){return {"zero-column fixture","actual empty Project metadata"};}
    const std::shared_ptr<NativeSparkContext> context_;
    std::weak_ptr<Services> owner_;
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

// SparkStrategies.singleRowRdd contains exactly one InternalRow() with no
// fields. LIMIT changes that row bag, independently of its transport carrier.
void one_row_limits() {
    auto services=Services::create();auto backend=test::native_rdd::backend(services);
    auto seed=test::native_rdd::cast<NativeOneRowPlanningRDD>(
        backend->one_row(test::native_rdd::make<e::RDDScanExec>()));
    auto collect=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(backend->collect_limit(
        test::native_rdd::make<e::CollectLimitExec>(1,seed->region()),seed));
    auto collected=compile_native_rdd_region(*collect);
    check(collect->get_num_partitions()==1 && collected.output_layout->row_carrier_ordinal()==0 &&
        collected.output_layout->business_attributes().empty(),
        "zero-column OneRow Collect lost its singleton row-domain layout");
    auto topk=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(
        test::native_rdd::make<e::TakeOrderedAndProjectExec>(1,c::SortOrder::Ordering{},
            e::TakeOrderedAndProjectExec::NamedList{},seed->region()),seed));
    auto selected=compile_native_rdd_region(*topk);
    check(topk->get_num_partitions()==1 && selected.output_layout->row_carrier_ordinal()==0 &&
        selected.output_layout->business_attributes().empty(),
        "empty-order OneRow TopK lost its zero-field slice/project semantics");
    auto united=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(
        test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{seed->region(),seed->region()}),{seed,seed}));
    check(united->get_num_partitions()==2 && prepare_native_rdd_output_layout(united)->business_attributes().empty(),
        "zero-column Union collapsed repeated singleton branch occurrences");
    for(size_t branch=0;branch<2;++branch) {
        auto code=compile_native_union_branch(*united,branch);
        check(code.computation->fragment().sources.size()==1 && code.output_layout->row_carrier_ordinal()==0,
            "zero-column Union branch lost its exact input and private row-domain output");
    }
    auto coalesced=test::native_rdd::cast<NativeCoalescedPlanningRDD>(backend->coalesce(
        test::native_rdd::make<e::CoalesceExec>(1,seed->region()),seed));
    check(coalesced->get_num_partitions()==1 && compile_native_coalesced_output(*coalesced).output_layout->row_carrier_ordinal()==0,
        "OneRow Coalesce lost its zero-column singleton row domain");
    auto empty=test::native_rdd::cast<NativeLocalTablePlanningRDD>(backend->local_table_scan(
        test::native_rdd::make<e::LocalTableScanExec>(e::SparkPlan::Attributes{},
            e::PlanningBorrow<const c::LocalRelationData>{},e::PlanningBorrow<const c::SparkDataStream>{},3)));
    for(int32_t requested:{1,3}) {
        auto grouped=test::native_rdd::cast<NativeCoalescedPlanningRDD>(backend->coalesce(
            test::native_rdd::make<e::CoalesceExec>(requested,empty->region()),empty));
        check(grouped->get_num_partitions()==(requested==1?1:0),
            "empty zero-column Coalesce lost Spark's Single versus zero-partition distinction");
        check(compile_native_coalesced_output(*grouped).output_layout->row_carrier_ordinal()==0,
            "empty Coalesce lost its authenticated zero-column output layout");
    }
    auto project=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
        test::native_rdd::make<c::Alias>(test::native_rdd::make<c::Literal>(d::Value::BIGINT(7)),"k")},seed->region());
    auto projected=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(project,seed));
    auto order=test::native_rdd::make<c::SortOrder>(project->output()[0],c::SortDirection::ascending());
    auto sorted=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(
        test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{order},false,project),projected));
    check(find_native_one_row_input(*sorted)==seed && compile_native_rdd_region(*sorted).ports.empty(),
        "OneRow Sort invented a source or lost its actual singleton seed");
    for(int32_t count:{0,1,2}) {
        auto limit=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(
            test::native_rdd::make<e::LocalLimitExec>(count,seed->region()),seed));
        check(find_native_one_row_input(*limit)==seed && limit->get_num_partitions()==1,
            "OneRow Limit lost its actual inputless singleton partition");
        auto nested=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(
            test::native_rdd::make<e::LocalLimitExec>(1,limit->region()),limit));
        auto filter=test::native_rdd::make<e::FilterExec>(
            test::native_rdd::make<c::Literal>(d::Value::BOOLEAN(true)),nested->region());
        auto filtered=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(filter,nested));
        auto code=compile_native_rdd_region(*filtered);
        check(code.ports.empty() && code.computation->fragment().sources.empty() &&
            code.output_layout->business_attributes().empty() && code.output_layout->row_carrier_ordinal()==0,
            "zero-column Limit/Filter exposed a carrier as a business column or external input");
        auto session=services->open_compile_session();
        auto plan=restore_native_task_plan(session->connection(),code.computation->fragment());
        auto result=session->connection().Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan.root)));
        result->Complete();if(result->HasError())result->ThrowError();
        check(result->RowCount()==(count==0?0:1),"zero-column OneRow Limit changed its row multiplicity");
    }
}

void rdd_layout(const TableDefinition &fixed) {
    auto services=Services::create();auto backend=test::native_rdd::backend(services);
    auto splits=Counter::create();auto scan=physical_scan(fixed,splits);
    auto source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(scan));
    auto project=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{},scan);
    auto zero=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(project,source));
    const auto layout=prepare_native_rdd_output_layout(zero);
    check(layout->owner()==zero && layout->business_attributes().empty() && layout->business_to_storage().empty() &&
        layout->row_carrier_ordinal()==std::optional<uint32_t>{0} && layout->storage_schema().size()==1,
        "zero-column RDD has no actual-owner/private row-domain layout");
    layout->validate(*zero,layout->storage_schema());
    check(layout->storage_schema()[0].type.kind==StorageTypeId::BigInt && !layout->storage_schema()[0].nullable,
        "row-domain storage must be a private canonical non-NULL BIGINT carrier");
    check(zero->region()->output().empty() && zero->parent()==source && zero->partitions()->at(0)==source->partitions()->at(0),
        "row carrier leaked a Catalyst attribute or changed actual narrow parent/partition");
    auto other=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(project,source));
    rejects([&]{layout->validate(*other,layout->storage_schema());},"actual RDD owner/physical schema");
    auto invalid=layout->storage_schema();invalid[0].nullable=true;
    rejects([&]{prepare_native_rdd_output_layout(zero,invalid);},"canonical row carrier");
    invalid=layout->storage_schema();invalid[0].type={StorageTypeId::Integer};
    rejects([&]{prepare_native_rdd_output_layout(zero,invalid);},"canonical row carrier");
    invalid=layout->storage_schema();invalid[0].id=2;
    rejects([&]{prepare_native_rdd_output_layout(zero,invalid);},"canonical row carrier");
    rejects([&]{prepare_native_rdd_output_layout(source,layout->storage_schema());},"width differs");
    auto code=compile_native_rdd_region(*zero);
    check(code.output_layout && code.output_layout->owner()==zero && code.computation->fragment().output_schema==layout->storage_schema() &&
        splits.value()==1,"zero-column output was not genuinely compiled/sealed without re-splitting Source");
    auto metadata=services->open_compile_session();
    auto star=bind_native_count_star(metadata->connection())->to_aggregate_expression();
    auto &actual_metadata=dynamic_cast<Compile &>(*metadata);
    a::AggUtils utils(test::native_rdd::make<test::native_rdd::PlannerBackend>(actual_metadata.owner()));
    auto final=utils.plan_aggregate_without_distinct({}, {star},{test::native_rdd::make<c::Alias>(star->result_attribute(),"n")},project).front();
    auto partial_node=test::native_rdd::cast<a::HashAggregateExec>(final->children()[0]);
    auto partial=test::native_rdd::cast<NativeAggregatePlanningRDD>(backend->hash_aggregate(partial_node,zero));
    check(partial->phase_binding()->input_layout()->owner()==zero && partial->phase_binding()->input_layout()->row_carrier_ordinal() &&
        partial->phase_binding()->request().child->output().empty(),"COUNTSTAR lost its actual empty Project input owner/business layout");
    // Whole-region and genuine immediate-parent-cutoff compile both preserve
    // the zero-field semantic input; the latter consumes its private carrier.
    auto inline_code=compile_native_rdd_region(*partial);
    auto cutoff=partial->region()->children()[0];
    auto boundary_code=compile_native_rdd_region(NativeRDDRegionSelection{partial,{{cutoff,zero,layout->storage_schema()}}});
    check(inline_code.computation && boundary_code.computation && splits.value()==1,"COUNTSTAR native code or actual cutoff changed source occurrence");
    auto signature=native_fragment_layout(metadata->connection(),boundary_code.computation->fragment().payload);
    check(signature.sources.size()==1 && signature.sources[0].types.size()==1 && signature.sources[0].types[0]==d::LogicalType::BIGINT,
        "cross-Task zero-column input must consume exactly the sealed private carrier layout");
    auto witness_input=NativeTaskSource{19,"actual-zero-output",layout->storage_schema()};
    auto binder=d::Binder::CreateBinder(*metadata->connection().context);
    rejects([&]{compile_native_boundary_input(metadata->connection(),{},witness_input,*binder,NativeInputProjection::identity());},"complete physical schema");
}
// A batch fixture supplies existing native rows only. It never computes counts
// or synthesizes default rows and is not installed as production Task services.
class BatchScan final : public NativeInputScan {
public:
    struct Global final : d::GlobalTableFunctionState { size_t next=0;std::vector<d::column_t> columns; };
    explicit BatchScan(std::shared_ptr<const std::vector<std::shared_ptr<d::DataChunk>>> batches):batches_(std::move(batches)){}
    d::unique_ptr<d::GlobalTableFunctionState> init_global(d::ClientContext &,d::TableFunctionInitInput &input)override{
        auto state=d::make_uniq<Global>();state->columns.assign(input.column_ids.begin(),input.column_ids.end());return state;
    }
    d::unique_ptr<d::LocalTableFunctionState> init_local(d::ExecutionContext &,d::TableFunctionInitInput &,d::GlobalTableFunctionState *)override{
        return d::make_uniq<d::LocalTableFunctionState>();
    }
    void scan(d::ClientContext &,d::TableFunctionInput &input,d::DataChunk &output)override{
        auto &state=input.global_state->Cast<Global>();
        if(state.next==batches_->size()){output.SetChildCardinality(0);input.async_result=d::AsyncResult::FromChunk(output);return;}
        const auto &batch=*batches_->at(state.next++);
        for(size_t i=0;i<state.columns.size();++i){
            // DuckDB can request only a row-id placeholder after pruning every
            // field. Its value is unused; cardinality still comes from batch.
            if(state.columns[i]==d::COLUMN_IDENTIFIER_ROW_ID) output.data[i].Reference(d::Value::BIGINT(0),d::count_t(batch.size()));
            else {check(state.columns[i]<batch.ColumnCount(),"fixture projected outside source");output.data[i].Reference(batch.data[state.columns[i]]);}
        }
        output.CheckCardinality(batch.size());input.async_result=d::AsyncResult::FromChunk(output);
    }
private:std::shared_ptr<const std::vector<std::shared_ptr<d::DataChunk>>> batches_;
};
void native_rows(size_t n) {
    d::DuckDB db(nullptr);d::Connection connection(db);
    auto data=connection.Query("SELECT i::BIGINT raw FROM range("+std::to_string(n)+")t(i)");
    if(data->HasError())data->ThrowError();
    auto batches=std::make_shared<std::vector<std::shared_ptr<d::DataChunk>>>();
    while(auto input=data->Fetch()){
        auto copy=std::make_shared<d::DataChunk>();copy->Initialize(d::Allocator::DefaultAllocator(),input->GetTypes());input->Copy(*copy);batches->push_back(std::move(copy));
    }
    NativeTaskSource source{21,"native-existing-rows",{{1,"raw",{StorageTypeId::BigInt},true}}};
    auto binder=d::Binder::CreateBinder(*connection.context);
    rejects([&]{compile_native_boundary_input(connection,{},source,*binder);},"complete physical schema");
    auto zero=compile_native_boundary_input(connection,{},source,*binder,NativeInputProjection::columns({}));
    check(zero->types.empty(),"explicit empty projection did not preserve semantic zero width");
    auto proof=retain_native_row_domains(zero,*binder);proof.validate(*zero);
    check(proof.carries_zero_column_rows() && zero->types==d::vector<d::LogicalType>{d::LogicalType::BIGINT},"native lifting did not issue its actual row carrier proof");
    auto another=compile_native_boundary_input(connection,{},source,*binder,NativeInputProjection::columns({}));
    auto another_proof=retain_native_row_domains(another,*binder);
    rejects([&]{proof.validate(*another);},"another root/layout");
    register_native_fragment_input(connection,native_source_definition(source),[batches](d::ClientContext &,uint64_t){return std::make_shared<BatchScan>(batches);});
    auto result=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(zero)));
    result->Complete();if(result->HasError())result->ThrowError();
    check(result->RowCount()==n,"explicit zero-field projection/carrier changed original row multiplicity");
    auto key=test::native_rdd::make<c::AttributeReference>("raw",d::LogicalType::BIGINT);
    rejects([&]{compile_native_boundary_input(connection,{key},source,*binder,NativeInputProjection::columns({9}));},"outside its schema");
    check(bool(compile_native_boundary_input(connection,{key,key},source,*binder,NativeInputProjection::columns({0,0}))),"ordinary duplicate mapping regressed");
    auto empty=compile_native_boundary_input(connection,{},source,*binder,NativeInputProjection::columns({}));
    auto semantic_child=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{},
        test::native_rdd::make<e::PlanLater>(test::native_rdd::make<c::LocalRelation>(c::LogicalPlan::Attributes{key})));
    auto star=bind_native_count_star(connection)->to_aggregate_expression();
    a::AggregateExecRequest request;request.child=semantic_child;request.aggregate_expressions={star};request.aggregate_attributes={star->result_attribute()};
    request.result_expressions={test::native_rdd::make<c::Alias>(star->result_attribute(),"n")};
    auto count=compile_native_aggregate_phase(connection,request,std::move(empty),
        {binder->GenerateTableIndex(),binder->GenerateTableIndex(),binder->GenerateTableIndex(),binder->GenerateTableIndex()},
        NativeAggregateDistinctInput::NoDistinct);
    auto count_proof=retain_native_row_domains(count,*binder);check(!count_proof.carries_zero_column_rows(),"COUNTSTAR result was mistaken for a private zero-field result");
    auto counted=connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(count)));
    counted->Complete();if(counted->HasError())counted->ThrowError();
    check(counted->RowCount()==1 && counted->Collection().GetValue(0,0).GetValue<int64_t>()==int64_t(n),
        "actual native COUNTSTAR did not consume exact zero-column source row domain");
}
}

static int run_contract() {
    try{
        lemo::test::initialize_planner_conf();
        e::PlanningHeapHost heap;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto root=util::ThreadContext::bind_root();one_row_limits();for(size_t n:{size_t(0),size_t(1),size_t(17)})native_rows(n);
        });
        heap.collect();
        std::string pattern=(fs::temp_directory_path()/"lemo-zero-column-XXXXXX").string();if(!mkdtemp(pattern.data()))throw std::runtime_error("fixture directory");
        const fs::path directory=pattern;
        struct Cleanup {
            fs::path path;
            ~Cleanup() { std::error_code error; fs::remove_all(path,error); if(error) ADD_FAILURE() << "fixture cleanup: " << error.message(); }
        } cleanup{directory};
DuckDBExecutor writer((directory/"writer").string());const auto file=directory/"rows.parquet";
        writer.query("COPY (SELECT i::BIGINT k,i::BIGINT v FROM range(17)t(i)) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
        auto fixed=discover_parquet_table({file});
        heap.invoke([&](e::PlanningOwnerAccess &) {auto root=util::ThreadContext::bind_root();rdd_layout(fixed);});
        heap.collect();heap.close();
        std::cout<<"Native zero-column output layout/typed projection/COUNTSTAR contracts passed\n";
    }catch(const std::exception &error){ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(NativeZeroColumnRdd, ZeroColumnLayoutAndRowCount) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
