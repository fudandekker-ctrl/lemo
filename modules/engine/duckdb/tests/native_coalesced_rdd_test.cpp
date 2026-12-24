#include "gtest_runner.hpp"
#include "native_rdd_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/dependency.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/table/parquet.hpp"
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
#include <cstdlib>
#include <exception>
namespace {
using namespace lemo;
namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace fs=std::filesystem;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F> void rejects(F action,const std::string &message) {
    try { action(); } catch(const std::exception &error) {
        if(message.empty() || std::string(error.what()).find(message)!=std::string::npos)return;
        throw;
    }
    throw std::runtime_error("missing Coalesce refusal: "+message);
}
struct Directory {
    fs::path path;
    Directory() {
        auto pattern=(fs::temp_directory_path()/"lemo-native-coalesce-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("Coalesce fixture directory");
        path=created;
    }
    ~Directory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"Coalesce fixture retained: "<<path<<'\n';return;
        }
        std::error_code error;fs::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove Coalesce fixture "<<path<<": "<<error.message();
    }
};
class Compile final : public NativeRDDCompileSession {
public:
    Compile():database_(nullptr),connection_(database_){}
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_;d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    static std::shared_ptr<Services> create(std::shared_ptr<NativeSparkContext> context) {
        if(!NativeSparkContext::is_native_safe(context))throw std::invalid_argument("uncertified fixture Context");
        auto value=std::shared_ptr<Services>(new Services(std::move(context)));value->owner_=value;return value;
    }
    static void validate(const std::shared_ptr<Services> &value) {
        if(!value)throw std::invalid_argument("missing native phase services");
        auto owner=value->owner_.lock();
        if(!owner || owner.get()!=value.get() || owner.owner_before(value) || value.owner_before(owner) || !NativeSparkContext::is_native_safe(value->context_))
            throw std::invalid_argument("foreign native phase services backing");
    }
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations;return std::make_unique<Compile>();
    }
    mutable int compilations=0;
private: explicit Services(std::shared_ptr<NativeSparkContext> context):context_(std::move(context)){}
    std::weak_ptr<Services> owner_;const std::shared_ptr<NativeSparkContext> context_;
};
class Context final : public TaskContextImpl {
public:
    Context(int32_t partition,int32_t count):TaskContextImpl(1,0,partition,700+partition,0,count,{},
        std::make_shared<LocalProperties>(),{},{},1){}
};
} // namespace
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<::Services>> {
    static std::shared_ptr<::Services> prepare(std::shared_ptr<::Services> value){validate(value);return value;}
    static void validate(const std::shared_ptr<::Services>&value){::Services::validate(value);}
};
}
namespace {
using Counter=test::native_rdd::Counter;
e::PlanningBorrow<const e::datasources::v2::BatchScanExec> physical_scan(const TableDefinition &fixed,
        const std::string &name,Counter splits) {
    BoundRelation relation{9,name,"source",fixed};
    relation.definition.files.clear();relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear();relation.definition.file_row_groups.clear();
    auto access=e::CurrentAccess::get();
    using Capture=std::tuple<c::QualifiedNative<Counter>>;
    auto split=NativeFixedSplitProvider::make(access,Capture{c::qualify_native(splits)},
        [](e::PlanningOwnerAccess &,const Capture &capture,physical::SourcePartitionDomain domain){
            std::get<0>(capture).get().increment();return physical::fixed_source_domain_partitions(domain);
        });
    auto table=test::native_rdd::make<NativeQueryTable>(relation,make_native_fixed_read_builder(access,{{name,fixed}},split));
    auto logical=c::DataSourceRelation::create(access,table);
    auto optimized=test::native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(logical);
    auto scan=test::native_rdd::cast<c::DataSourceScanRelation>(optimized);
    check(bool(scan),"Coalesce fixture requires actual V2 ScanRelation");
    return test::native_rdd::make<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}
class DuplicatePolicy final : public NativePartitionCoalescer {
    friend struct c::NodeFactory<DuplicatePolicy>;
    using GCArgs=std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    DuplicatePolicy(e::PlanningOwnerAccess &access,GCArgs &&) noexcept:NativePartitionCoalescer(access){}
    Groups coalesce(int32_t requested,const rdd::RDDNode::Partitions &parts) const override {
        auto groups=test::native_rdd::make<NativeContiguousPartitionCoalescer>()->coalesce(requested,parts);
        check(!groups.empty() && !groups.front().empty() && !groups.back().empty(),"duplicate-policy fixture requires nonempty groups");
        groups.back().back()=groups.front().front();return groups;
    }
};
void exercise(const TableDefinition &table) {
    e::PlanningHeapHost heap;
    std::vector<std::function<void()>> native_actions;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([]{return util::CallSite{"Coalesce fixture","actual many-parent narrow dependency"};},
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create();auto scan=physical_scan(table,"source",splits);
        auto parent=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->data_source(scan));
        check(parent && parent->get_num_partitions()==10,"Coalesce fixture must expose 10 actual source partitions");
        const auto source_parts=parent->partitions();
        for(int32_t requested:{1,2,3,10,20}) {
            auto node=test::native_rdd::make<e::CoalesceExec>(requested,scan);
            auto actual=test::native_rdd::cast<NativeCoalescedPlanningRDD>(backend->coalesce(node,parent));
            check(actual && actual->parent()==parent && !actual->partitioner(),"Coalesce lost actual parent or invented a partitioner");
            actual->validate();const auto parts=actual->partitions();const auto deps=actual->dependencies();
            const auto count=std::min<int32_t>(requested,10);
            check(source_parts && source_parts->size()==10 && parts && parts->size()==size_t(count) && deps && deps->size()==1,"Coalesce changed actual K=min(request,N)");
            const auto dependency=std::dynamic_pointer_cast<rdd::NarrowDependency<d::DataChunk>>(deps->front());
            check(dependency && dependency->rdd()==parent->core() && !std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()) &&
                !std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(deps->front()),"Coalesce needs its actual many-parent narrow dependency");
            for(int32_t group=0;group<count;++group) {
                const auto part=std::dynamic_pointer_cast<const NativeCoalescedRDDPartition>(parts->at(size_t(group)));
                std::vector<int32_t> expected;
                for(int32_t index=(group*10)/count;index<((group+1)*10)/count;++index)expected.push_back(index);
                check(part && part->index()==group && part->parent_indices()==expected && dependency->get_parents(group)==expected,
                    "Coalesce differs from fixed Spark no-locality contiguous grouping");
                check(part->parent_partitions().size()==expected.size(),"Coalesce group lost actual parent partition objects");
                for(size_t i=0;i<expected.size();++i)check(part->parent_partitions().at(i)==source_parts->at(size_t(expected[i])),
                    "Coalesce parent pointer is not the actual source partition");
                check(actual->preferred_locations(*part).empty(),"Coalesce invented preferred locations");
            }
            check(actual->region()->output_ordering().empty(),"Coalesce inherited an unsupported partition-local order");
            if(requested==1)check(bool(test::native_rdd::cast<c::SinglePartition>(actual->region()->output_partitioning())),
                "Coalesce request-one lost its actual SinglePartition guarantee");
            else check(actual->region()->output_partitioning()->num_partitions()==requested,
                "Coalesce rewrote PP requested count to actual parent count");
            auto compiled=compile_native_coalesced_region(*actual);
            check(compiled.output_layout && compiled.output_layout->owner()==actual && compiled.source_port==1 &&
                compiled.computation->fragment().sources.size()==1 && compiled.computation->fragment().sources.at(0).schema==scalar_storage_schema(table.schema) &&
                compiled.output_layout->business_attributes().size()==scan->output().size(),
                "Coalesce compilation lost actual owner/raw source/native output layout");
            compiled.output_layout->validate(*actual,compiled.computation->fragment().output_schema);
            auto other=test::native_rdd::cast<NativeCoalescedPlanningRDD>(backend->coalesce(node,parent));
            rejects([&]{compiled.output_layout->validate(*other,compiled.computation->fragment().output_schema);},"actual RDD owner");
            const auto before_export=services->compilations;
            auto core=test::native_rdd::export_core<NativeCoalescedRDD>(actual);
            check(services->compilations==before_export,"Coalesce refusal-domain export compiled a new execution domain");
            native_actions.push_back([core,count,source_parts,services] {
                const auto compiled_count=services->compilations;
                auto parts=core->partitions();
                check(parts && parts->size()==size_t(count),"exported Coalesce lost its partition domain");
                auto context=std::make_shared<Context>(0,count);
                rejects([&]{core->compute(*parts->at(0),*context);},"separate RDD/Task partition binding");
                auto wrong_context=std::make_shared<Context>(1,count);
                rejects([&]{core->compute(*parts->at(0),*wrong_context);},"actual TaskContext");
                NativeCoalescedRDDPartition foreign(0,std::vector<std::shared_ptr<const rdd::Partition>>{source_parts->at(0)});
                rejects([&]{core->compute(foreign,*context);},"foreign partition owner");
                check(services->compilations==compiled_count,"Coalesce Task invoked planning compilation");
            });
            NativeRDDRegionSelection selection;selection.root=actual;
            for(const auto &input:actual->task_inputs())selection.inputs.push_back({input.boundary,input.owner,{}});
            rejects([&]{compile_native_rdd_region(selection);},"actual grouped-source scope");
            auto invalid=prepare_native_rdd_output_schema(*actual);invalid.at(0).type={StorageTypeId::Boolean};
            rejects([&]{compile_native_coalesced_region(*actual,invalid);},"storage output type/nullability");
        }
        auto executed=test::native_rdd::make<e::CoalesceExec>(3,scan);executed->bind_rdd_backend(backend);
        auto actual=test::native_rdd::cast<NativeCoalescedPlanningRDD>(executed->execute());
        check(actual && actual->get_num_partitions()==3,"actual CoalesceExec doExecute did not delegate typed backend");
        rejects([&]{backend->coalesce(test::native_rdd::make<e::CoalesceExec>(0,scan),parent);},"positive requested");
        auto foreign=test::native_rdd::backend(Services::create(host));
        rejects([&]{foreign->coalesce(test::native_rdd::make<e::CoalesceExec>(3,scan),parent);},"another query");
        auto bad_policy=test::native_rdd::make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(services)),test::native_rdd::make<DuplicatePolicy>());
        rejects([&]{bad_policy->coalesce(test::native_rdd::make<e::CoalesceExec>(3,scan),parent);},"foreign or repeated parent");
        const auto output=parent->region()->output();
        auto project=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            test::native_rdd::make<c::Alias>(output.at(1),"duplicate"),test::native_rdd::make<c::Alias>(output.at(0),"duplicate")},parent->region());
        auto projected=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->project(project,parent));
        auto filter=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(project->output().at(0)),project);
        auto filtered=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->filter(filter,projected));
        auto coalesced=test::native_rdd::cast<NativeCoalescedPlanningRDD>(backend->coalesce(test::native_rdd::make<e::CoalesceExec>(2,filter),filtered));
        auto compiled=compile_native_rdd_region(*coalesced);
        check(compiled.output_layout->owner()==coalesced && compiled.output_layout->business_attributes().at(0)->expr_id()==filter->output().at(0)->expr_id(),
            "actual deterministic P/F Coalesce lost reordered/refined attribute identities");
        // Upper operators are genuine consumers of the CoalescedRDD domain.
        // Keep both lower and upper P/F in the native tree without an intermediate
        // producer, while certifying the final actual RDD's output layout.
        check(native_coalesced_input(*coalesced)==coalesced && !native_coalesced_input(*parent),
            "grouped-source qualification confused an unrelated actual source");
        const auto grouped_output=coalesced->region()->output();
        auto upper_project=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            test::native_rdd::make<c::Alias>(test::native_rdd::make<c::IsNull>(grouped_output.at(1)),"missing"),
            test::native_rdd::make<c::Alias>(grouped_output.at(1),"duplicate"),
            test::native_rdd::make<c::Alias>(grouped_output.at(1),"duplicate")},coalesced->region());
        auto upper=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(upper_project,coalesced));
        auto upper_filter=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(upper_project->output().at(1)),upper_project);
        auto upper_filtered=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(upper_filter,upper));
        const auto upper_output=upper_filter->output();
        auto reordered=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{upper_output.at(2),upper_output.at(0),upper_output.at(1)},upper_filter);
        auto final=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(reordered,upper_filtered));
        check(final && native_coalesced_input(*final)==coalesced &&
            *final->partitions()==*coalesced->partitions() && final->get_num_partitions()==2,
            "upper Coalesce P/F changed its actual grouped partition domain");
        const auto deps=final->dependencies();
        const auto dependency=deps && deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
        check(dependency && dependency->rdd()==upper_filtered->core() && dependency->get_parents(1)==std::vector<int32_t>{1},
            "upper Coalesce P/F lost its real one-to-one parent");
        auto upper_compiled=compile_native_rdd_region(*final);
        check(upper_compiled.output_layout->owner()==final && upper_compiled.output_layout->business_attributes().size()==3 &&
            upper_compiled.output_layout->business_attributes().at(0)->fast_equals(*reordered->output().at(0)) &&
            upper_compiled.output_layout->business_attributes().at(1)->data_type().EqualsIncludingCollation(d::LogicalType::BOOLEAN) &&
            !upper_compiled.output_layout->business_attributes().at(2)->nullable(),
            "upper Coalesce native layout lost actual reorder/computation/nullable refinement");
        Compile restored;auto plan=restore_native_task_plan(restored.connection(),upper_compiled.computation->fragment());
        size_t scans=0,projects=0,filters=0;
        const auto visit=[&](const auto &self,const d::LogicalOperator &node)->void {
            scans+=node.type==d::LogicalOperatorType::LOGICAL_GET;
            projects+=node.type==d::LogicalOperatorType::LOGICAL_PROJECTION;
            filters+=node.type==d::LogicalOperatorType::LOGICAL_FILTER;
            for(const auto &child:node.children)self(self,*child);
        };
        visit(visit,*plan.root);
        check(scans==1 && projects>=3 && filters>=2,
            "upper Coalesce compilation lost an actual P/F side or recompiled its source");
        rejects([&]{upper_compiled.output_layout->validate(*coalesced,upper_compiled.computation->fragment().output_schema);},"actual RDD owner");
        NativeRDDRegionSelection upper_selection;upper_selection.root=final;
        for(const auto &input:final->task_inputs())upper_selection.inputs.push_back({input.boundary,input.owner,{}});
        rejects([&]{compile_native_rdd_region(upper_selection);},"actual grouped-source scope");
        auto final_core=test::native_rdd::export_core<NativeNarrowRDD>(final);
        native_actions.push_back([final_core] {
            auto final_context=std::make_shared<Context>(0,2);
            const auto parts=final_core->partitions();
            check(parts && parts->size()==2,"exported upper Coalesce lost its partition domain");
            rejects([&]{final_core->compute(*parts->at(0),*final_context);},"separate RDD/Task partition binding");
    });
    auto upper_random=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
        test::native_rdd::make<c::Alias>(c::Rand::from_seed(19),"random")},coalesced->region());
    rejects([&]{backend->project(upper_random,coalesced);},"deterministic Project/Filter consumers");
    auto upper_limit=test::native_rdd::make<e::LocalLimitExec>(1,final->region());
    auto grouped_limit=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(upper_limit,final));
    check(grouped_limit && grouped_limit->parent()==final && !native_coalesced_input(*grouped_limit),
        "upper Limit was moved through its actual Coalesce group");
    auto foreign_upper=test::native_rdd::backend(Services::create(host));
    rejects([&]{foreign_upper->project(upper_project,coalesced);},"same-query parent");
    auto empty=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{},scan);
    auto zero=test::native_rdd::cast<NativeCoalescedPlanningRDD>(backend->coalesce(
        test::native_rdd::make<e::CoalesceExec>(2,empty),backend->project(empty,parent)));
    check(zero && compile_native_coalesced_region(*zero).output_layout->row_carrier_ordinal()==0,
        "zero-column Coalesce lost actual source cardinality");
    auto random=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
        test::native_rdd::make<c::Alias>(c::Rand::from_seed(9),"random"),output.at(1)},scan);
    auto random_grouped=test::native_rdd::cast<NativeCoalescedPlanningRDD>(backend->coalesce(
        test::native_rdd::make<e::CoalesceExec>(2,random),backend->project(random,parent)));
    check(random_grouped && !native_coalesced_source_input(*random_grouped) &&
        compile_native_coalesced_output(*random_grouped).ports.size()==1,
        "Coalesce moved nondeterministic parent computation across original partition scopes");
    auto limit=test::native_rdd::make<e::LocalLimitExec>(2,scan);
    auto limited=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->limit(limit,parent));
    auto limited_grouped=test::native_rdd::cast<NativeCoalescedPlanningRDD>(backend->coalesce(
        test::native_rdd::make<e::CoalesceExec>(2,limit),limited));
    check(limited_grouped && !native_coalesced_source_input(*limited_grouped) &&
        limited_grouped->get_num_partitions()==2 && compile_native_coalesced_output(*limited_grouped).ports.size()==1,
        "Coalesce lost partition-local Limit parent boundary");
    limited_grouped->validate();
    check(splits.value()==1,"Coalesce compilation unexpectedly rediscovered actual Source partition domain");
    });
    heap.collect();heap.close();
    for(auto &action:native_actions)action();
}
}

TEST(NativeCoalescedRdd, CoalescedReadFromFixedParquetPartitions) {
    auto binding=util::ThreadContext::bind_root();
    Directory directory;
    DuckDBExecutor writer((directory.path/"writer").string());
    std::vector<fs::path> files;
    for(int i=0;i<10;++i) {
            files.push_back(directory.path/("part-"+std::to_string(i)+".parquet"));
    writer.query("COPY (SELECT "+std::to_string(i)+"::BIGINT k,42::BIGINT v) TO "+sql_string(files.back().string())+" (FORMAT PARQUET)");
    }
        exercise(discover_parquet_table(files));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
