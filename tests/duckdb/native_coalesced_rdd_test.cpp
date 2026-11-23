#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/random_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/rdd/native_spark_context.hpp"
#include "cspark/rdd/dependency.hpp"
#include "cspark/rdd/task_context.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/table/parquet.hpp"
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <unistd.h>
namespace {
using namespace cspark;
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
    fs::path path;bool success=false;
    Directory(){auto name=(fs::temp_directory_path()/"cspark-native-coalesce-XXXXXX").string();
        if(!mkdtemp(name.data()))throw std::runtime_error("Coalesce fixture directory");path=name;}
    ~Directory(){if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Coalesce fixture retained: "<<path<<'\n';}
};
class Compile final : public NativeRDDCompileSession {
public:
    Compile():database_(nullptr),connection_(database_){}
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_;d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    explicit Services(std::shared_ptr<SparkContext> context):context_(std::move(context)){}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations;return std::make_unique<Compile>();
    }
    mutable int compilations=0;
private:const std::shared_ptr<SparkContext> context_;
};
class Context final : public TaskContextImpl {
public:
    Context(int32_t partition,int32_t count):TaskContextImpl(1,0,partition,700+partition,0,count,{},
        std::make_shared<LocalProperties>(),{},{},1){}
};
std::shared_ptr<e::datasources::v2::BatchScanExec> physical_scan(const TableDefinition &fixed,
        const std::string &name,const std::shared_ptr<std::atomic<int>> &splits) {
    BoundRelation relation{9,name,"source",fixed};
    relation.definition.files.clear();relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear();relation.definition.file_row_groups.clear();
    auto table=std::make_shared<NativeQueryTable>(relation,make_native_fixed_read_builder({{name,fixed}},
        [splits](physical::SourcePartitionDomain domain){++*splits;return physical::fixed_source_domain_partitions(domain);}));
    auto logical=c::DataSourceV2Relation::create(table);
    auto optimized=e::datasources::v2::V2ScanRelationPushDown().apply(logical);
    auto scan=std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(optimized);
    check(bool(scan),"Coalesce fixture requires actual V2 ScanRelation");
    return std::make_shared<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}
class DuplicatePolicy final : public NativePartitionCoalescer {
public:
    Groups coalesce(int32_t requested,const rdd::RDDNode::Partitions &parts) const override {
        auto groups=NativeContiguousPartitionCoalescer().coalesce(requested,parts);
        groups.back().back()=groups.front().front();return groups;
    }
};
void exercise(const TableDefinition &table) {
    auto host=std::make_shared<NativeSparkContext>([]{return util::CallSite{"Coalesce fixture","actual many-parent narrow dependency"};},
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(host);auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    auto splits=std::make_shared<std::atomic<int>>(0);auto scan=physical_scan(table,"source",splits);
    auto parent=std::dynamic_pointer_cast<NativeBatchRDD>(backend->data_source(scan));
    check(parent && parent->get_num_partitions()==10,"Coalesce fixture must expose 10 actual source partitions");
    const auto source_parts=parent->partitions();
    for(int32_t requested:{1,2,3,10,20}) {
        auto node=std::make_shared<e::CoalesceExec>(requested,scan);
        auto actual=std::dynamic_pointer_cast<NativeCoalescedRDD>(backend->coalesce(node,parent));
        check(actual && actual->parent()==parent && !actual->partitioner(),"Coalesce lost actual parent or invented a partitioner");
        actual->validate();const auto parts=actual->partitions();const auto deps=actual->dependencies();
        const auto count=std::min<int32_t>(requested,10);
        check(parts->size()==size_t(count) && deps->size()==1,"Coalesce changed actual K=min(request,N)");
        const auto dependency=std::dynamic_pointer_cast<rdd::NarrowDependency<d::DataChunk>>(deps->front());
        check(dependency && dependency->rdd()==parent && !std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()) &&
            !std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(deps->front()),"Coalesce needs its actual many-parent narrow dependency");
        for(int32_t group=0;group<count;++group) {
            const auto part=std::dynamic_pointer_cast<const NativeCoalescedRDDPartition>(parts->at(size_t(group)));
            std::vector<int32_t> expected;
            for(int32_t index=(group*10)/count;index<((group+1)*10)/count;++index)expected.push_back(index);
            check(part && part->index()==group && part->parent_indices()==expected && dependency->get_parents(group)==expected,
                "Coalesce differs from fixed Spark no-locality contiguous grouping");
            check(part->parent_partitions().size()==expected.size(),"Coalesce group lost actual parent partition objects");
            for(size_t i=0;i<expected.size();++i)check(part->parent_partitions()[i]==source_parts->at(size_t(expected[i])),
                "Coalesce parent pointer is not the actual source partition");
            check(actual->preferred_locations(*part).empty(),"Coalesce invented preferred locations");
        }
        check(actual->region()->output_ordering().empty(),"Coalesce inherited an unsupported partition-local order");
        if(requested==1)check(bool(std::dynamic_pointer_cast<const c::SinglePartition>(actual->region()->output_partitioning())),
            "Coalesce request-one lost its actual SinglePartition guarantee");
        else check(actual->region()->output_partitioning()->num_partitions()==requested,
            "Coalesce rewrote PP requested count to actual parent count");
        auto compiled=compile_native_coalesced_region(*actual);
        check(compiled.output_layout && compiled.output_layout->owner()==actual && compiled.source_port==1 &&
            compiled.computation->fragment().sources.size()==1 && compiled.computation->fragment().sources[0].schema==table.schema &&
            compiled.output_layout->business_attributes().size()==scan->output().size(),
            "Coalesce compilation lost actual owner/raw source/native output layout");
        compiled.output_layout->validate(*actual,compiled.computation->fragment().output_schema);
        auto other=std::dynamic_pointer_cast<NativeCoalescedRDD>(backend->coalesce(node,parent));
        rejects([&]{compiled.output_layout->validate(*other,compiled.computation->fragment().output_schema);},"actual RDD owner");
        auto context=std::make_shared<Context>(0,count);
        rejects([&]{actual->compute(*parts->front(),*context);},"separate RDD/Task partition binding");
        auto wrong_context=std::make_shared<Context>(1,count);
        rejects([&]{actual->compute(*parts->front(),*wrong_context);},"actual TaskContext");
        NativeCoalescedRDDPartition foreign(0,std::vector<std::shared_ptr<const rdd::Partition>>{source_parts->front()});
        rejects([&]{actual->compute(foreign,*context);},"foreign partition owner");
        NativeRDDRegionSelection selection;selection.root=actual;
        for(const auto &input:actual->task_inputs())selection.inputs.push_back({input.boundary,input.owner,{}});
        rejects([&]{compile_native_rdd_region(selection);},"actual grouped-source scope");
        auto invalid=native_rdd_task_output_schema(*actual);invalid[0].type={TypeKind::Boolean};
        rejects([&]{compile_native_coalesced_region(*actual,invalid);},"storage output type/nullability");
    }
    auto executed=std::make_shared<e::CoalesceExec>(3,scan);executed->bind_rdd_backend(backend);
    auto actual=std::dynamic_pointer_cast<NativeCoalescedRDD>(executed->execute());
    check(actual && actual->get_num_partitions()==3,"actual CoalesceExec doExecute did not delegate typed backend");
    rejects([&]{backend->coalesce(std::make_shared<e::CoalesceExec>(0,scan),parent);},"positive requested");
    auto foreign=std::make_shared<NativeSparkPlanRDDBackend>(std::make_shared<Services>(host));
    rejects([&]{foreign->coalesce(std::make_shared<e::CoalesceExec>(3,scan),parent);},"another query");
    auto bad_policy=std::make_shared<NativeSparkPlanRDDBackend>(services,std::make_shared<DuplicatePolicy>());
    rejects([&]{bad_policy->coalesce(std::make_shared<e::CoalesceExec>(3,scan),parent);},"foreign or repeated parent");
    const auto output=parent->region()->output();
    auto project=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(output[1],"duplicate"),std::make_shared<c::Alias>(output[0],"duplicate")},parent->region());
    auto projected=std::dynamic_pointer_cast<NativeBatchRDD>(backend->project(project,parent));
    auto filter=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(project->output()[0]),project);
    auto filtered=std::dynamic_pointer_cast<NativeBatchRDD>(backend->filter(filter,projected));
    auto coalesced=std::dynamic_pointer_cast<NativeCoalescedRDD>(backend->coalesce(std::make_shared<e::CoalesceExec>(2,filter),filtered));
    auto compiled=compile_native_rdd_region(*coalesced);
    check(compiled.output_layout->owner()==coalesced && compiled.output_layout->business_attributes()[0]->expr_id()==filter->output()[0]->expr_id(),
        "actual deterministic P/F Coalesce lost reordered/refined attribute identities");
    // Upper operators are genuine consumers of the CoalescedRDD domain.
    // Keep both lower and upper P/F in the native tree without an intermediate
    // producer, while certifying the final actual RDD's output layout.
    check(native_coalesced_input(*coalesced)==coalesced.get() && !native_coalesced_input(*parent),
        "grouped-source qualification confused an unrelated actual source");
    const auto grouped_output=coalesced->region()->output();
    auto upper_project=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(std::make_shared<c::IsNull>(grouped_output[1]),"missing"),
        std::make_shared<c::Alias>(grouped_output[1],"duplicate"),
        std::make_shared<c::Alias>(grouped_output[1],"duplicate")},coalesced->region());
    auto upper=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->project(upper_project,coalesced));
    auto upper_filter=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(upper_project->output()[1]),upper_project);
    auto upper_filtered=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->filter(upper_filter,upper));
    const auto upper_output=upper_filter->output();
    auto reordered=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{upper_output[2],upper_output[0],upper_output[1]},upper_filter);
    auto final=std::dynamic_pointer_cast<NativeNarrowRDD>(backend->project(reordered,upper_filtered));
    check(final && native_coalesced_input(*final)==coalesced.get() &&
        *final->partitions()==*coalesced->partitions() && final->get_num_partitions()==2,
        "upper Coalesce P/F changed its actual grouped partition domain");
    const auto deps=final->dependencies();
    const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
    check(dependency && dependency->rdd()==upper_filtered && dependency->get_parents(1)==std::vector<int32_t>{1},
        "upper Coalesce P/F lost its real one-to-one parent");
    auto upper_compiled=compile_native_rdd_region(*final);
    check(upper_compiled.output_layout->owner()==final && upper_compiled.output_layout->business_attributes().size()==3 &&
        upper_compiled.output_layout->business_attributes()[0]->fast_equals(*reordered->output()[0]) &&
        upper_compiled.output_layout->business_attributes()[1]->data_type().EqualsIncludingCollation(d::LogicalType::BOOLEAN) &&
        !upper_compiled.output_layout->business_attributes()[2]->nullable(),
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
    auto final_context=std::make_shared<Context>(0,2);
    rejects([&]{final->compute(*final->partitions()->front(),*final_context);},"separate RDD/Task partition binding");
    auto upper_random=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(c::Rand::from_seed(19),"random")},coalesced->region());
    rejects([&]{backend->project(upper_random,coalesced);},"deterministic Project/Filter consumers");
    auto upper_limit=std::make_shared<e::LocalLimitExec>(1,final->region());
    rejects([&]{backend->limit(upper_limit,final);},"Project/Filter consumers");
    auto foreign_upper=std::make_shared<NativeSparkPlanRDDBackend>(std::make_shared<Services>(host));
    rejects([&]{foreign_upper->project(upper_project,coalesced);},"same-query parent");
    auto empty=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{},scan);
    rejects([&]{backend->coalesce(std::make_shared<e::CoalesceExec>(2,empty),backend->project(empty,parent));},"nonzero-output");
    auto random=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(c::Rand::from_seed(9),"random"),output[1]},scan);
    rejects([&]{backend->coalesce(std::make_shared<e::CoalesceExec>(2,random),backend->project(random,parent));},"deterministic");
    auto limit=std::make_shared<e::LocalLimitExec>(2,scan);
    rejects([&]{backend->coalesce(std::make_shared<e::CoalesceExec>(2,limit),backend->limit(limit,parent));},"Project/Filter");
    check(*splits==1,"Coalesce compilation unexpectedly rediscovered actual Source partition domain");
}
}
int main() { try {
    auto binding=util::ThreadContext::bind_root();Directory directory;
    DuckDBExecutor writer((directory.path/"writer").string());std::vector<fs::path> files;
    for(int i=0;i<10;++i) {
        files.push_back(directory.path/("part-"+std::to_string(i)+".parquet"));
        writer.query("COPY (SELECT "+std::to_string(i)+"::BIGINT k,42::BIGINT v) TO "+sql_string(files.back().string())+" (FORMAT PARQUET)");
    }
    exercise(discover_parquet_table(files));directory.success=true;
    std::cout<<"Actual CoalescedRDD no-locality grouping/native output contracts passed\n";
} catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; } }
