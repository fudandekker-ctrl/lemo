#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/native_planning/task.hpp"
#include "cspark/executor/native_plan.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/rdd/native_spark_context.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/table/parquet.hpp"
#include <atomic>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <filesystem>
#include <iostream>
#include <unistd.h>
namespace {
using namespace cspark;namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace fs=std::filesystem;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("missing Limit refusal: "+text);}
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
    explicit Services(std::shared_ptr<SparkContext> context) : context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations; return std::make_unique<Compile>(nocase);
    }
    mutable int compilations = 0;
    bool nocase=false;
private: const std::shared_ptr<SparkContext> context_;
};
std::shared_ptr<e::datasources::v2::BatchScanExec> physical_scan(const TableDefinition &fixed,
        const std::shared_ptr<std::atomic<int>> &splits) {
    BoundRelation relation{9,"orders","o",fixed};
    relation.definition.files.clear(); relation.definition.object_uris.clear();
    relation.definition.file_statistics.clear(); relation.definition.file_row_groups.clear();
    auto table = std::make_shared<NativeQueryTable>(relation,make_native_fixed_read_builder({{"orders",fixed}},
        [splits](physical::SourcePartitionDomain domain) {
            ++*splits; return physical::fixed_source_domain_partitions(domain);
        }));
    auto logical = c::DataSourceV2Relation::create(table);
    auto optimized = e::datasources::v2::V2ScanRelationPushDown().apply(logical);
    auto scan = std::dynamic_pointer_cast<const c::DataSourceV2ScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return std::make_shared<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}

void exercise(const TableDefinition &fixed,const fs::path &) {
    auto host=std::make_shared<NativeSparkContext>([]{return util::CallSite{"TakeOrdered fixture","actual original internal RDD phases"};},
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(host);auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    auto splits=std::make_shared<std::atomic<int>>(0);auto scan=physical_scan(fixed,splits);scan->bind_rdd_backend(backend);
    const auto columns=scan->output();
    auto first=std::make_shared<c::SortOrder>(columns[0],c::SortDirection::descending());
    auto second=std::make_shared<c::SortOrder>(columns[1],c::SortDirection::ascending());
    // Drop the primary sort key and alias the other payload. Candidate must keep
    // BOTH original columns: using final PP.output here would lose the key.
    auto alias=std::make_shared<c::Alias>(columns[1],"chosen");
    auto node=std::make_shared<e::TakeOrderedAndProjectExec>(5,c::SortOrder::Ordering{first,second},
        e::TakeOrderedAndProjectExec::NamedList{alias},scan,2);node->bind_rdd_backend(backend);
    auto final=std::dynamic_pointer_cast<NativeTakeOrderedRDD>(node->execute());
    check(bool(final),"TakeOrdered doExecute did not retain its actual RDD");
    auto shuffle=std::dynamic_pointer_cast<NativeShuffledRDD>(final->parent());
    check(bool(shuffle),"multi TakeOrdered omitted original Single Shuffle");
    auto candidate=std::dynamic_pointer_cast<NativeTakeOrderedRDD>(shuffle->parent());
    check(bool(candidate),"multi TakeOrdered omitted actual Candidate");
    auto source=std::dynamic_pointer_cast<NativeDataSourceRDD>(candidate->parent());
    check(source && *splits==1,"TakeOrdered changed fixed source partition discovery");
    check(candidate->region()->fast_equals(*node) && shuffle->region()->fast_equals(*node) && final->region()->fast_equals(*node),
        "TakeOrdered forged candidate/Exchange/project physical nodes");
    check(candidate->phase_binding()->scope()==NativeTakeOrderedScope::Candidate &&
        candidate->phase_binding()->count()==std::optional<uint64_t>{5} && candidate->phase_binding()->skip()==0 &&
        final->phase_binding()->count()==std::optional<uint64_t>{3} && final->phase_binding()->skip()==2,
        "TakeOrdered candidate/final bounds normalized incorrectly");
    check(candidate->phase_binding()->input_ordinals()==std::vector<uint32_t>{0,1},"TakeOrdered actual key slots changed");
    const auto candidate_layout=native_rdd_output_layout(*candidate),shuffle_layout=native_rdd_output_layout(*shuffle),
        final_layout=native_rdd_output_layout(*final);
    check(candidate_layout.business_attributes().size()==2 && shuffle_layout.business_attributes().size()==2 &&
        candidate_layout.business_attributes()[0]->fast_equals(*columns[0]) &&
        candidate_layout.business_attributes()[1]->fast_equals(*columns[1]) &&
        final_layout.business_attributes().size()==1 && final_layout.business_attributes()[0]->fast_equals(*alias->to_attribute()),
        "TakeOrdered actual-phase output layout lost full Candidate payload/final project");
    check(candidate->phase_binding()->input_layout()->owner()==source && final->phase_binding()->input_layout()->owner()==shuffle &&
        final->phase_binding()->input_layout()->business_attributes().size()==2,
        "TakeOrdered input layout lost its actual producer");
    check(*candidate->partitions()==*source->partitions() && final->get_num_partitions()==1 &&
        shuffle->take_ordered_origin()->fast_equals(*node) && !shuffle->collect_origin() &&
        dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()) &&
        shuffle->dependency()->rdd()==candidate,"TakeOrdered actual dependency/partition domain differs");
    shuffle->handle()->validate(shuffle->dependency());
    auto local=compile_native_rdd_region(*candidate),merged=compile_native_rdd_region(*final),read=compile_native_rdd_region(*shuffle);
    const auto &local_top=local.computation->fragment().topn;const auto &final_top=merged.computation->fragment().topn;
    check(local_top && local_top->role==NativeTopNRole::Local && local_top->limit==5 && local_top->offset==0 &&
        local.output_layout->business_attributes().size()==2 && local.computation->fragment().partitioning.scope==NativePartitionScope::RowLocal,
        "TakeOrdered Candidate omitted native complete-payload TopN");
    check(final_top && final_top->role==NativeTopNRole::Global && final_top->limit==3 && final_top->offset==2 &&
        merged.output_layout->business_attributes().size()==1 && merged.computation->fragment().partitioning.scope==NativePartitionScope::Single &&
        read.output_layout->business_attributes().size()==2,"TakeOrdered Final/read native scopes differ");
    Compile compile;auto restored_local=restore_native_task_plan(compile.connection(),local.computation->fragment());
    check(restored_local.root->type==d::LogicalOperatorType::LOGICAL_TOP_N && restored_local.root->types.size()==2,
        "TakeOrdered Candidate evaluated final projection");
    auto restored_final=restore_native_task_plan(compile.connection(),merged.computation->fragment());
    check(restored_final.root->type==d::LogicalOperatorType::LOGICAL_PROJECTION && restored_final.root->types.size()==1 &&
        restored_final.root->children[0]->type==d::LogicalOperatorType::LOGICAL_TOP_N,
        "TakeOrdered projection must be above final TopN/drop");
    auto foreign=std::dynamic_pointer_cast<NativeDataSourceRDD>(backend->data_source(scan));
    rejects([&]{candidate_layout.validate(*foreign,candidate_layout.storage_schema());},"actual RDD owner");
    rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0],foreign,{},
        NativeRDDRegionInputRole::SourceComputationOutput}}});},"exact actual phase input owner");
    rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0],source,{}}}});},"computed output input role");
    rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0]->clone(),source,{},
        NativeRDDRegionInputRole::SourceComputationOutput}}});},"exact actual phase input owner");
    auto one=discover_parquet_table({fixed.files.front()});auto single_scan=physical_scan(one,splits);
    auto single_source=std::dynamic_pointer_cast<NativeDataSourceRDD>(backend->data_source(single_scan));
    auto single_key=std::make_shared<c::SortOrder>(single_scan->output()[0],c::SortDirection::ascending());
    // Reorder without aliases in the single-domain path as a separate shape.
    auto single_node=std::make_shared<e::TakeOrderedAndProjectExec>(6,c::SortOrder::Ordering{single_key},
        e::TakeOrderedAndProjectExec::NamedList{single_scan->output()[1],single_scan->output()[0]},single_scan,1);
    auto single=std::dynamic_pointer_cast<NativeTakeOrderedRDD>(backend->take_ordered(single_node,single_source));
    check(single->parent()==single_source && single->phase_binding()->scope()==NativeTakeOrderedScope::Final &&
        compile_native_rdd_region(*single).computation,"single-domain TakeOrdered inserted Candidate/Shuffle");
    for(const auto bounds:std::vector<std::pair<int32_t,int32_t>>{{0,0},{2,2},{2,3},{3,-1}})
        rejects([&]{backend->take_ordered(std::make_shared<e::TakeOrderedAndProjectExec>(bounds.first,
            c::SortOrder::Ordering{first},e::TakeOrderedAndProjectExec::NamedList{columns[1]},scan,bounds.second),source);},"bounds");
    auto collect=std::dynamic_pointer_cast<NativeCollectLimitRDD>(backend->collect_limit(std::make_shared<e::CollectLimitExec>(4,scan),source));
    rejects([&]{backend->take_ordered(std::make_shared<e::TakeOrderedAndProjectExec>(3,c::SortOrder::Ordering{first},
        e::TakeOrderedAndProjectExec::NamedList{columns[1]},collect->region()),collect);},"fixed-source unary chain");
    // Old ordinary/Collect output contracts still equal their actual PP output.
    check(native_rdd_output_layout(*source).business_attributes().size()==source->region()->output().size() &&
        native_rdd_output_layout(*collect).business_attributes().size()==collect->region()->output().size(),
        "TakeOrdered weakened ordinary output contracts");
}
}
int main(){try{
    auto root=util::ThreadContext::bind_root();std::string pattern=(fs::temp_directory_path()/"cspark-take-ordered-XXXXXX").string();
    if(!mkdtemp(pattern.data()))throw std::runtime_error("TakeOrdered fixture directory");const fs::path directory=pattern;
    DuckDBExecutor writer((directory/"writer").string());auto first=directory/"a.parquet",second=directory/"b.parquet";
    writer.query("COPY (SELECT i::BIGINT k,i::BIGINT v FROM range(17)t(i)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT i::BIGINT k,NULL::BIGINT v FROM range(4)t(i)) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    exercise(discover_parquet_table({first,second}),directory);std::error_code error;fs::remove_all(directory,error);
    std::cout<<"Native TakeOrdered internal RDD phase contracts passed\n";
}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
