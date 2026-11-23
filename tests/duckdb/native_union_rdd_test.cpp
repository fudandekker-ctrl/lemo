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
    throw std::runtime_error("missing Union refusal: "+message);
}
struct Directory {
    fs::path path;bool success=false;
    Directory(){auto name=(fs::temp_directory_path()/"cspark-native-union-XXXXXX").string();
        if(!mkdtemp(name.data()))throw std::runtime_error("Union fixture directory");path=name;}
    ~Directory(){if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Union fixture retained: "<<path<<'\n';}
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
    check(bool(scan),"Union fixture requires actual V2 ScanRelation");
    return std::make_shared<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}
bool no_union(const d::LogicalOperator &op) {
    if(op.type==d::LogicalOperatorType::LOGICAL_UNION)return false;
    for(const auto &child:op.children)if(!no_union(*child))return false;
    return true;
}
// Test-only counterpart of fragment.cpp's private source_key traversal. This
// pure BigInt fixture permits only positional projections and one source Get;
// resolve actual native bindings, never Catalyst ExprId or display names.
uint32_t input_ordinal(d::LogicalOperator &op,d::ColumnBinding binding) {
    const auto bindings=op.GetColumnBindings();
    const auto found=std::find(bindings.begin(),bindings.end(),binding);
    check(found!=bindings.end(),"Union native output binding has no actual operator slot");
    const auto position=size_t(found-bindings.begin());
    if(op.type==d::LogicalOperatorType::LOGICAL_PROJECTION) {
        check(op.children.size()==1 && position<op.expressions.size(),"Union native projection shape changed");
        const auto *reference=dynamic_cast<const d::BoundColumnRefExpression *>(op.expressions[position].get());
        check(reference && reference->Depth()==0,"Union positional projection is not its actual direct input");
        return input_ordinal(*op.children[0],reference->Binding());
    }
    check(op.type==d::LogicalOperatorType::LOGICAL_GET && op.children.empty(),
        "Union identity compilation introduced a nonprojection computation");
    const auto &get=op.Cast<d::LogicalGet>();
    const auto scan=get.projection_ids.empty()?position:get.projection_ids.at(position).GetIndex();
    const auto &column=get.GetColumnIds().at(scan);
    check(column.HasPrimaryIndex() && !column.IsVirtualColumn() && !column.HasChildren() &&
        column.GetPrimaryIndex()<get.returned_types.size(),"Union native source has no direct positional column");
    return uint32_t(column.GetPrimaryIndex());
}
std::vector<uint32_t> input_ordinals(const NativeRDDCompiledRegion &compiled) {
    check(compiled.computation->fragment().sources.size()==1,"Union phase requires one actual input source");
    // Each restoration owns its immutable port-to-source registration.
    Compile restore;auto plan=restore_native_task_plan(restore.connection(),compiled.computation->fragment());
    std::vector<uint32_t> result;
    for(const auto &binding:plan.root->GetColumnBindings())result.push_back(input_ordinal(*plan.root,binding));
    return result;
}
void exercise(const TableDefinition &multiple,TableDefinition single) {
    auto host=std::make_shared<NativeSparkContext>([]{return util::CallSite{"Union fixture","actual ordinary UnionRDD ranges"};},
        NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
    auto services=std::make_shared<Services>(host);auto backend=std::make_shared<NativeSparkPlanRDDBackend>(services);
    // Actual input data contains no NULL; only the first logical source declares
    // NOT NULL. Union must retain that source's ExprIds but widen its output.
    for(auto &column:single.schema)column.nullable=false;
    auto splits=std::make_shared<std::atomic<int>>(0);
    auto first=physical_scan(single,"first",splits),second=physical_scan(multiple,"second",splits);
    auto node=std::make_shared<e::UnionExec>(e::SparkPlan::Children{first,second,first});node->bind_rdd_backend(backend);
    auto actual=std::dynamic_pointer_cast<NativeUnionRDD>(node->execute());
    check(actual && actual->parents().size()==3 && actual->parents()[0]==actual->parents()[2] && *splits==2,
        "Union doExecute lost its repeated actual parent or rediscovered source partitions");
    actual->validate();
    check(!actual->partitioner() && actual->region()->output_ordering().empty() &&
        bool(std::dynamic_pointer_cast<const c::UnknownPartitioning>(actual->region()->output_partitioning())),
        "ordinary Union invented a partitioner or ordering");
    const auto first_output=actual->parents()[0]->region()->output(),output=actual->region()->output();
    check(output.size()==2 && !first_output[0]->nullable() && output[0]->nullable() && output[1]->nullable() &&
        output[0]->expr_id()==first_output[0]->expr_id() && output[1]->expr_id()==first_output[1]->expr_id(),
        "Union changed first-side ExprIds or failed actual nullable OR");
    const auto parts=actual->partitions();const auto deps=actual->dependencies();
    check(parts->size()==4 && deps->size()==3,"Union did not concatenate 1+2+1 actual partitions");
    const std::vector<size_t> owners{0,1,1,2};const std::vector<int32_t> local{0,0,1,0};
    for(size_t i=0;i<parts->size();++i) {
        const auto part=std::dynamic_pointer_cast<const NativeUnionRDDPartition>(parts->at(i));
        check(part && part->index()==int32_t(i) && part->parent_index()==owners[i] &&
            part->parent_partition()==actual->parents()[owners[i]]->partitions()->at(size_t(local[i])),
            "Union partition changed branch occurrence or actual parent partition");
        for(size_t side=0;side<deps->size();++side) {
            const auto dependency=std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(deps->at(side));
            check(dependency && dependency->rdd()==actual->parents()[side] &&
                dependency->get_parents(int32_t(i))==(side==owners[i]?std::vector<int32_t>{local[i]}:std::vector<int32_t>{}),
                "Union RangeDependency changed its per-occurrence parent mapping");
        }
        check(actual->preferred_locations(*part)==actual->parents()[owners[i]]->preferred_locations(*part->parent_partition()),
            "Union preferred locations differ from its actual parent partition");
    }
    const auto inputs=actual->task_inputs();
    check(inputs.size()==3 && inputs[0].owner==inputs[2].owner && inputs[0].boundary==actual->region()->children()[0] &&
        inputs[2].boundary==actual->region()->children()[2],"Union lost repeated physical input occurrences");
    const auto layout=native_rdd_output_layout(*actual);layout.validate(*actual,layout.storage_schema());
    const Schema storage{{101,"published_k",{TypeKind::BigInt},true},{109,"published_v",{TypeKind::BigInt},true}};
    for(size_t side=0;side<actual->parents().size();++side) {
        const auto compiled=compile_native_union_branch(*actual,side,storage);
        check(compiled.computation && compiled.output_layout && compiled.output_layout->owner()==actual &&
            compiled.computation->fragment().sources.size()==1 &&
            compiled.computation->fragment().sources[0].schema==native_rdd_task_output_schema(*actual->parents()[side]) &&
            compiled.computation->fragment().output_schema==storage && compiled.source_port==1 && compiled.ports.size()==1 &&
            compiled.ports[0].physical_port==side && compiled.ports[0].native_port==1,
            "Union branch did not preserve exact actual producer input and common output");
        // Each phase owns a different immutable port1 source identity/schema.
        Compile restore;auto plan=restore_native_task_plan(restore.connection(),compiled.computation->fragment());
        check(plan.root->types.size()==output.size() && no_union(*plan.root),
            "one Union branch recursively merged actual parent computations");
    }
    const auto concat=compile_native_union_concat(*actual,storage);
    check(concat.computation->fragment().sources.size()==1 &&
        concat.computation->fragment().sources[0].schema==layout.storage_schema() &&
        concat.computation->fragment().output_schema==storage && concat.ports.size()==1 &&
        concat.ports[0].physical_port==0 && concat.ports[0].native_port==1,
        "Union concatenation did not use its sealed normalized common input");
    Compile restore_concat;auto concat_plan=restore_native_task_plan(restore_concat.connection(),concat.computation->fragment());
    check(no_union(*concat_plan.root),"Union concatenation recomputed its branches");
    rejects([&]{compile_native_rdd_region(*actual);},"actual branch or concatenation scope");
    rejects([&]{compile_native_union_branch(*actual,3);},"branch occurrence");
    auto bad_schema=storage;bad_schema[0].type={TypeKind::Boolean};
    rejects([&]{compile_native_union_concat(*actual,bad_schema);},"storage output type/nullability");
    bad_schema=storage;bad_schema[0].nullable=false;
    rejects([&]{compile_native_union_branch(*actual,0,bad_schema);},"storage output type/nullability");
    auto other=std::dynamic_pointer_cast<NativeUnionRDD>(backend->union_all(node,
        {actual->parents()[0],actual->parents()[1],actual->parents()[2]}));
    rejects([&]{layout.validate(*other,layout.storage_schema());},"actual RDD owner/physical schema");
    auto foreign=std::make_shared<NativeSparkPlanRDDBackend>(std::make_shared<Services>(host));
    rejects([&]{foreign->union_all(node,{actual->parents()[0],actual->parents()[1],actual->parents()[2]});},"another query");
    rejects([&]{backend->union_all(node,{actual->parents()[1],actual->parents()[1],actual->parents()[2]});},"physical child occurrence");
    rejects([&]{backend->union_all(std::make_shared<e::UnionExec>(e::SparkPlan::Children{first}),{actual->parents()[0]});},"2..128");
    auto empty=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{},first);
    auto zero=backend->project(empty,actual->parents()[0]);
    rejects([&]{backend->union_all(std::make_shared<e::UnionExec>(e::SparkPlan::Children{empty,empty}),{zero,zero});},"nonzero business");
    const auto source_output=actual->parents()[0]->region()->output();
    auto random=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(c::Rand::from_seed(7),"random"),source_output[1]},actual->parents()[0]->region());
    auto nondeterministic=backend->project(random,actual->parents()[0]);
    rejects([&]{backend->union_all(std::make_shared<e::UnionExec>(e::SparkPlan::Children{random,random}),
        {nondeterministic,nondeterministic});},"deterministic Project/Filter");
    auto count=std::make_shared<e::CollectLimitExec>(2,actual->parents()[0]->region());
    auto collected=backend->collect_limit(count,actual->parents()[0]);
    rejects([&]{backend->union_all(std::make_shared<e::UnionExec>(e::SparkPlan::Children{count,count}),{collected,collected});},
        "fixed-source Project/Filter");
    auto projected_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(source_output[1],"duplicate"),std::make_shared<c::Alias>(source_output[0],"duplicate")},
        actual->parents()[0]->region());
    auto projected=backend->project(projected_node,actual->parents()[0]);
    const auto nullable_source=actual->parents()[1]->region()->output();
    auto filtered_node=std::make_shared<e::FilterExec>(std::make_shared<c::IsNull>(nullable_source[0]),
        actual->parents()[1]->region());
    auto filtered=backend->filter(filtered_node,actual->parents()[1]);
    auto pf_node=std::make_shared<e::UnionExec>(e::SparkPlan::Children{projected_node,filtered_node,projected_node});
    auto pf=std::dynamic_pointer_cast<NativeUnionRDD>(backend->union_all(pf_node,{projected,filtered,projected}));
    check(pf && pf->get_num_partitions()==4 && pf->region()->output()[0]->name()=="duplicate" &&
        pf->region()->output()[1]->name()=="duplicate" && pf->region()->output()[0]->expr_id()!=pf->region()->output()[1]->expr_id(),
        "actual Source/PF branches lost source partitions or same-label independent output identities");
    auto pf_branch=compile_native_union_branch(*pf,1);
    check(pf_branch.computation->fragment().sources[0].schema==native_rdd_task_output_schema(*pf->parents()[1]),
        "Union Filter branch re-read the raw Source layout instead of its computed output");
    // This Filter is false for every generated input row, but does not turn its
    // two real Source partitions into a zero-partition RDD. Execution is checked
    // separately through Worker EP; this unit certifies only its metadata domain.
    check(pf->parents()[1]->get_num_partitions()==2,"empty-row branch lost its actual positive partition domain");
    // Raw direct references retain the SAME first-side ExprId twice. The
    // second branch's value/key positions differ, so the merged two-slot schema
    // must stay ordinal-based instead of resolving that ExprId to slot zero.
    auto repeated_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{source_output[0],source_output[0]},
        actual->parents()[0]->region());
    auto distinct_node=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{source_output[1],source_output[0]},
        actual->parents()[0]->region());
    auto repeated=backend->project(repeated_node,actual->parents()[0]);
    auto distinct=backend->project(distinct_node,actual->parents()[0]);
    auto repeated_union_node=std::make_shared<e::UnionExec>(e::SparkPlan::Children{repeated_node,distinct_node});
    auto repeated_union=std::dynamic_pointer_cast<NativeUnionRDD>(backend->union_all(repeated_union_node,{repeated,distinct}));
    const auto repeated_output=repeated_union->region()->output();
    check(repeated_output.size()==2 && repeated_output[0]->expr_id()==source_output[0]->expr_id() &&
        repeated_output[1]->expr_id()==source_output[0]->expr_id(),
        "Union ordinal fixture lost its repeated actual first-side ExprId");
    const std::vector<uint32_t> identity_ordinals{0,1};
    for(size_t side=0;side<repeated_union->parents().size();++side)
        check(input_ordinals(compile_native_union_branch(*repeated_union,side))==identity_ordinals,
            "Union branch resolved duplicate first-side ExprIds instead of its actual input ordinals");
    check(input_ordinals(compile_native_union_concat(*repeated_union))==identity_ordinals,
        "Union concatenation collapsed two common output positions onto the first ExprId");
    auto one_field=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{source_output[0]},actual->parents()[0]->region());
    auto short_parent=backend->project(one_field,actual->parents()[0]);
    rejects([&]{backend->union_all(std::make_shared<e::UnionExec>(e::SparkPlan::Children{actual->parents()[0]->region(),one_field}),
        {actual->parents()[0],short_parent});},"arity mismatch");
    auto bool_field=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(std::make_shared<c::Literal>(d::Value::BOOLEAN(true)),"k"),source_output[1]},
        actual->parents()[0]->region());
    auto bool_parent=backend->project(bool_field,actual->parents()[0]);
    rejects([&]{backend->union_all(std::make_shared<e::UnionExec>(e::SparkPlan::Children{actual->parents()[0]->region(),bool_field}),
        {actual->parents()[0],bool_parent});},"aligned native types");
    rejects([&]{backend->union_all(std::make_shared<e::UnionExec>(e::SparkPlan::Children{actual->region(),actual->region()}),
        {actual,actual});},"fixed-source Project/Filter");
    auto before=services->compilations;
    auto context=std::make_shared<Context>(3,4);const auto attempt=context->task_attempt_id();
    rejects([&]{actual->iterator(*parts->at(3),*context);},"use Worker EP execution");
    check(context->partition_id()==3 && context->task_attempt_id()==attempt && !context->is_completed() &&
        services->compilations==before,"Union direct refusal changed the original context or opened a native engine");
    const auto &parent=*actual->parents()[2];
    const auto parent_part=parent.partitions()->at(0);
    rejects([&]{parent.compute(*parent_part,*context);},"differs from its TaskContext");
    auto forged=std::make_shared<NativeUnionRDDPartition>(3,2,parent_part);
    rejects([&]{actual->compute(*forged,*context);},"foreign partition owner");
    auto wrong_context=std::make_shared<Context>(0,4);
    rejects([&]{actual->compute(*parts->at(3),*wrong_context);},"actual TaskContext");
    rejects([&]{node->execute_columnar();},"BatchScan requires the distributed native Task input backend");
    check(*splits==2,"Union branch/concat compilation caused a second source discovery");
}
}
int main(){try{
    auto binding=util::ThreadContext::bind_root();Directory directory;
    DuckDBExecutor writer((directory.path/"writer").string());const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    writer.query("COPY (SELECT i::BIGINT k,(100+i)::BIGINT v FROM range(7)t(i)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT i::BIGINT k,(200+i)::BIGINT v FROM range(4)t(i)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    exercise(discover_parquet_table({a,b}),discover_parquet_table({a}));directory.success=true;
    std::cout<<"Actual UnionRDD occurrence/range/native branch contracts passed\n";
}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
