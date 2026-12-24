#include "gtest_runner.hpp"
#include "native_rdd_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/sort_exec.hpp"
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
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw std::runtime_error("expected Union refusal '" + message + "', got: " + error.what());
    }
    throw std::runtime_error("missing Union refusal: "+message);
}
struct Directory {
    fs::path path;
    Directory() {
        auto pattern=(fs::temp_directory_path()/"lemo-native-union-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("Union fixture directory");
        path=created;
    }
    ~Directory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"Union fixture retained: "<<path<<'\n';return;
        }
        std::error_code error;fs::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove Union fixture "<<path<<": "<<error.message();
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
    check(bool(scan),"Union fixture requires actual V2 ScanRelation");
    return test::native_rdd::make<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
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
        const auto *reference=dynamic_cast<const d::BoundColumnRefExpression *>(op.expressions.at(position).get());
        check(reference && reference->Depth()==0,"Union positional projection is not its actual direct input");
        return input_ordinal(*op.children.at(0),reference->Binding());
    }
    if(op.type==d::LogicalOperatorType::LOGICAL_FILTER) {
        check(op.children.size()==1,"Union consumer Filter lost its actual input");
        return input_ordinal(*op.children.at(0),binding);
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
NativeRDDRegionSelection consumer_selection(NativeBatchPlanningRDD::Ptr root,
        e::PlanningBorrow<const NativeUnionPlanningRDD> union_rdd) {
    auto cutoff=root->region();auto current=root;
    while(current!=union_rdd) {
        const auto narrow=test::native_rdd::cast<NativeNarrowPlanningRDD>(current);
        check(narrow && cutoff->children().size()==1,"Union fixture lost its actual consumer chain");
        cutoff=cutoff->children()[0];current=narrow->parent();
    }
    check(bool(test::native_rdd::cast<e::UnionExec>(cutoff)) && cutoff->fast_equals(*union_rdd->region()),
        "Union fixture failed to find its whole-root cutoff");
    return {root,{{cutoff,union_rdd,prepare_native_rdd_output_schema(*union_rdd)}}};
}
void exercise(const TableDefinition &multiple,TableDefinition single,const TableDefinition &nullable_input) {
    e::PlanningHeapHost heap;
    std::vector<std::function<void()>> native_actions;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([]{return util::CallSite{"Union fixture","actual ordinary UnionRDD ranges"};},
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);auto backend=test::native_rdd::backend(services);
        // Actual input data contains no NULL; only the first logical source declares
        // NOT NULL. Union must retain that source's ExprIds but widen its output.
        for(auto &column:single.schema)column.nullable=false;
        auto splits=Counter::create();
        auto first=physical_scan(single,"first",splits),second=physical_scan(multiple,"second",splits);
        auto node=test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{first,second,first});node->bind_rdd_backend(backend);
        auto actual=test::native_rdd::cast<NativeUnionPlanningRDD>(node->execute());
        check(actual && actual->parents().size()==3 && actual->parents().at(0)==actual->parents().at(2) && splits.value()==2,
            "Union doExecute lost its repeated actual parent or rediscovered source partitions");
        actual->validate();
        check(actual->region()->children()[0]!=actual->region()->children()[2] &&
            actual->region()->children()[0]!=actual->parents()[0]->region() &&
            actual->region()->children()[2]!=actual->parents()[2]->region(),
            "Union must copy repeated physical occurrences independently");
        auto independent_node=test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{first,second});
        auto independent=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(
            independent_node,{actual->parents()[0],actual->parents()[1]}));
        const auto branches=independent->task_inputs();
        check(independent->region()!=independent_node && branches.size()==2 && splits.value()==2,
            "independent Union must create its own root without rediscovering partitions");
        for(size_t i=0;i<branches.size();++i) {
            check(branches[i].owner==actual->parents()[i] && branches[i].boundary->fast_equals(*actual->parents()[i]->region()) &&
                branches[i].boundary!=independent_node->children()[i],
                "independent Union must bind each physical occurrence to its actual parent");
        }
        check(!actual->partitioner() && actual->region()->output_ordering().empty() &&
            bool(test::native_rdd::cast<c::UnknownPartitioning>(actual->region()->output_partitioning())),
            "ordinary Union invented a partitioner or ordering");
        const auto first_output=actual->parents().at(0)->region()->output(),output=actual->region()->output();
        check(output.size()==2 && !first_output.at(0)->nullable() && output.at(0)->nullable() && output.at(1)->nullable() &&
            output.at(0)->expr_id()==first_output.at(0)->expr_id() && output.at(1)->expr_id()==first_output.at(1)->expr_id(),
            "Union changed first-side ExprIds or failed actual nullable OR");
        const auto parts=actual->partitions();const auto deps=actual->dependencies();
        check(parts && parts->size()==4 && deps && deps->size()==3,"Union did not concatenate 1+2+1 actual partitions");
        const std::vector<size_t> owners{0,1,1,2};const std::vector<int32_t> local{0,0,1,0};
        for(size_t i=0;i<parts->size();++i) {
            const auto part=std::dynamic_pointer_cast<const NativeUnionRDDPartition>(parts->at(i));
            check(part && part->index()==int32_t(i) && part->parent_index()==owners.at(i) &&
                part->parent_partition()==actual->parents().at(owners.at(i))->partitions()->at(size_t(local.at(i))),
                "Union partition changed branch occurrence or actual parent partition");
            for(size_t side=0;side<deps->size();++side) {
                const auto dependency=std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(deps->at(side));
                check(dependency && dependency->rdd()==actual->parents().at(side)->core() &&
                    dependency->get_parents(int32_t(i))==(side==owners.at(i)?std::vector<int32_t>{local.at(i)}:std::vector<int32_t>{}),
                    "Union RangeDependency changed its per-occurrence parent mapping");
            }
            check(actual->preferred_locations(*part)==actual->parents().at(owners.at(i))->preferred_locations(*part->parent_partition()),
                "Union preferred locations differ from its actual parent partition");
        }
        const auto inputs=actual->task_inputs();
        check(inputs.size()==3 && inputs.at(0).owner==inputs.at(2).owner && inputs.at(0).boundary==actual->region()->children()[0] &&
            inputs.at(2).boundary==actual->region()->children()[2],"Union lost repeated physical input occurrences");
        const auto layout=prepare_native_rdd_output_layout(actual);layout->validate(*actual,layout->storage_schema());
        const StorageSchema storage{{101,"published_k",{StorageTypeId::BigInt},true},{109,"published_v",{StorageTypeId::BigInt},true}};
        for(size_t side=0;side<actual->parents().size();++side) {
            const auto compiled=compile_native_union_branch(*actual,side,storage);
            check(compiled.computation && compiled.output_layout && compiled.output_layout->owner()==actual &&
                compiled.computation->fragment().sources.size()==1 &&
                compiled.computation->fragment().sources.at(0).schema==prepare_native_rdd_output_schema(*actual->parents().at(side)) &&
                compiled.computation->fragment().output_schema==storage && compiled.source_port==1 && compiled.ports.size()==1 &&
                compiled.ports.at(0).physical_port==side && compiled.ports.at(0).native_port==1,
                "Union branch did not preserve exact actual producer input and common output");
            // Each phase owns a different immutable port1 source identity/schema.
            Compile restore;auto plan=restore_native_task_plan(restore.connection(),compiled.computation->fragment());
            check(plan.root->types.size()==output.size() && no_union(*plan.root),
                "one Union branch recursively merged actual parent computations");
        }
        const auto concat=compile_native_union_concat(*actual,storage);
        check(concat.computation->fragment().sources.size()==1 &&
            concat.computation->fragment().sources.at(0).schema==layout->storage_schema() &&
            concat.computation->fragment().output_schema==storage && concat.ports.size()==1 &&
            concat.ports.at(0).physical_port==0 && concat.ports.at(0).native_port==1,
            "Union concatenation did not use its sealed normalized common input");
        Compile restore_concat;auto concat_plan=restore_native_task_plan(restore_concat.connection(),concat.computation->fragment());
        check(no_union(*concat_plan.root),"Union concatenation recomputed its branches");
        rejects([&]{compile_native_rdd_region(*actual);},"actual branch or concatenation scope");
        rejects([&]{compile_native_union_branch(*actual,3);},"branch occurrence");
        auto bad_schema=storage;bad_schema.at(0).type={StorageTypeId::Boolean};
        rejects([&]{compile_native_union_concat(*actual,bad_schema);},"storage output type/nullability");
        bad_schema=storage;bad_schema.at(0).nullable=false;
        rejects([&]{compile_native_union_branch(*actual,0,bad_schema);},"storage output type/nullability");
        auto other=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(node,
            {actual->parents().at(0),actual->parents().at(1),actual->parents().at(2)}));
        rejects([&]{layout->validate(*other,layout->storage_schema());},"actual RDD owner/physical schema");
        auto foreign=test::native_rdd::backend(Services::create(host));
        rejects([&]{foreign->union_all(node,{actual->parents().at(0),actual->parents().at(1),actual->parents().at(2)});},"another query");
        rejects([&]{backend->union_all(node,{actual->parents().at(1),actual->parents().at(1),actual->parents().at(2)});},"foreign RDD or changed output");
        auto singleton=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(
            test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{first}),{actual->parents().at(0)}));
        check(singleton && singleton->get_num_partitions()==actual->parents().at(0)->get_num_partitions(),
            "single-child Union changed its actual partition domain");
        auto no_children=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(
            test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{}),{}));
        check(no_children && no_children->get_num_partitions()==0 && no_children->dependencies()->empty(),
            "empty Union invented partitions/dependencies");
        const auto empty_union_fragment=compile_native_union_concat(*no_children);
        check(empty_union_fragment.ports.empty() && empty_union_fragment.computation->fragment().sources.empty(),
            "empty Union invented an external source");
        auto empty=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{},first);
        auto zero=backend->project(empty,actual->parents().at(0));
        auto zero_union=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(
            test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{empty,empty}),{zero,zero}));
        check(zero_union && zero_union->get_num_partitions()==2*zero->core()->get_num_partitions() &&
            compile_native_union_branch(*zero_union,0).output_layout->row_carrier_ordinal()==0,
            "zero-column Union lost row cardinality storage");
        const auto source_output=actual->parents().at(0)->region()->output();
        auto random=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            test::native_rdd::make<c::Alias>(c::Rand::from_seed(7),"random"),source_output.at(1)},actual->parents().at(0)->region());
        auto nondeterministic=backend->project(random,actual->parents().at(0));
        auto random_union=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(
            test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{random,random}),{nondeterministic,nondeterministic}));
        check(random_union && random_union->parents().size()==2,
            "Union lost separate nondeterministic parent occurrences");
        auto count=test::native_rdd::make<e::CollectLimitExec>(2,actual->parents().at(0)->region());
        auto collected=backend->collect_limit(count,actual->parents().at(0));
        auto collect_union=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(
            test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{count,count}),{collected,collected}));
        check(collect_union && collect_union->get_num_partitions()==2,
            "Union of Collect results changed independent occurrence domains");
        auto projected_node=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            test::native_rdd::make<c::Alias>(source_output.at(1),"duplicate"),test::native_rdd::make<c::Alias>(source_output.at(0),"duplicate")},
            actual->parents().at(0)->region());
        auto projected=backend->project(projected_node,actual->parents().at(0));
        const auto nullable_source=actual->parents().at(1)->region()->output();
        auto filtered_node=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNull>(nullable_source.at(0)),
            actual->parents().at(1)->region());
        auto filtered=backend->filter(filtered_node,actual->parents().at(1));
        auto pf_node=test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{projected_node,filtered_node,projected_node});
        auto pf=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(pf_node,{projected,filtered,projected}));
        check(pf && pf->get_num_partitions()==4 && pf->region()->output().at(0)->name()=="duplicate" &&
            pf->region()->output().at(1)->name()=="duplicate" && pf->region()->output().at(0)->expr_id()!=pf->region()->output().at(1)->expr_id(),
            "actual Source/PF branches lost source partitions or same-label independent output identities");
        auto pf_branch=compile_native_union_branch(*pf,1);
        check(pf_branch.computation->fragment().sources.at(0).schema==prepare_native_rdd_output_schema(*pf->parents().at(1)),
            "Union Filter branch re-read the raw Source layout instead of its computed output");
        // This Filter is false for every generated input row, but does not turn its
        // two real Source partitions into a zero-partition RDD. Execution is checked
        // separately through Worker EP; this unit certifies only its metadata domain.
        check(pf->parents().at(1)->get_num_partitions()==2,"empty-row branch lost its actual positive partition domain");
        // Raw direct references retain the SAME first-side ExprId twice. The
        // second branch's value/key positions differ, so the merged two-slot schema
        // must stay ordinal-based instead of resolving that ExprId to slot zero.
        auto repeated_node=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{source_output.at(0),source_output.at(0)},
            actual->parents().at(0)->region());
        auto distinct_node=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{source_output.at(1),source_output.at(0)},
            actual->parents().at(0)->region());
        auto repeated=backend->project(repeated_node,actual->parents().at(0));
        auto distinct=backend->project(distinct_node,actual->parents().at(0));
        auto repeated_union_node=test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{repeated_node,distinct_node});
        auto repeated_union=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(repeated_union_node,{repeated,distinct}));
        check(repeated_union->parents()[0]->region()->children()[0]==repeated_union->parents()[1]->region()->children()[0] &&
            repeated_union->region()->children()[0]->children()[0]!=repeated_union->region()->children()[1]->children()[0],
            "different projections of one source must retain separate Union branch copies");
        const auto repeated_output=repeated_union->region()->output();
        check(repeated_output.size()==2 && repeated_output.at(0)->expr_id()==source_output.at(0)->expr_id() &&
            repeated_output.at(1)->expr_id()==source_output.at(0)->expr_id(),
            "Union ordinal fixture lost its repeated actual first-side ExprId");
        const std::vector<uint32_t> identity_ordinals{0,1};
        for(size_t side=0;side<repeated_union->parents().size();++side)
            check(input_ordinals(compile_native_union_branch(*repeated_union,side))==identity_ordinals,
                "Union branch resolved duplicate first-side ExprIds instead of its actual input ordinals");
        check(input_ordinals(compile_native_union_concat(*repeated_union))==identity_ordinals,
            "Union concatenation collapsed two common output positions onto the first ExprId");
        // Upper P/F consumes the sealed common Union output, not any individual
        // branch and not the first-side ExprId map. The physical cutoff is taken
        // from the final root's clone; the actual occurrence domain stays intact.
        check(native_union_input(*actual)==actual && !native_union_input(*actual->parents().at(0)),
            "Union lookup changed an unrelated source or actual Union identity");
        auto direct_node=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{output.at(1),output.at(0),output.at(1)},actual->region());
        auto direct=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(direct_node,actual));
        check(direct && native_union_input(*direct)==actual && *direct->partitions()==*parts,
            "Union direct Project lost the complete occurrence domain");
        const auto direct_selection=consumer_selection(direct,actual);
        auto direct_compiled=compile_native_rdd_region(direct_selection);
        check(input_ordinals(direct_compiled)==std::vector<uint32_t>({1,0,1}) &&
            direct_compiled.computation->fragment().sources.size()==1 &&
            direct_compiled.computation->fragment().sources.at(0).schema==prepare_native_rdd_output_schema(*actual) &&
            direct_compiled.output_layout->owner()==direct && direct_compiled.output_layout->business_attributes().size()==3,
            "upper Union Project lost actual native input ordinals/root output layout");
        auto consumer_project=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            test::native_rdd::make<c::Alias>(test::native_rdd::make<c::IsNull>(output.at(1)),"missing"),
            test::native_rdd::make<c::Alias>(output.at(1),"duplicate"),test::native_rdd::make<c::Alias>(output.at(1),"duplicate")},actual->region());
        auto projected_consumer=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(consumer_project,actual));
        auto consumer_filter=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(consumer_project->output().at(1)),consumer_project);
        auto filtered_consumer=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(consumer_filter,projected_consumer));
        auto consumer_final=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            consumer_filter->output().at(2),consumer_filter->output().at(0),consumer_filter->output().at(1)},consumer_filter);
        auto final=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(consumer_final,filtered_consumer));
        check(final && native_union_input(*final)==actual && *final->partitions()==*parts,
            "upper Union chain changed its actual partition occurrences");
        const auto final_dependencies=final->dependencies();
        const auto one_to_one=final_dependencies && final_dependencies->size()==1?
            std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(final_dependencies->front()):nullptr;
        check(one_to_one && one_to_one->rdd()==filtered_consumer->core() && one_to_one->get_parents(3)==std::vector<int32_t>{3},
            "upper Union chain lost its actual OneToOneDependency");
        const auto final_selection=consumer_selection(final,actual);
        auto final_compiled=compile_native_rdd_region(final_selection);
        check(final_compiled.output_layout->owner()==final && final_compiled.output_layout->business_attributes().size()==3 &&
            final_compiled.output_layout->business_attributes().at(1)->data_type().EqualsIncludingCollation(d::LogicalType::BOOLEAN) &&
            !final_compiled.output_layout->business_attributes().at(2)->nullable(),
            "upper Union computation/nullable refinement belongs to the actual final root");
        Compile restored_consumer;auto native_consumer=restore_native_task_plan(restored_consumer.connection(),final_compiled.computation->fragment());
        size_t consumer_scans=0,consumer_projects=0,consumer_filters=0;
        const auto inspect_consumer=[&](const auto &self,const d::LogicalOperator &op)->void {
            consumer_scans+=op.type==d::LogicalOperatorType::LOGICAL_GET;
            consumer_projects+=op.type==d::LogicalOperatorType::LOGICAL_PROJECTION;
            consumer_filters+=op.type==d::LogicalOperatorType::LOGICAL_FILTER;
            for(const auto &child:op.children)self(self,*child);
        };
        inspect_consumer(inspect_consumer,*native_consumer.root);
        check(consumer_scans==1 && consumer_projects>=3 && consumer_filters>=1 && no_union(*native_consumer.root),
            "upper Union compilation recompiled branches or lost actual P/F operators");
        rejects([&]{final_compiled.output_layout->validate(*actual,final_compiled.computation->fragment().output_schema);},"actual RDD owner");
        rejects([&]{compile_native_rdd_region(*final);},"actual Union computed cutoff");
        auto missing=final_selection;missing.inputs.clear();
        rejects([&]{compile_native_rdd_region(missing);},"actual root and declared cutoffs");
        auto wrong_schema=final_selection;
        check(wrong_schema.inputs.at(0).storage_schema && !wrong_schema.inputs.at(0).storage_schema->empty(),"Union schema rejection fixture needs a complete nonempty schema");
        wrong_schema.inputs.at(0).storage_schema->pop_back();
        rejects([&]{compile_native_rdd_region(wrong_schema);},"complete common computed cutoff");
        auto wrong_role=final_selection;wrong_role.inputs.at(0).role=NativeRDDRegionInputRole::SourceComputationOutput;
        rejects([&]{compile_native_rdd_region(wrong_role);},"complete common computed cutoff");
        check(final_selection.inputs.at(0).boundary==actual->region(),
            "the unary consumer must retain the actual Union root as its cutoff");
        auto wrong_cut=final_selection;wrong_cut.inputs.at(0).boundary=actual->region()->clone();
        rejects([&]{compile_native_rdd_region(wrong_cut);},"actual owner/physical child occurrence");
        auto other_cut=final_selection;other_cut.inputs.at(0).owner=other;
        rejects([&]{compile_native_rdd_region(other_cut);},"complete common computed cutoff");
        auto upper_random=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            test::native_rdd::make<c::Alias>(c::Rand::from_seed(31),"random")},actual->region());
        rejects([&]{backend->project(upper_random,actual);},"deterministic Project/Filter consumers");
        auto upper_limit=test::native_rdd::make<e::LocalLimitExec>(1,final->region());
        auto union_limit=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(upper_limit,final));
        check(union_limit && union_limit->parent()==final && !native_union_input(*union_limit),
            "upper Limit was moved through Union occurrence boundaries");
        rejects([&]{foreign->project(direct_node,actual);},"same-query parent");
        auto empty_consumer_node=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNull>(output.at(0)),actual->region());
        auto empty_consumer=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(empty_consumer_node,actual));
        check(empty_consumer && native_union_input(*empty_consumer)==actual && empty_consumer->get_num_partitions()==4,
            "empty-row Union Filter collapsed its positive occurrence domain");
        (void)compile_native_rdd_region(consumer_selection(empty_consumer,actual));
        auto repeated_consumer_node=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            repeated_output.at(1),repeated_output.at(0)},repeated_union->region());
        auto repeated_consumer=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(repeated_consumer_node,repeated_union));
        const auto repeated_selection=consumer_selection(repeated_consumer,repeated_union);
        const auto repeated_compiled=compile_native_rdd_region(repeated_selection);
        // Union's common input remains two distinct positions. The upper Project's
        // Attribute references follow original BindReferences: duplicate ExprIds
        // resolve to the first matching input ordinal, without rewriting Union.
        check(repeated_compiled.computation->fragment().sources.at(0).schema.size()==2 &&
            input_ordinals(repeated_compiled)==std::vector<uint32_t>({0,0}) &&
            input_ordinals(compile_native_union_concat(*repeated_union))==identity_ordinals,
            "upper Union binding changed original AttributeSeq semantics or collapsed common slots");
        // Actual distinct Union slots with the same first-side ExprId: left(k,k),
        // right(v,k), including a physical right-side row (7,NULL). An IsNotNull
        // reference binds slot zero, so it cannot certify slot one's nullability.
        auto null_splits=Counter::create();
        auto null_scan=physical_scan(nullable_input,"nullable",null_splits);
        auto null_parent=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->data_source(null_scan));
        const auto null_output=null_parent->region()->output();
        auto nullable_right_node=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            null_output.at(1),null_output.at(0)},null_parent->region());
        auto nullable_right=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->project(nullable_right_node,null_parent));
        auto nullable_union_node=test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{repeated_node,nullable_right_node});
        auto nullable_union=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(nullable_union_node,{repeated,nullable_right}));
        const auto nullable_common=nullable_union->region()->output();
        check(nullable_common.size()==2 && nullable_common.at(0)->expr_id()==nullable_common.at(1)->expr_id() &&
            nullable_common.at(0)->nullable() && nullable_common.at(1)->nullable(),
            "Union refinement fixture lost actual repeated identity/nullable common positions");
        auto ambiguous_filter_node=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(nullable_common.at(1)),nullable_union->region());
        check(!ambiguous_filter_node->output().at(0)->nullable() && !ambiguous_filter_node->output().at(1)->nullable(),
            "Union refinement fixture did not expose source ExprId-based metadata strengthening");
        rejects([&]{backend->filter(ambiguous_filter_node,nullable_union);},
            "duplicate-ExprId nullable refinement");
        // A grouping cutoff preserves both independent common slots. It must
        // not hide the same unproved cross-slot NULL fact from the shared
        // narrow input qualification.
        auto grouped_node=test::native_rdd::make<e::CoalesceExec>(1,nullable_union->region());
        auto grouped=test::native_rdd::cast<NativeCoalescedPlanningRDD>(backend->coalesce(grouped_node,nullable_union));
        auto grouped_bad_filter=test::native_rdd::make<e::FilterExec>(
            test::native_rdd::make<c::IsNotNull>(grouped->region()->output().at(1)),grouped->region());
        rejects([&]{backend->filter(grouped_bad_filter,grouped);},"duplicate-ExprId nullable refinement");
        auto grouped_no_refinement_node=test::native_rdd::make<e::FilterExec>(
            test::native_rdd::make<c::IsNull>(grouped->region()->output().at(1)),grouped->region());
        auto grouped_no_refinement=test::native_rdd::cast<NativeNarrowPlanningRDD>(
            backend->filter(grouped_no_refinement_node,grouped));
        check(grouped_no_refinement->get_num_partitions()==1 && grouped_no_refinement->region()->output().at(1)->nullable(),
            "grouped duplicate slots without NULL refinement lost their legal narrow input");
        try {
            (void)compile_native_rdd_region(NativeRDDRegionSelection{grouped_no_refinement,{{
                grouped_no_refinement->region()->children()[0],grouped,prepare_native_rdd_output_schema(*grouped)}}});
        } catch (const std::exception &error) {
            throw std::runtime_error(std::string("compile Filter over Coalesce and Union: ") + error.what());
        }

        // Direct repeated references bind one actual input ordinal. Their
        // equality remains provable across the ordinary position-preserving
        // Filter/Sort/Limit/Coalesce chain, including detached physical clones.
        auto equivalent_node=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            null_output.at(0),null_output.at(0)},null_parent->region());
        auto equivalent_parent=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->project(equivalent_node,null_parent));
        check(equivalent_parent->region()->output().at(0)->nullable() && equivalent_parent->region()->output().at(1)->nullable(),
            "same-input-slot fixture requires two nullable output occurrences");
        auto direct_nonnull_node=test::native_rdd::make<e::FilterExec>(
            test::native_rdd::make<c::IsNotNull>(equivalent_parent->region()->output().at(1)),equivalent_parent->region());
        auto direct_nonnull=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(direct_nonnull_node,equivalent_parent));
        check(direct_nonnull && !direct_nonnull->region()->output().at(0)->nullable() && !direct_nonnull->region()->output().at(1)->nullable(),
            "actual direct repeated-input projection lost its legal NULL refinement");
        auto equivalent_filter_node=test::native_rdd::make<e::FilterExec>(c::Literal::true_literal(),equivalent_parent->region());
        auto equivalent_filter=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->filter(equivalent_filter_node,equivalent_parent));
        auto equivalent_sort_node=test::native_rdd::make<e::SortExec>(c::SortOrder::Ordering{
            test::native_rdd::make<c::SortOrder>(equivalent_filter->region()->output().at(0),c::SortDirection::ascending())},
            false,equivalent_filter->region());
        auto equivalent_sort=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->sort(equivalent_sort_node,equivalent_filter));
        auto equivalent_limit_node=test::native_rdd::make<e::LocalLimitExec>(1,equivalent_sort->region());
        auto equivalent_limit=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->limit(equivalent_limit_node,equivalent_sort));
        auto equivalent_group_node=test::native_rdd::make<e::CoalesceExec>(1,equivalent_limit->region());
        auto equivalent_group=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->coalesce(equivalent_group_node,equivalent_limit));
        auto equivalent_nonnull_node=test::native_rdd::make<e::FilterExec>(
            test::native_rdd::make<c::IsNotNull>(equivalent_group->region()->output().at(1)),equivalent_group->region());
        auto equivalent_nonnull=test::native_rdd::cast<NativeNarrowPlanningRDD>(
            backend->filter(equivalent_nonnull_node,equivalent_group));
        check(equivalent_nonnull && !equivalent_nonnull->region()->output().at(0)->nullable() &&
            !equivalent_nonnull->region()->output().at(1)->nullable(),
            "actual same-input-slot proof was lost across position-preserving narrow and grouping clones");
        auto no_refinement_node=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNull>(nullable_common.at(1)),nullable_union->region());
        auto no_refinement=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(no_refinement_node,nullable_union));
        check(native_union_input(*no_refinement)==nullable_union && no_refinement->region()->output().at(1)->nullable(),
            "Union Filter without nullable refinement rejected actual duplicate ExprIds");
        (void)compile_native_rdd_region(consumer_selection(no_refinement,nullable_union));
        // A later same-ID slot already proved NOT NULL by its own branches does
        // not require a new cross-slot fact. Only the first slot is strengthened.
        auto nonnull_left_filter_node=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(source_output.at(0)),actual->parents().at(0)->region());
        auto nonnull_left_filter=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->filter(nonnull_left_filter_node,actual->parents().at(0)));
        auto nonnull_left_node=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            nonnull_left_filter_node->output().at(0),nonnull_left_filter_node->output().at(0)},nonnull_left_filter_node);
        auto nonnull_left=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->project(nonnull_left_node,nonnull_left_filter));
        auto nonnull_right_filter_node=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(null_output.at(0)),null_parent->region());
        auto nonnull_right_filter=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->filter(nonnull_right_filter_node,null_parent));
        auto nonnull_right_node=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
            nonnull_right_filter_node->output().at(1),nonnull_right_filter_node->output().at(0)},nonnull_right_filter_node);
        auto nonnull_right=test::native_rdd::cast<NativeBatchPlanningRDD>(backend->project(nonnull_right_node,nonnull_right_filter));
        auto first_only_union_node=test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{nonnull_left_node,nonnull_right_node});
        auto first_only_union=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(first_only_union_node,{nonnull_left,nonnull_right}));
        const auto first_only_common=first_only_union->region()->output();
        check(first_only_common.at(0)->expr_id()==first_only_common.at(1)->expr_id() && first_only_common.at(0)->nullable() &&
            !first_only_common.at(1)->nullable(),"Union first-only refinement lost its independently nonnull sibling");
        auto first_only_node=test::native_rdd::make<e::FilterExec>(test::native_rdd::make<c::IsNotNull>(first_only_common.at(1)),first_only_union->region());
        auto first_only=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(first_only_node,first_only_union));
        check(native_union_input(*first_only)==first_only_union && !first_only->region()->output().at(0)->nullable(),
            "Union first-slot refinement rejected an already-nonnull same-ID sibling");
        (void)compile_native_rdd_region(consumer_selection(first_only,first_only_union));
        check(null_splits.value()==1,"Union refinement qualification rediscovered its actual nullable source");
        auto consumer_core=test::native_rdd::export_core<NativeNarrowRDD>(final);
        native_actions.push_back([consumer_core,services] {
            const auto consumer_before=services->compilations;
            auto consumer_context=std::make_shared<Context>(3,4);
            const auto parts=consumer_core->partitions();
            check(parts && parts->size()==4,"exported Union consumer lost its occurrence domain");
            rejects([&]{consumer_core->compute(*parts->at(3),*consumer_context);},"use Worker EP execution");
            check(consumer_context->partition_id()==3 && !consumer_context->is_completed() && services->compilations==consumer_before,
                "upper Union direct refusal changed TaskContext or opened an engine");
    });
    auto one_field=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{source_output.at(0)},actual->parents().at(0)->region());
    auto short_parent=backend->project(one_field,actual->parents().at(0));
    rejects([&]{backend->union_all(test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{actual->parents().at(0)->region(),one_field}),
        {actual->parents().at(0),short_parent});},"arity mismatch");
    auto bool_field=test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{
        test::native_rdd::make<c::Alias>(test::native_rdd::make<c::Literal>(d::Value::BOOLEAN(true)),"k"),source_output.at(1)},
        actual->parents().at(0)->region());
    auto bool_parent=backend->project(bool_field,actual->parents().at(0));
    rejects([&]{backend->union_all(test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{actual->parents().at(0)->region(),bool_field}),
        {actual->parents().at(0),bool_parent});},"Union cannot merge incompatible native types");
    auto nested=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(
        test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{actual->region(),actual->region()}),{actual,actual}));
    check(nested && nested->get_num_partitions()==2*actual->get_num_partitions(),
        "nested Union changed repeated branch multiplicity");
    const auto before_export=services->compilations;
    auto core=test::native_rdd::export_core<NativeUnionRDD>(actual);
    check(services->compilations==before_export,"Union refusal-domain export compiled a new direct execution domain");
    auto parent_core=test::native_rdd::export_core<NativeBatchRDD>(actual->parents().at(2));
    native_actions.push_back([core,parent_core,services] {
        auto before=services->compilations;
        auto parts=core->partitions();
        check(parts && parts->size()==4,"exported Union lost its occurrence domain");
        auto context=std::make_shared<Context>(3,4);const auto attempt=context->task_attempt_id();
        rejects([&]{core->iterator(*parts->at(3),*context);},"use Worker EP execution");
        check(context->partition_id()==3 && context->task_attempt_id()==attempt && !context->is_completed() &&
            services->compilations==before,"Union direct refusal changed the original context or opened a native engine");
        const auto parent_part=parent_core->partitions()->at(0);
        rejects([&]{parent_core->compute(*parent_part,*context);},"differs from its TaskContext");
        auto forged=std::make_shared<NativeUnionRDDPartition>(3,2,parent_part);
        rejects([&]{core->compute(*forged,*context);},"foreign partition owner");
        auto wrong_context=std::make_shared<Context>(0,4);
        rejects([&]{core->compute(*parts->at(3),*wrong_context);},"actual TaskContext");
    });
    rejects([&]{node->execute_columnar();},"BatchScan requires the distributed native Task input backend");
    check(splits.value()==2,"Union branch/concat compilation caused a second source discovery");
    });
    heap.collect();heap.close();
    for(auto &action:native_actions)action();
}
}

static int run_contract() {
try{
    auto binding=util::ThreadContext::bind_root();
    lemo::test::initialize_planner_conf();
    Directory directory;
    DuckDBExecutor writer((directory.path/"writer").string());const auto a=directory.path/"a.parquet",b=directory.path/"b.parquet";
    writer.query("COPY (SELECT i::BIGINT k,(100+i)::BIGINT v FROM range(7)t(i)) TO "+sql_string(a.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT i::BIGINT k,(200+i)::BIGINT v FROM range(4)t(i)) TO "+sql_string(b.string())+" (FORMAT PARQUET)");
    const auto nullable=directory.path/"nullable.parquet";
    writer.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT,7::BIGINT),(2::BIGINT,NULL::BIGINT))t(k,v)) TO "+
        sql_string(nullable.string())+" (FORMAT PARQUET)");
    exercise(discover_parquet_table({a,b}),discover_parquet_table({a}),discover_parquet_table({nullable}));
    std::cout<<"Actual UnionRDD occurrence/range/native branch contracts passed\n";
}catch(const std::exception &error){ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(NativeUnionRdd, UnionOccurrencesAndNativeInputLineage) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(NativeUnionRdd, CoalescedBranchesWithOneSourceKeepIndependentCopies) {
    auto binding=util::ThreadContext::bind_root();
    lemo::test::initialize_planner_conf();
    Directory directory;
    DuckDBExecutor writer((directory.path/"writer").string());
    const auto file=directory.path/"source.parquet";
    writer.query("COPY (SELECT 1::BIGINT k,2::BIGINT v) TO "+sql_string(file.string())+" (FORMAT PARQUET)");
    const auto table=discover_parquet_table({file});
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([]{return util::CallSite{"Union fixture","shared source"};},
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto backend=test::native_rdd::backend(Services::create(host));
        auto splits=Counter::create();
        auto scan=physical_scan(table,"source",splits);
        auto source=backend->data_source(scan);
        auto left=backend->coalesce(test::native_rdd::make<e::CoalesceExec>(1,scan),source);
        auto right=backend->coalesce(test::native_rdd::make<e::CoalesceExec>(2,scan),source);
        check(left->inputs()[0]==right->inputs()[0] && left->region()->children()[0]!=right->region()->children()[0],
            "fixture requires one actual source behind disjoint Coalesce snapshots");
        auto node=test::native_rdd::make<e::UnionExec>(e::SparkPlan::Children{left->region(),right->region()});
        auto result=test::native_rdd::cast<NativeUnionPlanningRDD>(backend->union_all(node,{left,right}));
        const auto branches=result->task_inputs();
        check(branches.size()==2 && branches[0].owner==left && branches[1].owner==right &&
            branches[0].boundary!=left->region() && branches[1].boundary!=right->region(),
            "Union sharing one source through Coalesce must copy both branches");
    });
    heap.collect();heap.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
