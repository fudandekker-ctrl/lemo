#include "native_rdd_fixture.hpp"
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
#include "cspark/execution/sort_exec.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/execution/datasources/v2/batch_scan_exec.hpp"
#include "cspark/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/table/parquet.hpp"
#include <atomic>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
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
    static std::shared_ptr<Services> create(std::shared_ptr<NativeSparkContext> context) {
        if(!NativeSparkContext::is_native_safe(context))throw std::invalid_argument("uncertified native phase Context");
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
        ++compilations; return std::make_unique<Compile>(nocase);
    }
    mutable int compilations = 0;
    bool nocase=false;
private: explicit Services(std::shared_ptr<NativeSparkContext> context):context_(std::move(context)){}
    std::weak_ptr<Services> owner_;const std::shared_ptr<NativeSparkContext> context_;
};
} // namespace
namespace cspark::catalyst {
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
    auto logical = c::DataSourceV2Relation::create(access,table);
    auto optimized = test::native_rdd::make<e::datasources::v2::V2ScanRelationPushDown>()->apply(logical);
    auto scan = test::native_rdd::cast<c::DataSourceV2ScanRelation>(optimized);
    check(bool(scan), "actual V2 builder did not produce ScanRelation");
    return test::native_rdd::make<e::datasources::v2::BatchScanExec>(scan->output(),scan->scan(),
        e::SparkPlan::Expressions{},std::optional<c::SortOrder::Ordering>{},table);
}

void exercise(const TableDefinition &fixed,const fs::path &) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([]{return util::CallSite{"TakeOrdered fixture","actual original internal RDD phases"};},
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create();auto scan=physical_scan(fixed,splits);scan->bind_rdd_backend(backend);
        const auto columns=scan->output();
        auto first=test::native_rdd::make<c::SortOrder>(columns[0],c::SortDirection::descending());
        auto second=test::native_rdd::make<c::SortOrder>(columns[1],c::SortDirection::ascending());
        // Drop the primary sort key and alias the other payload. Candidate must keep
        // BOTH original columns: using final PP.output here would lose the key.
        auto alias=test::native_rdd::make<c::Alias>(columns[1],"chosen");
        auto node=test::native_rdd::make<e::TakeOrderedAndProjectExec>(5,c::SortOrder::Ordering{first,second},
            e::TakeOrderedAndProjectExec::NamedList{alias},scan,2);node->bind_rdd_backend(backend);
        auto final=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(node->execute());
        check(bool(final),"TakeOrdered doExecute did not retain its actual RDD");
        auto shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(final->parent());
        check(bool(shuffle),"multi TakeOrdered omitted original Single Shuffle");
        auto candidate=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(shuffle->parent());
        check(bool(candidate),"multi TakeOrdered omitted actual Candidate");
        auto source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(candidate->parent());
        check(source && splits.value()==1,"TakeOrdered changed fixed source partition discovery");
        check(candidate->region()->fast_equals(*node) && shuffle->region()->fast_equals(*node) && final->region()->fast_equals(*node),
            "TakeOrdered forged candidate/Exchange/project physical nodes");
        check(candidate->phase_binding()->scope()==NativeTakeOrderedScope::Candidate &&
            candidate->phase_binding()->count()==std::optional<uint64_t>{5} && candidate->phase_binding()->skip()==0 &&
            final->phase_binding()->count()==std::optional<uint64_t>{3} && final->phase_binding()->skip()==2,
            "TakeOrdered candidate/final bounds normalized incorrectly");
        check(candidate->phase_binding()->input_ordinals()==std::vector<uint32_t>{0,1},"TakeOrdered actual key slots changed");
        const auto candidate_layout=native_rdd_output_layout(candidate),shuffle_layout=native_rdd_output_layout(shuffle),
            final_layout=native_rdd_output_layout(final);
        check(candidate_layout->business_attributes().size()==2 && shuffle_layout->business_attributes().size()==2 &&
            candidate_layout->business_attributes()[0]->fast_equals(*columns[0]) &&
            candidate_layout->business_attributes()[1]->fast_equals(*columns[1]) &&
            final_layout->business_attributes().size()==1 && final_layout->business_attributes()[0]->fast_equals(*alias->to_attribute()),
            "TakeOrdered actual-phase output layout lost full Candidate payload/final project");
        check(candidate->phase_binding()->input_layout()->owner()==source && final->phase_binding()->input_layout()->owner()==shuffle &&
            final->phase_binding()->input_layout()->business_attributes().size()==2,
            "TakeOrdered input layout lost its actual producer");
        check(*candidate->partitions()==*source->partitions() && final->get_num_partitions()==1 &&
            shuffle->take_ordered_origin()->fast_equals(*node) && !shuffle->collect_origin() &&
            dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()) &&
            shuffle->dependency()->rdd()==candidate->core(),"TakeOrdered actual dependency/partition domain differs");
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
        auto foreign=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(scan));
        rejects([&]{candidate_layout->validate(*foreign,candidate_layout->storage_schema());},"actual RDD owner");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0],foreign,{},
            NativeRDDRegionInputRole::SourceComputationOutput}}});},"exact actual phase input owner");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0],source,{}}}});},"computed output input role");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0]->clone(),source,{},
            NativeRDDRegionInputRole::SourceComputationOutput}}});},"exact actual phase input owner");
        auto one=discover_parquet_table({fixed.files.front()});auto single_scan=physical_scan(one,splits);
        auto single_source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(single_scan));
        auto single_key=test::native_rdd::make<c::SortOrder>(single_scan->output()[0],c::SortDirection::ascending());
        // Reorder without aliases in the single-domain path as a separate shape.
        auto single_node=test::native_rdd::make<e::TakeOrderedAndProjectExec>(6,c::SortOrder::Ordering{single_key},
            e::TakeOrderedAndProjectExec::NamedList{single_scan->output()[1],single_scan->output()[0]},single_scan,1);
        auto single=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(single_node,single_source));
        check(single->parent()==single_source && single->phase_binding()->scope()==NativeTakeOrderedScope::Final &&
            compile_native_rdd_region(*single).computation,"single-domain TakeOrdered inserted Candidate/Shuffle");
        // The actual Final has completed selection/projection. A following local
        // computation binds its output, rather than traversing/recomputing TopK.
        auto upper_alias=test::native_rdd::make<c::Alias>(final->region()->output()[0],"upper");
        auto upper=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(
            test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{upper_alias},final->region()),final));
        check(upper && upper->parent()==final && upper->region()->output_ordering().empty(),
            "ordinary Project lost its actual completed Final parent");
        const auto boundary=upper->region()->children()[0];
        const auto upper_selection=NativeRDDRegionSelection{upper,{{boundary,final,merged.output_layout->storage_schema()}}};
        const auto upper_compiled=compile_native_rdd_region(upper_selection);
        check(!upper_compiled.computation->fragment().topn && upper_compiled.output_layout->business_attributes().size()==1,
            "ordinary Final consumer retained an upstream TopN computation");
        Compile upper_restore;
        auto restored_upper=restore_native_task_plan(upper_restore.connection(),upper_compiled.computation->fragment());
        const auto no_topn=[&](const auto &self,const d::LogicalOperator &op)->bool {
            if(op.type==d::LogicalOperatorType::LOGICAL_TOP_N)return false;
            for(const auto &child:op.children)if(!self(self,*child))return false;
            return true;
        };
        check(no_topn(no_topn,*restored_upper.root),"Final cutoff recursively recompiled actual TopK");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{boundary->clone(),final,{}}}});},
            "actual owner/physical child occurrence");
        auto other_final=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(node,source));
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{boundary,other_final,{}}}});},
            "actual owner/physical child occurrence");
        auto foreign_backend=test::native_rdd::backend(Services::create(host));
        rejects([&]{foreign_backend->project(test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{upper_alias},
            final->region()),final);},"same-query parent RDD");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{boundary,final,{},
            NativeRDDRegionInputRole::SourceComputationOutput}}});},"selected immediate Sort/Aggregate/Limit parent");
        auto wrong_schema=merged.output_layout->storage_schema();wrong_schema[0].type={TypeKind::Boolean};
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{boundary,final,wrong_schema}}});},
            "storage output type/nullability");
        // Candidate can even have an identity final project: identical PP output
        // attributes still do not authorize its incomplete partition-local rows.
        auto identity_node=test::native_rdd::make<e::TakeOrderedAndProjectExec>(5,c::SortOrder::Ordering{first,second},
            e::TakeOrderedAndProjectExec::NamedList{columns[0],columns[1]},scan,2);
        auto identity_final=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(identity_node,source));
        auto identity_shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(identity_final->parent());
        auto identity_candidate=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(identity_shuffle->parent());
        check(native_rdd_output_layout(identity_candidate)->business_attributes().size()==identity_candidate->region()->output().size(),
            "identity Candidate refusal fixture lost matching visible width");
        rejects([&]{backend->project(test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{columns[0],columns[1]},
            identity_candidate->region()),identity_candidate);},"actual Final phase");
        const auto visible=identity_final->region()->output();
        auto ordered=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(test::native_rdd::make<e::ProjectExec>(
            e::ProjectExec::NamedList{test::native_rdd::make<c::Alias>(visible[1],"value"),
                test::native_rdd::make<c::Alias>(visible[0],"key"),test::native_rdd::make<c::Alias>(visible[0],"key_again")},
            identity_final->region()),identity_final));
        check(ordered && native_ordered_local_input_mapping(*ordered) && !ordered->region()->output_ordering().empty(),
            "qualified Final aliases lost their actual complete input ordering");
        const auto ordered_boundary=ordered->region()->children()[0];
        const auto ordered_compiled=compile_native_rdd_region(NativeRDDRegionSelection{ordered,{{ordered_boundary,identity_final,{},
            NativeRDDRegionInputRole::OrderedLocalInput}}});
        check(!ordered_compiled.computation->fragment().topn &&
            ordered_compiled.computation->fragment().partitioning.scope==NativePartitionScope::RowLocal,
            "ordered Final consumer did not use its existing local codec");
        Compile ordered_restore;
        auto restored_ordered=restore_native_task_plan(ordered_restore.connection(),ordered_compiled.computation->fragment());
        // Native output naming/type projections wrap the actual consumer projection.
        // Selection must still be absent, and Order must precede every upper Project.
        const auto *ordered_input=restored_ordered.root.get();size_t upper_projects=0;
        while(ordered_input->type==d::LogicalOperatorType::LOGICAL_PROJECTION && ordered_input->children.size()==1) {
            ++upper_projects;ordered_input=ordered_input->children[0].get();
        }
        const auto *restored_order=dynamic_cast<const d::LogicalOrder *>(ordered_input);
        check(upper_projects>0 && restored_order && restored_order->children.size()==1 &&
            restored_order->orders.size()==identity_node->sort_order().size() && no_topn(no_topn,*restored_ordered.root),
            ("ordered Final consumer did not restore order at its actual cutoff: "+restored_ordered.root->ToString()).c_str());
        const auto ordered_bindings=restored_order->children[0]->GetColumnBindings();
        const auto expected_orders=identity_node->sort_order();
        for(size_t i=0;i<restored_order->orders.size();++i) {
            const auto &actual_order=restored_order->orders[i];const auto &expected_order=expected_orders[i];
            const auto *reference=dynamic_cast<const d::BoundColumnRefExpression *>(actual_order.expression.get());
            check(reference && reference->Depth()==0 && reference->Binding()==ordered_bindings.at(i) &&
                actual_order.type==(expected_order->direction().is_ascending()?d::OrderType::ASCENDING:d::OrderType::DESCENDING) &&
                actual_order.null_order==(expected_order->null_ordering().is_nulls_first()?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST),
                "ordered Final consumer changed its actual input key/direction/NULL order");
        }
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{ordered,{{ordered_boundary,identity_final,{}}}});},
            "consumer ordering requires");
        auto refined=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(test::native_rdd::make<e::FilterExec>(
            test::native_rdd::make<c::IsNotNull>(visible[1]),identity_final->region()),identity_final));
        check(!native_ordered_local_input_mapping(*refined) && !refined->region()->output_ordering().empty(),
            "nullable refinement refusal fixture lost its unqualified declared order");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{refined,{{refined->region()->children()[0],identity_final,{}}}});},
            "consumer ordering requires");
        auto partial_order=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(test::native_rdd::make<e::ProjectExec>(
            e::ProjectExec::NamedList{visible[0]},identity_final->region()),identity_final));
        check(!native_ordered_local_input_mapping(*partial_order) && !partial_order->region()->output_ordering().empty(),
            "partial-key refusal fixture lost its unqualified declared order");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{partial_order,{{partial_order->region()->children()[0],identity_final,{}}}});},
            "consumer ordering requires");
        rejects([&]{backend->sort(test::native_rdd::make<e::SortExec>(identity_node->sort_order(),false,identity_final->region()),identity_final);},
            "Project/Filter consumers only");
        rejects([&]{backend->limit(test::native_rdd::make<e::GlobalLimitExec>(3,identity_final->region()),identity_final);},
            "Project/Filter consumers only");
        for(const auto bounds:std::vector<std::pair<int32_t,int32_t>>{{0,0},{2,2},{2,3},{3,-1}})
            rejects([&]{backend->take_ordered(test::native_rdd::make<e::TakeOrderedAndProjectExec>(bounds.first,
                c::SortOrder::Ordering{first},e::TakeOrderedAndProjectExec::NamedList{columns[1]},scan,bounds.second),source);},"bounds");
        auto collect=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(backend->collect_limit(test::native_rdd::make<e::CollectLimitExec>(4,scan),source));
        rejects([&]{backend->take_ordered(test::native_rdd::make<e::TakeOrderedAndProjectExec>(3,c::SortOrder::Ordering{first},
            e::TakeOrderedAndProjectExec::NamedList{columns[1]},collect->region()),collect);},"fixed-source unary chain");
        // Old ordinary/Collect output contracts still equal their actual PP output.
        check(native_rdd_output_layout(source)->business_attributes().size()==source->region()->output().size() &&
            native_rdd_output_layout(collect)->business_attributes().size()==collect->region()->output().size(),
            "TakeOrdered weakened ordinary output contracts");
    });
    heap.collect();heap.close();
}
}
int main(){try{
    auto root=util::ThreadContext::bind_root();std::string pattern=(fs::temp_directory_path()/"cspark-take-ordered-XXXXXX").string();
    if(!mkdtemp(pattern.data()))throw std::runtime_error("TakeOrdered fixture directory");const fs::path directory=pattern;
    DuckDBExecutor writer((directory/"writer").string());auto first=directory/"a.parquet",second=directory/"b.parquet";
    writer.query("COPY (SELECT i::BIGINT k,i::BIGINT v FROM range(17)t(i)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT i::BIGINT k,NULL::BIGINT v FROM range(4)t(i)) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    try { exercise(discover_parquet_table({first,second}),directory); }
    catch(...) { std::cerr<<"TakeOrdered fixture retained: "<<directory<<'\n';throw; }
    std::error_code error;fs::remove_all(directory,error);
    std::cout<<"Native TakeOrdered internal RDD phase contracts passed\n";
}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
