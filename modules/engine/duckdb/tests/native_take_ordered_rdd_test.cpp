#include "gtest_runner.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "native_rdd_fixture.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/executor/native_plan.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/dynamic_variable.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/execution/datasources/v2/batch_scan_exec.hpp"
#include "lemo/execution/datasources/v2/v2_scan_relation_push_down.hpp"
#include "lemo/catalyst/plans/logical/data_source_scan_relation.hpp"
#include "lemo/table/parquet.hpp"
#include <atomic>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <filesystem>
#include <iostream>
#include <unistd.h>
#include <cstdlib>
#include <exception>
namespace {
using namespace lemo;namespace c=catalyst;namespace e=execution;namespace d=duckdb;namespace fs=std::filesystem;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const std::string &text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("missing Limit refusal: "+text);}
struct Directory {
    fs::path path;
    Directory() {
        auto pattern=(fs::temp_directory_path()/"lemo-take-ordered-XXXXXX").string();
        std::vector<char> name(pattern.begin(),pattern.end());name.push_back('\0');
        const auto *created=::mkdtemp(name.data());
        if(!created)throw std::runtime_error("TakeOrdered fixture directory");
        path=created;
    }
    ~Directory() {
        if(std::uncaught_exceptions() || ::testing::Test::HasFailure()) {
            std::cerr<<"TakeOrdered fixture retained: "<<path<<'\n';return;
        }
        std::error_code error;fs::remove_all(path,error);
        if(error)ADD_FAILURE()<<"cannot remove TakeOrdered fixture "<<path<<": "<<error.message();
    }
};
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

void exercise(const TableDefinition &fixed,const fs::path &) {
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto thread_root=util::ThreadContext::bind_root();
        auto host=NativeSparkContext::create_native_safe([]{return util::CallSite{"TakeOrdered fixture","actual original internal RDD phases"};},
            NativeShuffleHostOptions(false,NoExternalDriverRegistration{},{}));
        auto services=Services::create(host);auto backend=test::native_rdd::backend(services);
        auto splits=Counter::create();auto scan=physical_scan(fixed,splits);scan->bind_rdd_backend(backend);
        const auto columns=scan->output();
        auto first=test::native_rdd::make<c::SortOrder>(columns.at(0),c::SortDirection::descending());
        auto second=test::native_rdd::make<c::SortOrder>(columns.at(1),c::SortDirection::ascending());
        // Drop the primary sort key and alias the other payload. Candidate must keep
        // BOTH original columns: using final PP.output here would lose the key.
        auto alias=test::native_rdd::make<c::Alias>(columns.at(1),"chosen");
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
        const auto frozen = candidate->phase_binding()->actual();
        check(frozen != node && frozen->child() != scan && shuffle->take_ordered_origin() == frozen &&
            final->phase_binding()->actual() == frozen, "TakeOrdered did not retain one detached plan per construction");
        check(candidate->region() != shuffle->region() && shuffle->region() != final->region() &&
            candidate->region() != final->region(), "TakeOrdered phases shared an execution root");
        for (const auto &region : {candidate->region(), shuffle->region(), final->region()})
            check(region != frozen && region->children()[0] == frozen->child(),
                "TakeOrdered execution root lost the detached child");
        check(candidate->phase_binding()->scope()==NativeTakeOrderedScope::Candidate &&
            candidate->phase_binding()->count()==std::optional<uint64_t>{5} && candidate->phase_binding()->skip()==0 &&
            final->phase_binding()->count()==std::optional<uint64_t>{3} && final->phase_binding()->skip()==2,
            "TakeOrdered candidate/final bounds normalized incorrectly");
        check(candidate->phase_binding()->input_ordinals()==std::vector<uint32_t>{0,1},"TakeOrdered actual key slots changed");
        const auto candidate_layout=prepare_native_rdd_output_layout(candidate),shuffle_layout=prepare_native_rdd_output_layout(shuffle),
            final_layout=prepare_native_rdd_output_layout(final);
        check(candidate_layout->business_attributes().size()==2 && shuffle_layout->business_attributes().size()==2 &&
            candidate_layout->business_attributes().at(0)->fast_equals(*columns.at(0)) &&
            candidate_layout->business_attributes().at(1)->fast_equals(*columns.at(1)) &&
            final_layout->business_attributes().size()==1 && final_layout->business_attributes().at(0)->fast_equals(*alias->to_attribute()),
            "TakeOrdered actual-phase output layout lost full Candidate payload/final project");
        check(candidate->phase_binding()->input_layout()->owner()==source && final->phase_binding()->input_layout()->owner()==shuffle &&
            final->phase_binding()->input_layout()->business_attributes().size()==2,
            "TakeOrdered input layout lost its actual producer");
        check(candidate->partitions() && source->partitions() && shuffle->dependency() && shuffle->handle() &&
            *candidate->partitions()==*source->partitions() && final->get_num_partitions()==1 &&
            shuffle->take_ordered_origin() && shuffle->take_ordered_origin()->fast_equals(*node) && !shuffle->collect_origin() &&
            dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()) &&
            shuffle->dependency()->rdd()==candidate->core(),"TakeOrdered actual dependency/partition domain differs");
        shuffle->handle()->validate(shuffle->dependency());
        auto local=compile_native_rdd_region(*candidate),merged=compile_native_rdd_region(*final),read=compile_native_rdd_region(*shuffle);
        check(local.computation && merged.computation && read.computation,"TakeOrdered compilation lost a phase computation");
        const auto &local_top=local.computation->fragment().topn;const auto &final_top=merged.computation->fragment().topn;
        check(local_top && local_top->role==NativeTopNRole::Local && local_top->limit==5 && local_top->offset==0 &&
            local.output_layout->business_attributes().size()==2 && local.computation->fragment().partitioning.scope==NativePartitionScope::RowLocal,
            "TakeOrdered Candidate omitted native complete-payload TopN");
        check(final_top && final_top->role==NativeTopNRole::Global && final_top->limit==3 && final_top->offset==2 &&
            merged.output_layout->business_attributes().size()==1 && merged.computation->fragment().partitioning.scope==NativePartitionScope::Single &&
            read.output_layout->business_attributes().size()==2,"TakeOrdered Final/read native scopes differ");
        Compile compile;auto restored_local=restore_native_task_plan(compile.connection(),local.computation->fragment());
        check(restored_local.root && restored_local.root->type==d::LogicalOperatorType::LOGICAL_TOP_N && restored_local.root->types.size()==2,
            "TakeOrdered Candidate evaluated final projection");
        auto restored_final=restore_native_task_plan(compile.connection(),merged.computation->fragment());
        check(restored_final.root && restored_final.root->type==d::LogicalOperatorType::LOGICAL_PROJECTION && restored_final.root->types.size()==1 &&
            restored_final.root->children.at(0)->type==d::LogicalOperatorType::LOGICAL_TOP_N,
            "TakeOrdered projection must be above final TopN/drop");
        auto foreign=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(scan));
        rejects([&]{candidate_layout->validate(*foreign,candidate_layout->storage_schema());},"actual RDD owner");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0],foreign,{},
            NativeRDDRegionInputRole::SourceComputationOutput}}});},"exact actual phase input owner");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0],source,{}}}});},"computed output input role");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{candidate,{{candidate->region()->children()[0]->clone(),source,{},
            NativeRDDRegionInputRole::SourceComputationOutput}}});},"exact actual phase input owner");
        auto one=discover_parquet_table({fixed.files.at(0)});auto single_scan=physical_scan(one,splits);
        auto single_source=test::native_rdd::cast<NativeDataSourcePlanningRDD>(backend->data_source(single_scan));
        auto single_key=test::native_rdd::make<c::SortOrder>(single_scan->output().at(0),c::SortDirection::ascending());
        // Reorder without aliases in the single-domain path as a separate shape.
        auto single_node=test::native_rdd::make<e::TakeOrderedAndProjectExec>(6,c::SortOrder::Ordering{single_key},
            e::TakeOrderedAndProjectExec::NamedList{single_scan->output().at(1),single_scan->output().at(0)},single_scan,1);
        auto single=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(single_node,single_source));
        check(single->parent()==single_source && single->phase_binding()->scope()==NativeTakeOrderedScope::Final &&
            compile_native_rdd_region(*single).computation,"single-domain TakeOrdered inserted Candidate/Shuffle");
        // The actual Final has completed selection/projection. A following local
        // computation binds its output, rather than traversing/recomputing TopK.
        auto upper_alias=test::native_rdd::make<c::Alias>(final->region()->output().at(0),"upper");
        auto upper=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(
            test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{upper_alias},final->region()),final));
        check(upper && upper->parent()==final && upper->region()->output_ordering().empty(),
            "ordinary Project lost its actual completed Final parent");
        const auto boundary=upper->region()->children()[0];
        const auto upper_selection=NativeRDDRegionSelection{upper,{{boundary,final,merged.output_layout->storage_schema()}}};
        const auto upper_compiled=compile_native_rdd_region(upper_selection);
        check(upper_compiled.computation && !upper_compiled.computation->fragment().topn && upper_compiled.output_layout->business_attributes().size()==1,
            "ordinary Final consumer retained an upstream TopN computation");
        Compile upper_restore;
        auto restored_upper=restore_native_task_plan(upper_restore.connection(),upper_compiled.computation->fragment());
        const auto no_topn=[&](const auto &self,const d::LogicalOperator &op)->bool {
            if(op.type==d::LogicalOperatorType::LOGICAL_TOP_N)return false;
            for(const auto &child:op.children)if(!self(self,*child))return false;
            return true;
        };
        check(restored_upper.root && no_topn(no_topn,*restored_upper.root),"Final cutoff recursively recompiled actual TopK");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{boundary->clone(),final,{}}}});},
            "actual owner/physical child occurrence");
        auto other_final=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(node,source));
        const auto other_frozen = other_final->phase_binding()->actual();
        check(other_frozen != frozen && other_frozen != node,
            "independent TakeOrdered construction must detach its own root");
        check(frozen->child() == source->region() && other_frozen->child() == source->region(),
            "TakeOrdered roots must retain the actual detached source region");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{boundary,other_final,{}}}});},
            "actual owner/physical child occurrence");
        auto foreign_backend=test::native_rdd::backend(Services::create(host));
        rejects([&]{foreign_backend->project(test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{upper_alias},
            final->region()),final);},"same-query parent RDD");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{boundary,final,{},
            NativeRDDRegionInputRole::SourceComputationOutput}}});},"selected immediate Sort/Aggregate/Limit parent");
        auto wrong_schema=merged.output_layout->storage_schema();wrong_schema.at(0).type={StorageTypeId::Boolean};
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{upper,{{boundary,final,wrong_schema}}});},
            "storage output type/nullability");
        // Candidate can even have an identity final project: identical PP output
        // attributes still do not authorize its incomplete partition-local rows.
        auto identity_node=test::native_rdd::make<e::TakeOrderedAndProjectExec>(5,c::SortOrder::Ordering{first,second},
            e::TakeOrderedAndProjectExec::NamedList{columns.at(0),columns.at(1)},scan,2);
        auto identity_final=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(identity_node,source));
        auto identity_shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(identity_final->parent());
        auto identity_candidate=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(identity_shuffle->parent());
        check(prepare_native_rdd_output_layout(identity_candidate)->business_attributes().size()==identity_candidate->region()->output().size(),
            "identity Candidate refusal fixture lost matching visible width");
        rejects([&]{backend->project(test::native_rdd::make<e::ProjectExec>(e::ProjectExec::NamedList{columns.at(0),columns.at(1)},
            identity_candidate->region()),identity_candidate);},"actual Final phase");
        const auto visible=identity_final->region()->output();
        auto ordered=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(test::native_rdd::make<e::ProjectExec>(
            e::ProjectExec::NamedList{test::native_rdd::make<c::Alias>(visible.at(1),"value"),
                test::native_rdd::make<c::Alias>(visible.at(0),"key"),test::native_rdd::make<c::Alias>(visible.at(0),"key_again")},
            identity_final->region()),identity_final));
        check(ordered && native_ordered_local_input_mapping(*ordered) && !ordered->region()->output_ordering().empty(),
            "qualified Final aliases lost their actual complete input ordering");
        const auto ordered_boundary=ordered->region()->children()[0];
        const auto ordered_compiled=compile_native_rdd_region(NativeRDDRegionSelection{ordered,{{ordered_boundary,identity_final,{},
            NativeRDDRegionInputRole::OrderedLocalInput}}});
        check(ordered_compiled.computation && !ordered_compiled.computation->fragment().topn &&
            ordered_compiled.computation->fragment().partitioning.scope==NativePartitionScope::RowLocal,
            "ordered Final consumer did not use its existing local codec");
        Compile ordered_restore;
        auto restored_ordered=restore_native_task_plan(ordered_restore.connection(),ordered_compiled.computation->fragment());
        // Native output naming/type projections wrap the actual consumer projection.
        // Selection must still be absent, and Order must precede every upper Project.
        check(bool(restored_ordered.root),"ordered Final consumer lost restored root");
        const auto *ordered_input=restored_ordered.root.get();size_t upper_projects=0;
        while(ordered_input->type==d::LogicalOperatorType::LOGICAL_PROJECTION && ordered_input->children.size()==1) {
            ++upper_projects;ordered_input=ordered_input->children.at(0).get();
        }
        const auto *restored_order=dynamic_cast<const d::LogicalOrder *>(ordered_input);
        check(upper_projects>0 && restored_order && restored_order->children.size()==1 &&
            restored_order->orders.size()==identity_node->sort_order().size() && no_topn(no_topn,*restored_ordered.root),
            ("ordered Final consumer did not restore order at its actual cutoff: "+restored_ordered.root->ToString()).c_str());
        const auto ordered_bindings=restored_order->children.at(0)->GetColumnBindings();
        const auto expected_orders=identity_node->sort_order();
        for(size_t i=0;i<restored_order->orders.size();++i) {
            const auto &actual_order=restored_order->orders.at(i);const auto &expected_order=expected_orders.at(i);
            const auto *reference=dynamic_cast<const d::BoundColumnRefExpression *>(actual_order.expression.get());
            check(reference && reference->Depth()==0 && reference->Binding()==ordered_bindings.at(i) &&
                actual_order.type==(expected_order->direction().is_ascending()?d::OrderType::ASCENDING:d::OrderType::DESCENDING) &&
                actual_order.null_order==(expected_order->null_ordering().is_nulls_first()?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST),
                "ordered Final consumer changed its actual input key/direction/NULL order");
        }
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{ordered,{{ordered_boundary,identity_final,{}}}});},
            "consumer ordering requires");
        auto refined=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->filter(test::native_rdd::make<e::FilterExec>(
            test::native_rdd::make<c::IsNotNull>(visible.at(1)),identity_final->region()),identity_final));
        check(bool(native_ordered_local_input_mapping(*refined)) && !refined->region()->output_ordering().empty() &&
            !refined->region()->output().at(1)->nullable(),
            "qualified Final cutoff filter retains ordering and proves non-null output");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{refined,{{refined->region()->children()[0],identity_final,{}}}});},
            "consumer ordering requires");
        (void)compile_native_rdd_region(NativeRDDRegionSelection{refined,{{refined->region()->children()[0],identity_final,
            prepare_native_rdd_output_schema(*identity_final),NativeRDDRegionInputRole::OrderedLocalInput}}});
        auto partial_order=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->project(test::native_rdd::make<e::ProjectExec>(
            e::ProjectExec::NamedList{visible.at(0)},identity_final->region()),identity_final));
        check(!native_ordered_local_input_mapping(*partial_order) && !partial_order->region()->output_ordering().empty(),
            "partial-key refusal fixture lost its unqualified declared order");
        rejects([&]{compile_native_rdd_region(NativeRDDRegionSelection{partial_order,{{partial_order->region()->children()[0],identity_final,{}}}});},
            "consumer ordering requires");
        auto after_topk_sort=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->sort(
            test::native_rdd::make<e::SortExec>(identity_node->sort_order(),false,identity_final->region()),identity_final));
        check(after_topk_sort && after_topk_sort->sort_binding() && compile_native_rdd_region(
            NativeRDDRegionSelection{after_topk_sort,{{after_topk_sort->region()->children()[0],identity_final,{}}}}).computation,
            "Sort did not consume actual Final TopK output");
        auto after_topk_limit=test::native_rdd::cast<NativeNarrowPlanningRDD>(backend->limit(
            test::native_rdd::make<e::GlobalLimitExec>(3,identity_final->region(),1),identity_final));
        check(after_topk_limit && after_topk_limit->limit_binding()->count()==std::optional<uint64_t>{2} &&
            compile_native_rdd_region(NativeRDDRegionSelection{after_topk_limit,
                {{after_topk_limit->region()->children()[0],identity_final,{}}}}).computation,
            "Limit did not consume ordered actual Final TopK output");
        // Spark takeOrdered(limit).drop(offset) is empty for either a zero
        // bound or an offset at/past that bound, without unsigned underflow.
        for(const auto bounds:std::vector<std::pair<int32_t,int32_t>>{{0,0},{2,2},{2,3}}) {
            auto empty=test::native_rdd::cast<NativeEmptyPlanningRDD>(backend->take_ordered(
                test::native_rdd::make<e::TakeOrderedAndProjectExec>(bounds.first,
                    c::SortOrder::Ordering{first},e::TakeOrderedAndProjectExec::NamedList{columns.at(1)},scan,bounds.second),source));
            check(empty && empty->get_num_partitions()==1 && empty->dependencies()->empty() &&
                compile_native_rdd_region(*empty).computation,"empty TopK bounds did not retain one independent empty partition");
        }
        rejects([&]{test::native_rdd::make<e::TakeOrderedAndProjectExec>(3,c::SortOrder::Ordering{first},
            e::TakeOrderedAndProjectExec::NamedList{columns.at(1)},scan,-1);},"bounds");
        auto collect=test::native_rdd::cast<NativeCollectLimitPlanningRDD>(backend->collect_limit(test::native_rdd::make<e::CollectLimitExec>(4,scan),source));
        auto after_collect=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(
            test::native_rdd::make<e::TakeOrderedAndProjectExec>(3,c::SortOrder::Ordering{first},
                e::TakeOrderedAndProjectExec::NamedList{columns.at(1)},collect->region()),collect));
        check(after_collect && after_collect->parent()==collect && compile_native_rdd_region(*after_collect).computation,
            "TopK did not consume the actual Collect computed output");
        auto unordered_node=test::native_rdd::make<e::TakeOrderedAndProjectExec>(5,
            c::SortOrder::Ordering{},e::TakeOrderedAndProjectExec::NamedList{columns.at(1)},scan,2);
        auto unordered_final=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(unordered_node,source));
        auto unordered_shuffle=test::native_rdd::cast<NativeShuffledPlanningRDD>(unordered_final->parent());
        auto unordered_candidate=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(unordered_shuffle->parent());
        const auto unordered_local=compile_native_rdd_region(*unordered_candidate);
        const auto unordered_global=compile_native_rdd_region(*unordered_final);
        check(unordered_candidate->phase_binding()->orders().empty() &&
            unordered_candidate->phase_binding()->count()==std::optional<uint64_t>{5} &&
            unordered_final->phase_binding()->count()==std::optional<uint64_t>{3} &&
            unordered_final->phase_binding()->skip()==2 && unordered_local.computation && unordered_global.computation &&
            !unordered_local.computation->fragment().topn && !unordered_global.computation->fragment().topn,
            "empty Ordering did not retain Candidate/Final native slice and final projection");
        for (const bool hash : {false, true}) {
            c::PartitioningPtr distribution=c::SinglePartition::instance();
            if (hash) distribution=test::native_rdd::make<c::HashPartitioning>(c::Expression::Children{columns.at(0)},1);
            auto exchange=test::native_rdd::make<e::exchange::ShuffleExchangeExec>(distribution,scan);
            auto reader=test::native_rdd::cast<NativeShuffledPlanningRDD>(backend->shuffle_exchange(exchange,source));
            auto after_exchange=test::native_rdd::cast<NativeTakeOrderedPlanningRDD>(backend->take_ordered(
                test::native_rdd::make<e::TakeOrderedAndProjectExec>(4,c::SortOrder::Ordering{first},
                    e::TakeOrderedAndProjectExec::NamedList{columns.at(1)},reader->region(),1),reader));
            check(after_exchange && after_exchange->parent()==reader && reader->get_num_partitions()==1 &&
                !reader->take_ordered_origin() && after_exchange->phase_binding()->count()==std::optional<uint64_t>{3} &&
                compile_native_rdd_region(*after_exchange).computation,
                "TopK rejected its actual ordinary Single/Hash1 computed child");
        }
        auto forged_origin=test::native_rdd::make<e::TakeOrderedAndProjectExec>(6,node->sort_order(),node->project_list(),scan,2);
        auto phase_session=services->open_compile_session();
        rejects([&]{test::native_rdd::make<NativeTakeOrderedBinding>(phase_session->connection(),forged_origin,
            NativeTakeOrderedScope::Final,shuffle);},"actual internal Single Shuffle");
        // An internal reader carrying the same visible identity output must
        // still belong to this Final; it cannot impersonate a completed TopK.
        auto identity_reader=test::native_rdd::cast<NativeShuffledPlanningRDD>(identity_final->parent());
        auto nested_wrong_origin=test::native_rdd::make<e::TakeOrderedAndProjectExec>(1,
            identity_node->sort_order(),identity_node->project_list(),identity_reader->region());
        rejects([&]{backend->take_ordered(nested_wrong_origin,identity_reader);},"actual internal Single Shuffle");
        // Cross-family internal readers are equally incomplete. Matching
        // width/identity never turns another phase's Candidate into its Final.
        auto collect_reader=test::native_rdd::cast<NativeShuffledPlanningRDD>(collect->parent());
        rejects([&]{backend->take_ordered(test::native_rdd::make<e::TakeOrderedAndProjectExec>(1,
            c::SortOrder::Ordering{first},e::TakeOrderedAndProjectExec::NamedList{columns.at(1)},collect_reader->region()),
            collect_reader);},"actual internal Single Shuffle");
        rejects([&]{backend->collect_limit(test::native_rdd::make<e::CollectLimitExec>(1,
            identity_reader->region()),identity_reader);},"actual internal Single Shuffle");
        // Old ordinary/Collect output contracts still equal their actual PP output.
        check(prepare_native_rdd_output_layout(source)->business_attributes().size()==source->region()->output().size() &&
            prepare_native_rdd_output_layout(collect)->business_attributes().size()==collect->region()->output().size(),
            "TakeOrdered weakened ordinary output contracts");
    });
    heap.collect();heap.close();
}
}

static int run_contract() {
try{
    lemo::test::initialize_planner_conf();
    auto root=util::ThreadContext::bind_root();
    Directory fixture;const auto &directory=fixture.path;
    DuckDBExecutor writer((directory/"writer").string());auto first=directory/"a.parquet",second=directory/"b.parquet";
    writer.query("COPY (SELECT i::BIGINT k,i::BIGINT v FROM range(17)t(i)) TO "+sql_string(first.string())+" (FORMAT PARQUET)");
    writer.query("COPY (SELECT i::BIGINT k,NULL::BIGINT v FROM range(4)t(i)) TO "+sql_string(second.string())+" (FORMAT PARQUET)");
    exercise(discover_parquet_table({first,second}),directory);
    std::cout<<"Native TakeOrdered internal RDD phase contracts passed\n";
}catch(const std::exception &error){ADD_FAILURE() <<error.what()<<'\n';return 1;}
    return 0;
}

TEST(NativeTakeOrderedRdd, TakeOrderedPartialAndFinalPhases) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
