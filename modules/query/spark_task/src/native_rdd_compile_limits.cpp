#include "native_rdd_compile_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/spark_task/input.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include <unordered_set>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <limits>
#include <numeric>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
using namespace native_rdd_compile_detail;
namespace native_rdd_compile_detail {
NativeRDDCompiledRegion compile_take_ordered_phase(const NativeTakeOrderedPlanningRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema) {
    const auto actual=e::CurrentAccess::get().cast<const e::TakeOrderedAndProjectExec>(rdd.region());
    if(const auto input=find_native_partition_input(*rdd.parent())) {
        require(actual && selection.inputs.empty(), "source TopK cannot acquire an external cutoff");
        const auto &binding=*rdd.phase_binding();binding.validate(*actual,*rdd.parent());
        auto parent=compile_native_rdd_region(*rdd.parent());
        require(parent.ports.empty() && parent.computation->fragment().sources.empty(), "source TopK parent acquired external inputs");
        auto session=rdd.planning_services()->open_compile_session();require(bool(session),"source TopK compile session unavailable");
        auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
        auto plan=restore_native_task_plan(connection,parent.computation->fragment());
        connection.context->RunFunctionInTransaction([&] {
            plan=copy_native_logical_plan(*binder,plan);
        });
        if (actual->child()->output().empty()) {
            auto business = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), d::vector<d::unique_ptr<d::Expression>>{});
            business->children.push_back(std::move(plan.root));
            business->ResolveOperatorTypes();
            plan.root = std::move(business);
        }
        plan.root=compile_native_take_ordered(connection,binding,std::move(plan.root),binder->GenerateTableIndex());
        auto layout=prepare_native_rdd_output_layout(rdd.self(),storage_schema);
        const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;plan.names.clear();
        for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
        const bool parallel=input->get_num_partitions()>1;
        auto fragment=parallel?(e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(input)?
            serialize_native_range_input_fragment(connection,plan,*parent.computation->fragment().range_input,false,true,!binding.orders().empty()):
            serialize_native_collection_fragment(connection,plan,uint32_t(input->get_num_partitions()),false,true,!binding.orders().empty())):
            serialize_native_fragment(connection,plan);
        return {finalize_native_task_fragment(fragment,{},layout->storage_schema()),0,{},std::move(layout)};
    }
    require(actual && selection.inputs.size()==1 && selection.inputs[0].owner==rdd.parent() &&
        selection.inputs[0].boundary==rdd.region()->children()[0],"native TakeOrdered requires its exact actual phase input owner");
    const auto &input=selection.inputs[0];
    require(input.role==(e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner)?
        NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary),
        "native TakeOrdered requires its actual computed output input role");
    require(input.owner->context()==rdd.context() && input.owner->services()==rdd.services(),
        "native TakeOrdered cutoff belongs to another query");
    const auto &binding=*rdd.phase_binding();binding.validate(*actual,*rdd.parent());
    const auto prepared_input=prepare_native_rdd_input_layout(input);
    const auto &schema=prepared_input->storage_schema();binding.input_layout()->validate(*input.owner,schema);
    NativeTaskSource source;source.port=1;source.identity="__native_take_ordered_computed_input";source.schema=schema;
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native TakeOrdered compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,binding.input_layout()->business_attributes(),source,*binder,
        NativeInputProjection::columns(binding.input_layout()->business_to_storage()));
    plan.root=compile_native_take_ordered(connection,binding,std::move(plan.root),binder->GenerateTableIndex());
    const auto row_domain=retain_native_row_domains(plan.root,*binder);
    auto layout=(prepare_native_rdd_output_layout(rdd.self(),storage_schema));
    layout->validate_native(rdd,*plan.root,row_domain);plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    auto output=layout->storage_schema();for(const auto &field:output)plan.names.emplace_back(field.name);
    auto fragment=binding.orders().empty()?
        (binding.scope()==NativeTakeOrderedScope::Candidate?
            serialize_native_local_pipeline_fragment(connection,plan):serialize_native_fragment(connection,plan)):
        serialize_native_topn_fragment(connection,plan,binding.scope()==NativeTakeOrderedScope::Candidate?
            NativeTopNRole::Local:NativeTopNRole::Global);
    auto checked=finalize_native_task_fragment(fragment,{source},std::move(output));
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
NativeRDDCompiledRegion compile_take_ordered_shuffle(const NativeShuffledPlanningRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema) {
    require(rdd.take_ordered_origin() && selection.inputs.size()==1 && (selection.inputs[0].owner ? &*selection.inputs[0].owner : nullptr)==&rdd &&
        selection.inputs[0].boundary==rdd.region() && selection.inputs[0].role==NativeRDDRegionInputRole::Boundary,
        "native TakeOrdered Shuffle requires its exact actual read boundary");
    rdd.handle()->validate(rdd.dependency());
    auto layout=(prepare_native_rdd_output_layout(rdd.self(),storage_schema));
    layout->validate(rdd,rdd.input_schema());
    require(!selection.inputs[0].storage_schema || *selection.inputs[0].storage_schema==rdd.input_schema(),
        "native TakeOrdered Shuffle cannot replace its sealed producer schema");
    NativeTaskSource source;source.port=1;source.identity="__native_take_ordered_shuffle_input";source.schema=rdd.input_schema();
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native TakeOrdered Shuffle compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,layout->business_attributes(),source,*binder,
        NativeInputProjection::columns(layout->business_to_storage()));
    const auto row_domain=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,row_domain);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;auto output=layout->storage_schema();
    for(const auto &field:output)plan.names.emplace_back(field.name);
    auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{source},std::move(output));
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
NativeRDDCompiledRegion compile_collect_phase(const NativeCollectLimitPlanningRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema) {
    const auto node=e::CurrentAccess::get().cast<const e::CollectLimitExec>(rdd.region());
    if(const auto input=find_native_partition_input(*rdd.parent())) {
        require(node && selection.inputs.empty(), "source Collect cannot acquire an external cutoff");
        rdd.phase_binding()->validate(*node,*rdd.parent());
        auto parent=compile_native_rdd_region(*rdd.parent(),storage_schema);
        require(parent.ports.empty() && parent.computation->fragment().sources.empty(), "source Collect parent acquired external inputs");
        auto session=rdd.planning_services()->open_compile_session();
        require(bool(session), "source Collect compile session unavailable");
        auto &connection=session->connection();
        auto plan=restore_native_task_plan(connection,parent.computation->fragment());
        auto binder=d::Binder::CreateBinder(*connection.context);
        connection.context->RunFunctionInTransaction([&] {
            plan=copy_native_logical_plan(*binder,plan);
        });
        if (node->child()->output().empty()) {
            auto business = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), d::vector<d::unique_ptr<d::Expression>>{});
            business->children.push_back(std::move(plan.root));
            business->ResolveOperatorTypes();
            plan.root = std::move(business);
        }
        plan.root=compile_native_collect_limit(*rdd.phase_binding(),std::move(plan.root));
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
        auto layout=prepare_native_rdd_output_layout(rdd.self(),storage_schema);
        const auto proof=retain_native_row_domains(plan.root,*binder);
        layout->validate_native(rdd,*plan.root,proof);
        // Collect preserves the already authenticated complete positional layout.
        require(layout->storage_schema()==parent.output_layout->storage_schema(), "source Collect changed its parent storage layout");
        const bool sorted_input=parent.computation->fragment().format_version==80 || parent.computation->fragment().format_version==81;
        auto fragment=input->get_num_partitions()>1?
            (e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(input)?
                serialize_native_range_input_fragment(connection,plan,*parent.computation->fragment().range_input,false,true,false,sorted_input):
                serialize_native_collection_fragment(connection,plan,uint32_t(input->get_num_partitions()),false,true,false,sorted_input)):
            serialize_native_fragment(connection,plan);
        return {finalize_native_task_fragment(fragment,{},layout->storage_schema()),0,{},std::move(layout)};
    }
    require(node && selection.inputs.size()==1 && selection.inputs[0].owner==rdd.parent() &&
        selection.inputs[0].boundary==rdd.region()->children()[0],"native Collect requires its exact actual phase input owner");
    const auto &input=selection.inputs[0];
    require(input.role==(e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner)?
        NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary),
        "native Collect requires its actual computed output input role");
    require(input.owner->context()==rdd.context() && input.owner->services()==rdd.services(),"native Collect cutoff belongs to another query");
    rdd.phase_binding()->validate(*node,*rdd.parent());
    const auto prepared_input=prepare_native_rdd_input_layout(input);
    const auto &schema=prepared_input->storage_schema();
    rdd.phase_binding()->input_layout()->validate(*input.owner,schema);
    NativeTaskSource source;source.port=1;source.identity="__native_collect_computed_input";source.schema=schema;
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native Collect compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,input.owner->region()->output(),source,*binder,
        NativeInputProjection::columns(rdd.phase_binding()->input_layout()->business_to_storage()));
    plan.root=compile_native_collect_limit(*rdd.phase_binding(),std::move(plan.root));
    const auto row_domain=retain_native_row_domains(plan.root,*binder);
    auto layout=(prepare_native_rdd_output_layout(rdd.self(),storage_schema));
    layout->validate_native(rdd,*plan.root,row_domain);plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    auto output=layout->storage_schema();for(const auto &field:output)plan.names.emplace_back(field.name);
    auto fragment=rdd.phase_binding()->scope()==NativeCollectLimitScope::Candidate?
        serialize_native_local_pipeline_fragment(connection,plan):serialize_native_fragment(connection,plan);
    auto checked=finalize_native_task_fragment(fragment,{source},std::move(output));
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
} // namespace native_rdd_compile_detail

} // namespace lemo
