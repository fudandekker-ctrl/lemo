#include "lemo/catalyst/expressions/native_integer_series.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/spark_task/scan.hpp"
#include "native_rdd_compile_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/spark_task/empty_relation.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/spark_task/input.hpp"
#include "lemo/spark_task/scan.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/rdd/dependency.hpp"
#include <unordered_set>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <limits>
#include <numeric>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
using namespace native_rdd_compile_detail;
namespace native_rdd_compile_detail {
NativeRDDCompiledRegion compile_union_identity(const NativeUnionPlanningRDD &rdd,std::optional<size_t> branch,
        const std::optional<StorageSchema> &storage_schema) {
    rdd.validate();
    const auto parents = rdd.parents();
    require(!branch || *branch<parents.size(),"native Union branch occurrence is outside its actual parent domain");
    if (parents.empty()) {
        auto layout=prepare_native_rdd_output_layout(rdd.self(),storage_schema);
        auto session=rdd.planning_services()->open_compile_session();require(bool(session),"empty Union compile session unavailable");
        auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
        NativeLogicalPlan plan;plan.root=compile_native_empty_output(rdd.region()->output(),binder->GenerateTableIndex());
        const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
        for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
        auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{},layout->storage_schema());
        return {std::move(checked),0,{},std::move(layout)};
    }
    const auto &input=branch?*parents[*branch]:static_cast<const NativeBatchPlanningRDD &>(rdd);
    const auto input_layout=prepare_native_rdd_output_layout(input.self());
    input_layout->validate_owner(input);
    auto layout=(prepare_native_rdd_output_layout(rdd.self(),storage_schema));
    const auto output=rdd.region()->output();
    require(input_layout->business_attributes().size()==output.size(),"native Union actual positional input width changed");
    NativeTaskSource source;source.port=1;
    source.identity=branch?"__native_union_branch_"+std::to_string(*branch)+"_input":"__native_union_common_input";
    source.schema=input_layout->storage_schema();
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native Union compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    auto child=compile_native_boundary_input(connection,input_layout->business_attributes(),source,*binder,NativeInputProjection::columns(input_layout->business_to_storage()));
    child->ResolveOperatorTypes();const auto columns=child->GetColumnBindings();
    d::vector<d::unique_ptr<d::Expression>> expressions;
    for(size_t i=0;i<output.size();++i) {
        require(child->types[i].EqualsIncludingCollation(output[i]->data_type()),
            "native Union branch input requires the actual aligned output type");
        expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(output[i]->data_type(),columns[i]));
    }
    auto project=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(expressions));
    project->children.push_back(std::move(child));project->ResolveOperatorTypes();plan.root=std::move(project);
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{source},layout->storage_schema());
    return {std::move(checked),1,{{branch?uint32_t(*branch):0,1}},std::move(layout)};
}
} // namespace native_rdd_compile_detail

NativeRDDCompiledRegion compile_native_union_branch(const NativeUnionPlanningRDD &rdd,size_t branch,
        const std::optional<StorageSchema> &storage_schema) {
    return compile_union_identity(rdd,branch,storage_schema);
}

NativeRDDCompiledRegion compile_native_union_concat(const NativeUnionPlanningRDD &rdd,const std::optional<StorageSchema> &storage_schema) {
    return compile_union_identity(rdd,{},storage_schema);
}

namespace native_rdd_compile_detail {
const NativeCoalescedPlanningRDD *find_native_coalesced_input(const NativeBatchPlanningRDD &root) {
    // Locate first. Unrelated existing Sort/Limit chains keep their original
    // compilation paths; their non-P/F nodes are not rejected by this helper.
    const NativeBatchPlanningRDD *current=&root;
    std::vector<const NativeNarrowPlanningRDD *> prefix;
    while(const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(current)) {
        // Partition-sensitive consumers own a separate Task cutoff. Never move
        // LocalLimit or Sort through a Union occurrence or a Coalesce group.
        if (!::lemo::is_native_projection(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::FilterExec>(narrow->region())) return nullptr;
        prefix.push_back(narrow);current=(narrow->parent() ? &*narrow->parent() : nullptr);
    }
    const auto coalesced=dynamic_cast<const NativeCoalescedPlanningRDD *>(current);
    if(!coalesced)return nullptr;
    coalesced->validate();
    const auto parts=coalesced->partitions();
    for(const auto narrow:prefix) {
        const auto node=narrow->region();const auto &parent=narrow->parent();
        require((bool(::lemo::is_native_projection(node)) ||
            bool(e::CurrentAccess::get().cast<const e::FilterExec>(node))) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "native Coalesce supports actual Project/Filter consumers only");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "native Coalesce requires deterministic Project/Filter consumers");
        require(narrow->services()==coalesced->services() && narrow->context()==coalesced->context() &&
            parent->services()==coalesced->services() && parent->context()==coalesced->context() &&
            node->children().size()==1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(),parent->region()->output()),
            "native Coalesce consumer lost its actual same-query physical child");
        if (const auto filter = e::CurrentAccess::get().cast<const e::FilterExec>(node))
            qualify_native_filter_nullability(*filter, *parent);
        const auto deps=narrow->dependencies();
        const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
        require(dependency && dependency->rdd()==parent->native_core() && *narrow->partitions()==*parts && *parent->partitions()==*parts,
            "native Coalesce consumer lost its actual one-to-one partition domain");
        for(size_t i=0;i<parts->size();++i)
            require(dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native Coalesce consumer changed its actual partition index");
    }
    return coalesced;
}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
const NativeUnionPlanningRDD *find_native_union_input(const NativeBatchPlanningRDD &root) {
    // Locate first. Unrelated existing Sort/Limit chains keep their original
    // compilation paths; their non-P/F nodes are not rejected by this helper.
    const NativeBatchPlanningRDD *current=&root;
    std::vector<const NativeNarrowPlanningRDD *> prefix;
    while(const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(current)) {
        // Partition-sensitive consumers own a separate Task cutoff. Never move
        // LocalLimit or Sort through a Union occurrence or a Coalesce group.
        if (!::lemo::is_native_projection(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::FilterExec>(narrow->region())) return nullptr;
        prefix.push_back(narrow);current=(narrow->parent() ? &*narrow->parent() : nullptr);
    }
    const auto union_rdd=dynamic_cast<const NativeUnionPlanningRDD *>(current);
    if(!union_rdd)return nullptr;
    union_rdd->validate();
    const auto parts=union_rdd->partitions();
    for(const auto narrow:prefix) {
        const auto node=narrow->region();const auto &parent=narrow->parent();
        require((bool(::lemo::is_native_projection(node)) ||
            bool(e::CurrentAccess::get().cast<const e::FilterExec>(node))) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "native Union supports actual Project/Filter consumers only");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "native Union requires deterministic Project/Filter consumers");
        require(narrow->services()==union_rdd->services() && narrow->context()==union_rdd->context() &&
            parent->services()==union_rdd->services() && parent->context()==union_rdd->context() &&
            node->children().size()==1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(),parent->region()->output()),
            "native Union consumer lost its actual same-query physical child");
        if (const auto filter = e::CurrentAccess::get().cast<const e::FilterExec>(node))
            qualify_native_filter_nullability(*filter, *parent);
        const auto deps=narrow->dependencies();
        const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
        require(dependency && dependency->rdd()==parent->native_core() && *narrow->partitions()==*parts && *parent->partitions()==*parts,
            "native Union consumer lost its actual one-to-one partition domain");
        for(size_t i=0;i<parts->size();++i)
            require(dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native Union consumer changed its actual partition index");
    }
    return union_rdd;
}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
const NativeWindowPlanningRDD *find_native_window_input(const NativeBatchPlanningRDD &root) {
    // Only pure P/F shares the complete Window cutoff. Sort, Limit and Expand
    // compose their own checked region with their actual computed input.
    const NativeBatchPlanningRDD *current=&root;
    std::vector<const NativeNarrowPlanningRDD *> prefix;
    while(const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(current)) {
        const auto node=narrow->region();
        auto access = e::CurrentAccess::get();
        if (access.cast<const e::SortExec>(node) || access.cast<const e::BaseLimitExec>(node) ||
                access.cast<const e::ExpandExec>(node)) return nullptr;
        if (const auto generate = access.cast<const e::GenerateExec>(node)) {
            const auto series = access.cast<const c::NativeIntegerSeriesGenerator>(generate->generator());
            if (series && series->project_set()) return nullptr;
        }
        prefix.push_back(narrow);current=(narrow->parent() ? &*narrow->parent() : nullptr);
    }
    const auto window_rdd=dynamic_cast<const NativeWindowPlanningRDD *>(current);
    if(!window_rdd)return nullptr;
    window_rdd->validate();
    const auto parts=window_rdd->partitions();
    require(!parts->empty() && parts->size()==size_t(window_rdd->get_num_partitions()),
        "native Window consumer requires its complete actual partition domain");
    for(const auto narrow:prefix) {
        const auto node=narrow->region();const auto &parent=narrow->parent();
        require((bool(::lemo::is_native_projection(node)) ||
            bool(e::CurrentAccess::get().cast<const e::FilterExec>(node))) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "native Window supports actual Project/Filter consumers only");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "native Window requires deterministic Project/Filter consumers");
        require(narrow->services()==window_rdd->services() && narrow->context()==window_rdd->context() &&
            parent->services()==window_rdd->services() && parent->context()==window_rdd->context() &&
            node->children().size()==1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(),parent->region()->output()),
            "native Window consumer lost its actual same-query physical child");
        if (const auto filter = e::CurrentAccess::get().cast<const e::FilterExec>(node))
            qualify_native_filter_nullability(*filter, *parent);
        const auto deps=narrow->dependencies();
        const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
        require(dependency && dependency->rdd()==parent->native_core() && *narrow->partitions()==*parts && *parent->partitions()==*parts,
            "native Window consumer lost its actual one-to-one partition domain");
        for(size_t i=0;i<parts->size();++i)
            require(dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native Window consumer changed its actual partition index");
    }
    return window_rdd;
}
} // namespace native_rdd_compile_detail

bool native_coalesced_source_input(const NativeCoalescedPlanningRDD &rdd) {
    auto current=rdd.parent();
    while (const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(current)) {
        if (!::lemo::is_native_projection(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::FilterExec>(narrow->region())) return false;
        for (const auto &expression:narrow->region()->expressions())
            if (!expression || !expression->deterministic()) return false;
        const auto deps=narrow->dependencies();
        if (deps->size()!=1 || !std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()) ||
            *narrow->partitions()!=*narrow->parent()->partitions()) return false;
        current=narrow->parent();
    }
    if (!e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(current) ||
        current->get_num_partitions()==0) return false;
    for (const auto &part:*current->partitions())
        if (!rdd.parent()->preferred_locations(*part).empty() || !current->preferred_locations(*part).empty()) return false;
    return true;
}

static NativeRDDCompiledRegion compile_validated_coalesced_output(const NativeCoalescedPlanningRDD &rdd,
        const std::optional<StorageSchema> &storage_schema) {
    auto layout=prepare_native_rdd_output_layout(rdd.self(),storage_schema);
    auto session=rdd.planning_services()->open_compile_session();
    require(bool(session),"native Coalesce compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;std::vector<NativeTaskSource> sources;
    if (rdd.parent()->get_num_partitions()==0) {
        plan.root=compile_native_empty_output(rdd.region()->output(),binder->GenerateTableIndex());
    } else {
        const auto input=prepare_native_rdd_output_layout(rdd.parent());
        input->validate_owner(*rdd.parent());
        NativeTaskSource source;source.port=1;source.identity="__native_coalesced_input";
        source.schema=input->storage_schema();
        plan.root=compile_native_boundary_input(connection,input->business_attributes(),source,*binder,
            NativeInputProjection::columns(input->business_to_storage()));
        sources.push_back(std::move(source));
    }
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    const bool inputless=sources.empty();
    auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),std::move(sources),layout->storage_schema());
    return {std::move(checked),inputless?0U:1U,inputless?std::vector<NativeRDDTaskPortBinding>{}:std::vector<NativeRDDTaskPortBinding>{{0,1}},std::move(layout)};
}

NativeRDDCompiledRegion compile_native_coalesced_output(const NativeCoalescedPlanningRDD &rdd,
        const std::optional<StorageSchema> &storage_schema) {
    rdd.validate();
    return compile_validated_coalesced_output(rdd, storage_schema);
}

std::optional<NativeRDDCompiledRegion> native_rdd_compile_detail::try_compile_coalesced_region(
        const NativeBatchPlanningRDD &rdd, const std::optional<StorageSchema> &storage_schema) {
    // The lookup also validates the coalesced owner and its consumer chain.
    const auto coalesced = find_native_coalesced_input(rdd);
    if (!coalesced) return std::nullopt;
    if (!native_coalesced_source_input(*coalesced)) {
        require(&rdd==coalesced,"computed Coalesce consumers require their actual explicit cutoff");
        return compile_validated_coalesced_output(*coalesced, storage_schema);
    }
    // Only nodes from the final root's clone are used as compiler cutoffs.
    // Equal nodes in parent RDD clones must never replace their identities.
    auto cutoff=rdd.region();const NativeBatchPlanningRDD *current=&rdd;
    while(current!=coalesced) {
        const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(current);
        require(narrow && cutoff->children().size()==1 && cutoff->fast_equals(*current->region()) &&
            same_attributes(cutoff->output(),current->region()->output()),
            "native Coalesce consumer differs from the actual whole-root tree");
        cutoff=cutoff->children()[0];current=(narrow->parent() ? &*narrow->parent() : nullptr);
    }
    require(bool(e::CurrentAccess::get().cast<const e::CoalesceExec>(cutoff)) && cutoff->children().size()==1 &&
        cutoff->fast_equals(*coalesced->region()) && same_attributes(cutoff->output(),coalesced->region()->output()),
        "native Coalesce whole-root cutoff differs from its actual owner");
    const auto scan=e::CurrentAccess::get().cast<const e::datasources::v2::BatchScanExec>(rdd.input_boundary());
    const auto &source_rdd=coalesced->source_rdd();
    require(scan && scan->fast_equals(*source_rdd->region()) &&
        same_attributes(scan->output(),source_rdd->region()->output()),"native Coalesce lost its actual source cutoff");
    NativeTaskSource source;source.port=1;source.identity=source_rdd->input()->table_name();
    source.schema=source_rdd->source_schema();
    const auto mapping=source_rdd->output_to_source_column();
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native Coalesce compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    std::vector<NativeTaskInputBinding> bindings{{scan,[&](d::Connection &target,const NativeTaskIndexAllocator &) {
        return compile_native_scan_input(target,*scan,source,*binder,mapping);
    }}};
    NativeTaskRegionOptions options;options.binder=binder.get();options.allocate_index=[&]{return binder->GenerateTableIndex();};
    NativeLogicalPlan plan;plan.root=compile_native_task_region(connection,cutoff->children()[0],bindings,options);
    if(&rdd!=coalesced) {
        std::vector<NativeTaskInputBinding> grouped{{cutoff,[&](d::Connection &,const NativeTaskIndexAllocator &) {
            return std::move(plan.root);
        }}};
        // The logical Coalesce only groups fixed inputs. The compiled subtree
        // keeps its genuine row-local pipeline and is consumed exactly once.
        plan.root=compile_native_task_region(connection,rdd.region(),grouped,options);
    }
    auto layout=(prepare_native_rdd_output_layout(rdd.self(),storage_schema));
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{source},layout->storage_schema());
    return NativeRDDCompiledRegion{std::move(checked),1,{{0,1}},std::move(layout)};
}

NativeRDDCompiledRegion compile_native_coalesced_region(const NativeBatchPlanningRDD &rdd,
        const std::optional<StorageSchema> &storage_schema) {
    auto compiled = try_compile_coalesced_region(rdd, storage_schema);
    require(compiled.has_value(), "native Coalesce compilation requires its actual grouped-source scope");
    return std::move(*compiled);
}

e::PlanningBorrow<const NativeCoalescedPlanningRDD> native_coalesced_input(const NativeBatchPlanningRDD &root) {
    const auto *found = find_native_coalesced_input(root);
    if (!found) return {};
    auto access = e::CurrentAccess::get(); return access.cast<const NativeCoalescedPlanningRDD>(found->self());
}

e::PlanningBorrow<const NativeUnionPlanningRDD> native_union_input(const NativeBatchPlanningRDD &root) {
    const auto *found = find_native_union_input(root);
    if (!found) return {};
    auto access = e::CurrentAccess::get(); return access.cast<const NativeUnionPlanningRDD>(found->self());
}

e::PlanningBorrow<const NativeWindowPlanningRDD> native_window_input(const NativeBatchPlanningRDD &root) {
    const auto *found = find_native_window_input(root);
    if (!found) return {};
    auto access = e::CurrentAccess::get(); return access.cast<const NativeWindowPlanningRDD>(found->self());
}

} // namespace lemo
