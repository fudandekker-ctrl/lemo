#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/spark_task/metrics.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include <duckdb/planner/operator/logical_filter.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include "lemo/spark_task/tail.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/spark_task/expand.hpp"
#include "lemo/spark_task/empty_relation.hpp"

#include "lemo/spark_task/scan.hpp"
#include "lemo/spark_task/range.hpp"
#include "lemo/spark_task/local_table_scan.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/spark_task/input.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/fragment.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/task_backend/native_iterator.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/rdd/dependency.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include <unordered_set>
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include <limits>
#include <numeric>

#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression_iterator.hpp>

namespace lemo {
namespace e=execution; namespace c=catalyst; namespace d=duckdb;
namespace {
void require(bool value,const char *message) {if(!value)throw std::invalid_argument(message);}
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
bool same_native_output_slot(const NativeBatchPlanningRDD &owner, size_t left, size_t right) {
    if (left == right) return true;
    auto access = e::CurrentAccess::get();
    if (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(owner.self())) {
        if (const auto project = ::lemo::native_project_view(narrow->region())) {
            const auto projects = project->project_list();
            if (left >= projects.size() || right >= projects.size()) return false;
            const auto input_ordinal = [&](size_t position) {
                c::Expression::Ptr expression = projects[position];
                while (const auto alias = access.cast<const c::Alias>(expression)) expression = alias->child();
                const auto reference = access.cast<const c::AttributeReference>(expression);
                return reference ? c::AttributeSeq(project->child()->output()).index_of(reference->expr_id()) : -1;
            };
            const auto first = input_ordinal(left);
            return first >= 0 && first == input_ordinal(right);
        }
        if (access.cast<const e::FilterExec>(narrow->region()) ||
            access.cast<const e::SortExec>(narrow->region()) ||
            access.cast<const e::BaseLimitExec>(narrow->region()))
            return same_native_output_slot(*narrow->parent(), left, right);
    }
    if (const auto coalesced = access.cast<const NativeCoalescedPlanningRDD>(owner.self()))
        return same_native_output_slot(*coalesced->parent(), left, right);
    // Equal ExprIds do not prove equal values in independently produced slots
    // (for example Union common output or Expand projections).
    return false;
}
void qualify_native_filter_nullability(const e::FilterExec &filter, const NativeBatchPlanningRDD &parent) {
    const auto input = filter.child()->output(), output = filter.output();
    const c::AttributeSeq attributes(input);
    for (size_t i = 0; i < input.size(); ++i) {
        if (!input[i]->nullable() || output[i]->nullable()) continue;
        const auto first = attributes.index_of(input[i]->expr_id());
        require(first >= 0 && same_native_output_slot(parent, size_t(first), i),
            "native Filter cannot prove duplicate-ExprId nullable refinement for this ordinal");
    }
}
void qualify_take_ordered_final_output(const NativeTakeOrderedPlanningRDD &rdd) {
    const auto actual=e::CurrentAccess::get().cast<const e::TakeOrderedAndProjectExec>(rdd.region());
    require(actual && rdd.phase_binding() && rdd.phase_binding()->scope()==NativeTakeOrderedScope::Final,
        "native TopK computed output requires its actual Final phase");
    rdd.phase_binding()->validate(*actual,*rdd.parent());
    const auto layout=native_rdd_output_layout(rdd.self());
    layout->validate(rdd,native_rdd_task_output_schema(rdd));
    require(same_attributes(layout->business_attributes(),actual->output()),
        "native TopK Final output differs from its actual physical output");
}
bool same_key_reference(const c::Attribute &reference, const c::Attribute &input) {
    // FinishAnalysis removes SubqueryAlias nodes without rewriting reference
    // qualifiers. BindReferences resolves by ExprId, never qualifier text.
    // BindReferences takes nullability from the actual input; a conservative
    // nullable reference remains legal after InferFilters strengthens its input.
    // Reject an unsound non-NULL reference and seal actual input facts separately.
    if (input.nullable() && !reference.nullable()) return false;
    return reference.with_qualifier({})->with_nullability(input.nullable())->fast_equals(*input.with_qualifier({}));
}
bool inputless_empty_chain(const NativeBatchPlanningRDD &root) {
    auto current=root.self();
    while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(current)) {
        if(!::lemo::is_native_projection(narrow->region()) &&
           !e::CurrentAccess::get().cast<const e::FilterExec>(narrow->region()))return false;
        current=narrow->parent();
    }
    return bool(e::CurrentAccess::get().cast<const NativeEmptyPlanningRDD>(current)) ||
        (e::CurrentAccess::get().cast<const NativeLocalTablePlanningRDD>(current) && !current->get_num_partitions());
}
using Correspondence = std::vector<NativeRDDTaskInput>;
NativeBatchPlanningRDD::Ptr local_owner(const NativeBatchPlanningRDD &rdd) { return rdd.self(); }
void collect_correspondence(const e::PlanningBorrow<const NativeBatchPlanningRDD> &rdd, const e::SparkPlan::Ptr &node,
        Correspondence &result, bool leaves_only) {
    require(rdd && node && node->fast_equals(*rdd->region()) && same_attributes(node->output(),rdd->region()->output()),
        "native region boundary does not match its actual RDD/physical child identity");
    if (!leaves_only) result.push_back({node,rdd});
    if(const auto coalesced=e::CurrentAccess::get().cast<const NativeCoalescedPlanningRDD>(rdd)) {
        require(node->children().size()==1,"native Coalesce physical child arity differs");
        collect_correspondence(coalesced->parent(),node->children()[0],result,leaves_only);return;
    }
    if(const auto union_rdd=e::CurrentAccess::get().cast<const NativeUnionPlanningRDD>(rdd)) {
        require(node->children().size()==union_rdd->parents().size(),"native Union physical child arity differs");
        for(size_t i=0;i<union_rdd->parents().size();++i)
            collect_correspondence(union_rdd->parents()[i],node->children()[i],result,leaves_only);
        return;
    }
    if (const auto candidate=e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(rdd)) {
        candidate->validate();
        const auto reader=candidate->hash_reader();
        if(reader)collect_correspondence(candidate->parent(),node->children()[0],result,leaves_only);
        else result.push_back({node->children()[0],candidate->parent()});
        return;
    }
    if (const auto window=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(rdd)) {
        window->validate();
        if(window->window_binding()->hash_binding() && !e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(window->parent()))
            collect_correspondence(window->parent(),node->children()[0],result,leaves_only);
        else result.push_back({node->children()[0],window->parent()});
        return;
    }
    if (const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(rdd)) {
        result.push_back({node->children()[0],topk->parent()});return;
    }
    if (const auto tail=e::CurrentAccess::get().cast<const NativeCollectTailPlanningRDD>(rdd)) {
        result.push_back({node->children()[0],tail->parent()});return;
    }
    if (const auto collect=e::CurrentAccess::get().cast<const NativeCollectLimitPlanningRDD>(rdd)) {
        result.push_back({node->children()[0],collect->parent()});return;
    }
    if (e::CurrentAccess::get().cast<const NativeOneRowPlanningRDD>(rdd) || e::CurrentAccess::get().cast<const NativeEmptyPlanningRDD>(rdd) || e::CurrentAccess::get().cast<const NativeLocalTablePlanningRDD>(rdd) || e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(rdd)) return;
    if (e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(rdd) || e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(rdd)) {
        if (leaves_only) result.push_back({node,rdd});return;
    }
    if (const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(rdd)) {
        require(node->children().size()==1,"native aggregate physical child arity differs");
        collect_correspondence(aggregate->parent(),node->children()[0],result,leaves_only);return;
    }
    if (const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(rdd)) {
        require(node->children().size()==1,"native narrow physical child arity differs");
        collect_correspondence(narrow->parent(),node->children()[0],result,leaves_only);return;
    }
    if (const auto cartesian=e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(rdd)) {
        require(node->children().size()==2,"Cartesian physical child arity differs");
        result.push_back({node->children()[0],cartesian->input(0)});
        result.push_back({node->children()[1],cartesian->input(1)});return;
    }
    if (const auto join=e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(rdd)) {
        join->validate();
        result.push_back({node->children()[0],join->logical_input(false)});
        result.push_back({node->children()[1],join->logical_input(true)});return;
    }
    if (const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(rdd)) {
        require(node->children().size()==2,"native Join physical child arity differs");
        collect_correspondence(join->left_input(),node->children()[0],result,leaves_only);
        collect_correspondence(join->right_input(),node->children()[1],result,leaves_only);return;
    }
    throw std::invalid_argument("native region contains an unknown RDD role");
}
}
std::vector<NativeRDDTaskInput> NativeBatchPlanningRDD::task_inputs() const {
    if(find_native_partition_input(*this))return {};
    Correspondence result;collect_correspondence(local_owner(*this),region(),result,true);return result;
}
Schema native_rdd_task_output_schema(const NativeBatchPlanningRDD &rdd,const std::optional<Schema> &storage_schema) {
    return native_rdd_output_layout(rdd.self(),storage_schema)->storage_schema();
}
namespace {
NativeRDDCompiledRegion compile_union_identity(const NativeUnionPlanningRDD &rdd,std::optional<size_t> branch,
        const std::optional<Schema> &storage_schema) {
    rdd.validate();
    require(!branch || *branch<rdd.parents().size(),"native Union branch occurrence is outside its actual parent domain");
    if (rdd.parents().empty()) {
        auto layout=native_rdd_output_layout(rdd.self(),storage_schema);
        auto session=rdd.planning_services()->open_compile_session();require(bool(session),"empty Union compile session unavailable");
        auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
        NativeLogicalPlan plan;plan.root=compile_native_empty_output(rdd.region()->output(),binder->GenerateTableIndex());
        const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
        for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
        auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{},layout->storage_schema());
        return {std::move(checked),0,{},std::move(layout)};
    }
    const auto &input=branch?*rdd.parents()[*branch]:static_cast<const NativeBatchPlanningRDD &>(rdd);
    const auto input_layout=native_rdd_output_layout(input.self());
    input_layout->validate(input,native_rdd_task_output_schema(input));
    auto layout=(native_rdd_output_layout(rdd.self(),storage_schema));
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
}
NativeRDDCompiledRegion compile_native_union_branch(const NativeUnionPlanningRDD &rdd,size_t branch,
        const std::optional<Schema> &storage_schema) {
    return compile_union_identity(rdd,branch,storage_schema);
}
NativeRDDCompiledRegion compile_native_union_concat(const NativeUnionPlanningRDD &rdd,const std::optional<Schema> &storage_schema) {
    return compile_union_identity(rdd,{},storage_schema);
}
static const NativeCoalescedPlanningRDD *find_native_coalesced_input(const NativeBatchPlanningRDD &root) {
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
static const NativeUnionPlanningRDD *find_native_union_input(const NativeBatchPlanningRDD &root) {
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
static const NativeWindowPlanningRDD *find_native_window_input(const NativeBatchPlanningRDD &root) {
    // Locate first. Unrelated existing Sort/Limit chains keep their original
    // compilation paths; their non-P/F nodes are not rejected by this helper.
    const NativeBatchPlanningRDD *current=&root;
    std::vector<const NativeNarrowPlanningRDD *> prefix;
    while(const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(current)) {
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
NativeRDDCompiledRegion compile_native_coalesced_output(const NativeCoalescedPlanningRDD &rdd,
        const std::optional<Schema> &storage_schema) {
    rdd.validate();
    auto layout=native_rdd_output_layout(rdd.self(),storage_schema);
    auto session=rdd.planning_services()->open_compile_session();
    require(bool(session),"native Coalesce compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;std::vector<NativeTaskSource> sources;
    if (rdd.parent()->get_num_partitions()==0) {
        plan.root=compile_native_empty_output(rdd.region()->output(),binder->GenerateTableIndex());
    } else {
        const auto input=native_rdd_output_layout(rdd.parent());
        input->validate(*rdd.parent(),native_rdd_task_output_schema(*rdd.parent()));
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
NativeRDDCompiledRegion compile_native_coalesced_region(const NativeBatchPlanningRDD &rdd,
        const std::optional<Schema> &storage_schema) {
    const auto coalesced=find_native_coalesced_input(rdd);
    if (coalesced && !native_coalesced_source_input(*coalesced)) {
        require(&rdd==coalesced,"computed Coalesce consumers require their actual explicit cutoff");
        return compile_native_coalesced_output(*coalesced,storage_schema);
    }
    require(coalesced,"native Coalesce compilation requires its actual grouped-source scope");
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
    source.schema=source_rdd->input()->definition().schema;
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
    auto layout=(native_rdd_output_layout(rdd.self(),storage_schema));
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{source},layout->storage_schema());
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
NativeRDDCompiledRegion compile_native_expand_body(const NativeNarrowPlanningRDD &rdd,
        const Schema &input_storage, const std::optional<Schema> &output_storage) {
    auto access = e::CurrentAccess::get();
    const auto actual = access.cast<const e::ExpandExec>(rdd.region());
    require(actual && rdd.parent(), "Expand body requires its actual unary RDD owner");
    NativeNarrowPlanningRDD::validate_input(rdd.region(), rdd.parent(), {}, {}, rdd.services(), rdd.context());
    auto input_layout = native_rdd_output_layout(rdd.parent(), input_storage);
    input_layout->validate(*rdd.parent(), input_storage);
    NativeTaskSource source; source.port = 1; source.identity = "__native_expand_seed_output";
    source.schema = input_storage;
    auto session = rdd.planning_services()->open_compile_session();
    require(bool(session), "Expand body compile session unavailable");
    auto &connection = session->connection(); auto binder = d::Binder::CreateBinder(*connection.context);
    const auto input = [&] {
        return compile_native_boundary_input(connection, actual->child()->output(), source, *binder,
            NativeInputProjection::columns(input_layout->business_to_storage()));
    };
    NativeLogicalPlan plan; NativeRDDOutputLayout::Ptr layout; Schema output;
    if (actual->output().empty()) {
        // Only the ordinary zero-business consumer may certify its public layout.
        output = native_rdd_task_output_schema(rdd, output_storage);
        const auto unnest = binder->GenerateTableIndex(), projection = binder->GenerateTableIndex();
        plan.root = compile_native_expand_row_witness(connection, *actual, input(), unnest,
            projection, binder->GenerateTableIndex());
    } else {
        NativeTaskRegionOptions options;options.binder=binder.get(); options.allocate_index = [&] { return binder->GenerateTableIndex(); };
        NativeTaskInputBinding binding{actual->child(), [&](d::Connection &, const NativeTaskIndexAllocator &) { return input(); }};
        plan.root = compile_native_task_region(connection, rdd.region(), {binding}, options);
        layout = native_rdd_output_layout(rdd.self(), output_storage);
        const auto proof = retain_native_row_domains(plan.root, *binder);
        layout->validate_native(rdd, *plan.root, proof); output = layout->storage_schema();
    }
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    for (const auto &field : output) plan.names.emplace_back(field.name);
    auto checked = finalize_native_task_fragment(serialize_native_expand_fragment(connection, plan), {source}, output);
    return {std::move(checked), 1, {{0, 1}}, std::move(layout)};
}
NativeRDDCompiledRegion compile_native_expand_output(const NativeNarrowPlanningRDD &rdd,
        const std::optional<Schema> &output_storage) {
    const auto actual = e::CurrentAccess::get().cast<const e::ExpandExec>(rdd.region());
    require(actual && actual->output().empty(), "Expand row-domain output requires its actual zero-business owner");
    auto layout = native_rdd_output_layout(rdd.self(), output_storage);
    NativeTaskSource source; source.port = 1; source.identity = "__native_expand_private_marker";
    source.schema = native_rdd_task_output_schema(rdd);
    auto session = rdd.planning_services()->open_compile_session();
    require(bool(session), "Expand row-domain compile session unavailable");
    auto &connection = session->connection(); auto binder = d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root = compile_native_boundary_input(connection, actual->output(), source, *binder, NativeInputProjection::columns({}));
    const auto proof = retain_native_row_domains(plan.root, *binder); layout->validate_native(rdd, *plan.root, proof);
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    for (const auto &field : layout->storage_schema()) plan.names.emplace_back(field.name);
    auto checked = finalize_native_task_fragment(serialize_native_fragment(connection, plan), {source}, layout->storage_schema());
    return {std::move(checked), 1, {{0, 1}}, std::move(layout)};
}
namespace {
bool has_local_expand(const NativeBatchPlanningRDD &root) {
    auto current = root.self();
    while (const auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(current)) {
        if (e::CurrentAccess::get().cast<const e::ExpandExec>(narrow->region())) return true;
        if (!::lemo::is_native_projection(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::FilterExec>(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()) &&
            !e::CurrentAccess::get().cast<const e::BaseLimitExec>(narrow->region())) return false;
        current = narrow->parent();
    }
    return false;
}
NativeRDDCompiledRegion compose_expand_output(NativeRDDCompiledRegion producer, NativeRDDCompiledRegion consumer) {
    NativeTaskRegion region; std::vector<std::shared_ptr<const TaskComputationBase>> children;
    uint32_t input_node = 1; const auto &fragment = producer.computation->fragment();
    if (const auto existing = producer.computation->region()) {
        region = *existing;
        require(region.outputs.size() == 1 && region.outputs[0].port == 0, "Expand requires one complete producer output");
        input_node = region.outputs[0].node; children = producer.computation->children();
    } else {
        NativeExecutionRegionNode node; node.identity = 1; node.fragment = fragment;
        for (const auto &source : fragment.sources) node.inputs.push_back({source.port, 0, source.port, {}});
        if (fragment.range_input || fragment.collection_partitions) {
            require(fragment.sources.empty(), "Expand source recipe cannot acquire external inputs");
            region.version = 4; node.partition_id = 0; node.computation_identity = 1;
        }
        region.nodes.push_back(std::move(node)); children.push_back(producer.computation);
    }
    const auto &output = consumer.computation->fragment();
    require(!consumer.computation->region() && output.sources.size() == 1 && output.sources[0].schema == fragment.output_schema,
        "Expand consumer must read its exact complete producer schema");
    const auto identity = uint32_t(region.nodes.size() + 1);
    region.nodes.push_back({identity, output, {{output.sources[0].port, input_node, 0, {}}}});
    region.outputs = {{0, identity}}; children.push_back(consumer.computation);
    auto checked = make_native_region_base(std::move(region), fragment.sources, std::move(children));
    return {std::move(checked), producer.source_port, std::move(producer.ports), std::move(consumer.output_layout)};
}
} // namespace
NativeRDDCompiledRegion compile_native_rdd_region(const NativeBatchPlanningRDD &rdd, const std::optional<Schema> &storage_schema) {
    const auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(rdd.self());
    if (narrow && has_local_expand(rdd)) {
        if (!rdd.get_num_partitions())
            return compile_native_rdd_region(NativeRDDRegionSelection{rdd.self(), {}}, storage_schema);
        auto producer = compile_native_rdd_region(*narrow->parent());
        if (e::CurrentAccess::get().cast<const e::ExpandExec>(rdd.region())) {
            auto body = compile_native_expand_body(*narrow, producer.output_layout->storage_schema(), storage_schema);
            auto result = compose_expand_output(std::move(producer), std::move(body));
            if (rdd.region()->output().empty())
                result = compose_expand_output(std::move(result), compile_native_expand_output(*narrow, storage_schema));
            return result;
        }
        NativeRDDRegionSelection selection{rdd.self(), {{rdd.region()->children()[0], narrow->parent(),
            producer.output_layout->storage_schema()}}};
        if (native_ordered_local_input_mapping(*narrow))
            selection.inputs[0].role = NativeRDDRegionInputRole::OrderedLocalInput;
        return compose_expand_output(std::move(producer), compile_native_rdd_region(selection, storage_schema));
    }
    const auto aggregate = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(rdd.self());
    if (aggregate && aggregate->phase_binding()->phase() == c::AggregateMode::Partial &&
            has_local_expand(*aggregate->parent())) {
        auto producer = compile_native_rdd_region(*aggregate->parent());
        NativeRDDRegionSelection selected{rdd.self(), {{rdd.region()->children()[0], aggregate->parent(),
            producer.output_layout->storage_schema()}}};
        return compose_expand_output(std::move(producer), compile_native_rdd_region(selected, storage_schema));
    }
    if(find_native_coalesced_input(rdd))
        return compile_native_coalesced_region(rdd,storage_schema);
    if(const auto union_rdd=find_native_union_input(rdd))
        require(&rdd==union_rdd,"native Union consumer compilation requires its actual Union computed cutoff");
    if(const auto window_rdd=find_native_window_input(rdd))
        require(&rdd==window_rdd,"native Window consumer compilation requires its actual Window computed cutoff");
    NativeRDDRegionSelection selection;selection.root=local_owner(rdd);
    for (const auto &input:rdd.task_inputs()) selection.inputs.push_back({input.boundary,input.owner,
        dynamic_cast<const NativeWindowPlanningRDD *>(&rdd)?std::optional<Schema>(native_rdd_task_output_schema(*input.owner)):std::optional<Schema>{},
        (dynamic_cast<const NativeCollectTailPlanningRDD *>(&rdd) || dynamic_cast<const NativeCollectLimitPlanningRDD *>(&rdd) || dynamic_cast<const NativeTakeOrderedPlanningRDD *>(&rdd)) && e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner)?
            NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary});
    return compile_native_rdd_region(selection,storage_schema);
}
std::optional<std::vector<std::optional<uint32_t>>> native_ordered_local_input_mapping(const NativeNarrowPlanningRDD &rdd) {
    const auto project=::lemo::native_project_view(rdd.region());
    const auto filter=e::CurrentAccess::get().cast<const e::FilterExec>(rdd.region());
    if((!project && !filter) || rdd.region()->output_ordering().empty())return {};
    require(rdd.parent() && rdd.region()->children().size()==1 &&
        rdd.region()->children()[0]->fast_equals(*rdd.parent()->region()) &&
        same_attributes(rdd.region()->children()[0]->output(),rdd.parent()->region()->output()),
        "ordered local metadata has no actual immediate parent");
    const auto input=rdd.parent()->region()->output(),output=rdd.region()->output();
    const auto ordering=rdd.parent()->region()->output_ordering();
    if(ordering.empty() || output.empty())return {};
    std::vector<std::optional<uint32_t>> mapping(output.size());
    for(size_t i=0;i<output.size();++i) {
        c::Expression::Ptr expression=filter?c::Expression::Ptr(output[i]):c::Expression::Ptr(project->project_list().at(i));
        while(const auto alias=e::CurrentAccess::get().cast<const c::Alias>(expression))expression=alias->child();
        const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(expression);
        if(!reference)continue;
        const int32_t index=c::AttributeSeq(input).index_of(reference->expr_id());
        require(index>=0 && size_t(index)<input.size(),"ordered local direct reference has no actual input occurrence");
        const auto &actual=input[size_t(index)];
        if(filter && output[i]->nullable()!=actual->nullable())return {};
        require(same_key_reference(*reference,*actual),"ordered local direct reference differs from its actual input occurrence");
        const auto normalized=output[i]->with_name(actual->name())->with_expr_id(actual->expr_id())->with_qualifier(actual->qualifier());
        // Do not change an existing ValueId's nullable or annotation contract.
        // Filter refinement and metadata-changing aliases retain the old path.
        if(!normalized->fast_equals(*actual))return {};
        mapping[i]=uint32_t(index);
    }
    for(const auto &order:ordering) {
        const auto key=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
        const int32_t index=key?c::AttributeSeq(input).index_of(key->expr_id()):-1;
        if(index<0 || !same_key_reference(*key,*input[size_t(index)]) ||
            std::none_of(mapping.begin(),mapping.end(),[&](const auto &slot){return slot && *slot==uint32_t(index);}))return {};
    }
    return mapping;
}
namespace {
NativeRDDCompiledRegion compile_take_ordered_phase(const NativeTakeOrderedPlanningRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    const auto actual=e::CurrentAccess::get().cast<const e::TakeOrderedAndProjectExec>(rdd.region());
    if(const auto input=find_native_partition_input(*rdd.parent())) {
        require(actual && selection.inputs.empty(), "source TopK cannot acquire an external cutoff");
        const auto &binding=*rdd.phase_binding();binding.validate(*actual,*rdd.parent());
        auto parent=compile_native_rdd_region(*rdd.parent());
        require(parent.ports.empty() && parent.computation->fragment().sources.empty(), "source TopK parent acquired external inputs");
        auto session=rdd.planning_services()->open_compile_session();require(bool(session),"source TopK compile session unavailable");
        auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
        auto plan=restore_native_task_plan(connection,parent.computation->fragment());
        plan=copy_native_logical_plan(*binder,plan);
        if (actual->child()->output().empty()) {
            auto business = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), d::vector<d::unique_ptr<d::Expression>>{});
            business->children.push_back(std::move(plan.root));
            business->ResolveOperatorTypes();
            plan.root = std::move(business);
        }
        plan.root=compile_native_take_ordered(connection,binding,std::move(plan.root),binder->GenerateTableIndex());
        auto layout=native_rdd_output_layout(rdd.self(),storage_schema);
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
    auto schema=native_rdd_task_output_schema(*input.owner,input.storage_schema);binding.input_layout()->validate(*input.owner,schema);
    NativeTaskSource source;source.port=1;source.identity="__native_take_ordered_computed_input";source.schema=schema;
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native TakeOrdered compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,binding.input_layout()->business_attributes(),source,*binder,
        NativeInputProjection::columns(binding.input_layout()->business_to_storage()));
    plan.root=compile_native_take_ordered(connection,binding,std::move(plan.root),binder->GenerateTableIndex());
    const auto row_domain=retain_native_row_domains(plan.root,*binder);
    auto layout=(native_rdd_output_layout(rdd.self(),storage_schema));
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
// Internal Single read has the actual Candidate's complete qualified layout,
// even when the original PP's final project drops keys or changes output width.
NativeRDDCompiledRegion compile_take_ordered_shuffle(const NativeShuffledPlanningRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    require(rdd.take_ordered_origin() && selection.inputs.size()==1 && (selection.inputs[0].owner ? &*selection.inputs[0].owner : nullptr)==&rdd &&
        selection.inputs[0].boundary==rdd.region() && selection.inputs[0].role==NativeRDDRegionInputRole::Boundary,
        "native TakeOrdered Shuffle requires its exact actual read boundary");
    rdd.handle()->validate(rdd.dependency());
    auto layout=(native_rdd_output_layout(rdd.self(),storage_schema));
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
NativeRDDCompiledRegion compile_collect_phase(const NativeCollectLimitPlanningRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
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
        plan=copy_native_logical_plan(*binder,plan);
        if (node->child()->output().empty()) {
            auto business = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), d::vector<d::unique_ptr<d::Expression>>{});
            business->children.push_back(std::move(plan.root));
            business->ResolveOperatorTypes();
            plan.root = std::move(business);
        }
        plan.root=compile_native_collect_limit(*rdd.phase_binding(),std::move(plan.root));
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
        auto layout=native_rdd_output_layout(rdd.self(),storage_schema);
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
    auto schema=native_rdd_task_output_schema(*input.owner,input.storage_schema);
    rdd.phase_binding()->input_layout()->validate(*input.owner,schema);
    NativeTaskSource source;source.port=1;source.identity="__native_collect_computed_input";source.schema=schema;
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native Collect compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,input.owner->region()->output(),source,*binder,
        NativeInputProjection::columns(rdd.phase_binding()->input_layout()->business_to_storage()));
    plan.root=compile_native_collect_limit(*rdd.phase_binding(),std::move(plan.root));
    const auto row_domain=retain_native_row_domains(plan.root,*binder);
    auto layout=(native_rdd_output_layout(rdd.self(),storage_schema));
    layout->validate_native(rdd,*plan.root,row_domain);plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    auto output=layout->storage_schema();for(const auto &field:output)plan.names.emplace_back(field.name);
    auto fragment=rdd.phase_binding()->scope()==NativeCollectLimitScope::Candidate?
        serialize_native_local_pipeline_fragment(connection,plan):serialize_native_fragment(connection,plan);
    auto checked=finalize_native_task_fragment(fragment,{source},std::move(output));
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
}
namespace {
enum class NativeRegionLineage { None, LocalSort, HashShuffle, FinalAggregate };
e::PlanningBorrow<const NativeShuffledPlanningRDD> final_hash_input(const NativeAggregatePlanningRDD &aggregate) {
    const auto &phase=aggregate.phase_binding();
    if(!phase || phase->phase()!=c::AggregateMode::Final || phase->group_input_ordinals().empty())return {};
    auto parent=e::PlanningBorrow<const NativeBatchPlanningRDD>(aggregate.parent());
    while(const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(parent)) {
        require(e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()) &&
            same_attributes(narrow->region()->output(),narrow->parent()->region()->output()),
            "native aggregate lineage requires actual ordering-only input wrappers");
        parent=narrow->parent();
    }
    const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(parent);
    if(!shuffle || !shuffle->hash_binding())return {};
    const auto hash=e::CurrentAccess::get().cast<const c::HashPartitioning>(shuffle->region()->output_partitioning());
    require(hash && shuffle->hash_binding()->input_ordinals()==phase->group_input_ordinals(),
        "native Final lineage grouping differs from its actual Hash Shuffle");
    shuffle->handle()->validate(shuffle->dependency());
    shuffle->hash_binding()->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
    return shuffle;
}
NativeRDDCompiledRegion compile_native_rdd_region_impl(const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema,NativeRegionLineage lineage) {
    if(lineage==NativeRegionLineage::LocalSort) {
        const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(selection.root);
        const auto sort=narrow?e::CurrentAccess::get().cast<const e::SortExec>(narrow->region()):e::PlanningBorrow<const e::SortExec>{};
        require(narrow && sort && narrow->sort_binding() && (!sort->global() ||
            narrow->parent()->region()->output_partitioning()->satisfies(*sort->required_child_distribution()[0])),
            "local Sort lineage requires its actual partition-local Sort RDD and binding");
    } else if(lineage==NativeRegionLineage::HashShuffle) {
        const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(selection.root);
        const auto hash=shuffle?e::CurrentAccess::get().cast<const c::HashPartitioning>(shuffle->region()->output_partitioning()):e::PlanningBorrow<const c::HashPartitioning>{};
        require(shuffle && hash && shuffle->hash_binding(),"Hash reader lineage requires actual Hash Shuffle binding");
        shuffle->handle()->validate(shuffle->dependency());
        shuffle->hash_binding()->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
    } else if(lineage==NativeRegionLineage::FinalAggregate) {
        const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(selection.root);
        require(aggregate && final_hash_input(*aggregate),"Final lineage requires its actual complete Hash input domain");
    }

    const auto coalesced_scope=selection.root?find_native_coalesced_input(*selection.root):nullptr;
    require(!coalesced_scope || !native_coalesced_source_input(*coalesced_scope),
        "native Coalesce compilation requires its actual grouped-source scope");
    require(!e::CurrentAccess::get().cast<const NativeUnionPlanningRDD>(selection.root),
        "native Union compilation requires its actual branch or concatenation scope");
    if(const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(selection.root))
        return compile_take_ordered_phase(*topk,selection,storage_schema);
    if(const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(selection.root); shuffle && shuffle->take_ordered_origin())
        return compile_take_ordered_shuffle(*shuffle,selection,storage_schema);
    if (const auto tail=e::CurrentAccess::get().cast<const NativeCollectTailPlanningRDD>(selection.root))
        return compile_native_tail_phase(*tail, selection, storage_schema);
    if(const auto collect=e::CurrentAccess::get().cast<const NativeCollectLimitPlanningRDD>(selection.root))
        return compile_collect_phase(*collect,selection,storage_schema);
    if (const auto seed=selection.root?find_native_one_row_input(*selection.root):e::PlanningBorrow<const NativeOneRowPlanningRDD>{}) {
        require(selection.inputs.empty(), "OneRowRelation cannot read external cutoffs");
        auto leaf=selection.root->region();
        while(leaf->children().size()==1) leaf=leaf->children()[0];
        require(bool(e::CurrentAccess::get().cast<const e::RDDScanExec>(leaf)) &&
            leaf->fast_equals(*seed->region()), "OneRowRelation lost its actual scan boundary");
        auto session=selection.root->planning_services()->open_compile_session();
        require(bool(session), "OneRowRelation compile session unavailable");
        auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
        NativeTaskRegionOptions options;options.binder=binder.get();options.allocate_index=[&]{return binder->GenerateTableIndex();};
        NativeTaskInputBinding input{leaf,[](d::Connection &,const NativeTaskIndexAllocator &allocate) {
            // A zero-column projection retains the real DummyScan cardinality.
            // The existing row-domain lift supplies its private transport slot.
            auto dummy=d::make_uniq<d::LogicalDummyScan>(allocate());
            auto tuple=d::make_uniq<d::LogicalProjection>(allocate(),d::vector<d::unique_ptr<d::Expression>>{});
            tuple->children.push_back(std::move(dummy));tuple->ResolveOperatorTypes();return tuple;
        }};
        NativeLogicalPlan plan;
        plan.root=compile_native_task_region(connection,selection.root->region(),{input},options);
        auto layout=native_rdd_output_layout(selection.root,storage_schema);
        const auto proof=retain_native_row_domains(plan.root,*binder);
        layout->validate_native(*selection.root,*plan.root,proof);
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
        for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
        auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{},layout->storage_schema());
        return {std::move(checked),0,{},std::move(layout)};
    }
    if (const auto empty=selection.root; empty &&
            (inputless_empty_chain(*empty) ||
             (empty->get_num_partitions()==0 && selection.inputs.empty() &&
              !e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(empty)))) {
        require(selection.inputs.empty(), "native empty branch cannot read inputs");
        auto session=empty->planning_services()->open_compile_session();
        require(bool(session), "native empty compile session unavailable");
        auto &connection=session->connection();
        auto binder=d::Binder::CreateBinder(*connection.context);
        NativeLogicalPlan plan;
        plan.root=compile_native_empty_output(empty->region()->output(),binder->GenerateTableIndex());
        auto layout=native_rdd_output_layout(empty,storage_schema);
        const auto row_domain=retain_native_row_domains(plan.root,*binder);
        layout->validate_native(*empty,*plan.root,row_domain);
        plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
        auto output=layout->storage_schema();for(const auto &field:output)plan.names.emplace_back(field.name);
        auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{},std::move(output));
        return {std::move(checked),0,{},std::move(layout)};
    }
    const auto partition_input=selection.root?find_native_partition_input(*selection.root):NativeBatchPlanningRDD::Ptr{};
    const auto local=e::CurrentAccess::get().cast<const NativeLocalTablePlanningRDD>(partition_input);
    const auto range=e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(partition_input);
    auto leaf=selection.root->region();
    if(partition_input) {
        while(leaf->children().size()==1 && (::lemo::is_native_projection(leaf) || e::CurrentAccess::get().cast<const e::CollectMetricsExec>(leaf) || e::CurrentAccess::get().cast<const e::FilterExec>(leaf) || e::CurrentAccess::get().cast<const e::LocalLimitExec>(leaf) || e::CurrentAccess::get().cast<const e::GlobalLimitExec>(leaf) || e::CurrentAccess::get().cast<const e::SortExec>(leaf)))leaf=leaf->children()[0];
        require(leaf->fast_equals(*partition_input->region()),"partition input lost its actual physical leaf");
    }
    const bool input_pipeline=partition_input && partition_input!=selection.root;
    require(selection.root && ((local || range) ? selection.inputs.empty() : !selection.inputs.empty()) && selection.inputs.size()<=128,
        "native region selection requires its actual root and declared cutoffs");
    const auto &rdd=*selection.root;
    const auto window=dynamic_cast<const NativeWindowPlanningRDD *>(&rdd);
    const auto candidate=dynamic_cast<const NativeWindowGroupLimitPlanningRDD *>(&rdd);
    if(candidate) {
        candidate->validate();
        const auto expected=candidate->task_inputs();
        require(expected.size()==1 && selection.inputs.size()==1 && selection.inputs[0].owner==expected[0].owner &&
            selection.inputs[0].boundary==expected[0].boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==native_rdd_task_output_schema(*expected[0].owner),
            "WindowGroupLimit requires its authenticated complete Task cutoff");
    }
    if(window) {
        window->validate();
        if(window->window_binding()->hash_binding() && !e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(window->parent())) {
            const auto sorted=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(window->parent());
            const auto shuffle=sorted?e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(sorted->parent()):e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
            require(shuffle && selection.inputs.size()==1 && selection.inputs[0].owner==shuffle &&
                selection.inputs[0].boundary==rdd.region()->children()[0]->children()[0] &&
                selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
                *selection.inputs[0].storage_schema==shuffle->input_schema() &&
                shuffle->input_schema()==window->window_binding()->input_layout()->storage_schema(),
                "native Window requires its actual complete Hash Shuffle cutoff");
        } else require(selection.inputs.size()==1 && selection.inputs[0].owner==window->parent() &&
            selection.inputs[0].boundary==rdd.region()->children()[0] &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==window->window_binding()->input_layout()->storage_schema(),
            "native Window requires its actual complete immediate parent computed cutoff");
    }
    const auto expand_input = native_expand_input(rdd);
    const bool upper_expand = expand_input && expand_input != rdd.self();
    const auto expand_consumer = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(rdd.self());
    const bool immediate_expand_cut = expand_consumer && has_local_expand(*expand_consumer->parent()) &&
        selection.inputs.size() == 1 && selection.inputs[0].owner == expand_consumer->parent() &&
        selection.inputs[0].boundary == rdd.region()->children()[0] &&
        (selection.inputs[0].role == NativeRDDRegionInputRole::Boundary ||
         selection.inputs[0].role == NativeRDDRegionInputRole::OrderedLocalInput) && selection.inputs[0].storage_schema &&
        *selection.inputs[0].storage_schema == native_rdd_task_output_schema(*expand_consumer->parent(), selection.inputs[0].storage_schema);
    if (upper_expand) {
        auto cutoff = rdd.region();auto current = rdd.self();
        while (current != expand_input) {
            const auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(current);
            require(narrow && cutoff->children().size() == 1, "Expand consumer lost its physical lineage");
            cutoff = cutoff->children()[0];current = narrow->parent();
        }
        require(immediate_expand_cut || (selection.inputs.size() == 1 && selection.inputs[0].owner == expand_input &&
            selection.inputs[0].boundary == cutoff && selection.inputs[0].role == NativeRDDRegionInputRole::Boundary &&
            selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema == native_rdd_task_output_schema(*expand_input)),
            "Expand consumer requires its exact complete computed cutoff");
    }
    const auto window_input=find_native_window_input(rdd);
    const bool upper_window=window_input && window_input!=&rdd;
    if(upper_window) {
        // The cut belongs to the final root clone, not the Window owner's
        // detached clone. Bind all common Window slots before upper P/F.
        auto cutoff=rdd.region();const NativeBatchPlanningRDD *current=&rdd;
        while(current!=window_input) {
            const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(current);
            require(narrow && cutoff->children().size()==1,
                "native Window consumer lost its actual physical lineage");
            cutoff=cutoff->children()[0];current=(narrow->parent() ? &*narrow->parent() : nullptr);
        }
        require(selection.inputs.size()==1 && (selection.inputs[0].owner ? &*selection.inputs[0].owner : nullptr)==window_input &&
            selection.inputs[0].boundary==cutoff &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==native_rdd_task_output_schema(*window_input),
            "native Window consumer requires its actual complete common computed cutoff");
    }
    const auto union_rdd=find_native_union_input(rdd);
    if(union_rdd) {
        require(selection.inputs.size()==1 && (selection.inputs[0].owner ? &*selection.inputs[0].owner : nullptr)==union_rdd &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==native_rdd_task_output_schema(*union_rdd),
            "native Union consumer requires its actual complete common computed cutoff");
    }
    const bool ordered_local=std::any_of(selection.inputs.begin(),selection.inputs.end(),[](const auto &input) {
        return input.role==NativeRDDRegionInputRole::OrderedLocalInput;
    });
    if(ordered_local) {
        const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(&rdd);
        require(narrow && native_ordered_local_input_mapping(*narrow) && selection.inputs.size()==1 &&
            selection.inputs[0].owner==narrow->parent() && rdd.region()->children()[0]==selection.inputs[0].boundary,
            "ordered local selection requires its qualified actual immediate parent");
    }
    Correspondence allowed;collect_correspondence(selection.root,rdd.region(),allowed,false);
    std::unordered_set<const e::SparkPlan *> cutoffs;
    std::vector<NativeTaskSource> sources;
    std::vector<std::vector<uint32_t>> mappings;
    std::vector<NativeInputProjection> projections;
    for (size_t i=0;i<selection.inputs.size();++i) {
        const auto &input=selection.inputs[i];
        require(input.owner && input.boundary && cutoffs.insert((input.boundary ? &*input.boundary : nullptr)).second,
            "native region selection requires distinct physical cutoff identities");
        const auto occurrence=std::find_if(allowed.begin(),allowed.end(),[&](const auto &candidate) {
            return candidate.owner==input.owner && candidate.boundary==input.boundary;
        });
        require(occurrence!=allowed.end(), "native region cutoff is not the actual owner/physical child occurrence");
        require(input.owner->context()==rdd.context() && input.owner->services()==rdd.services(),
            "native region cutoff belongs to another query context/services");
        NativeTaskSource native;native.port=uint32_t(i+1);
        std::vector<uint32_t> mapping;
        require(input.role==NativeRDDRegionInputRole::Boundary || input.role==NativeRDDRegionInputRole::SourceComputationOutput || input.role==NativeRDDRegionInputRole::OrderedLocalInput,
            "native region input has an unknown boundary role");
        if (input.role==NativeRDDRegionInputRole::SourceComputationOutput ||
            (input.role==NativeRDDRegionInputRole::OrderedLocalInput && e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner))) {
            const auto aggregate=dynamic_cast<const NativeAggregatePlanningRDD *>(&rdd);
            const auto narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(&rdd);
            const auto broadcast=dynamic_cast<const NativeBroadcastJoinPlanningRDD *>(&rdd);
            const bool broadcast_input=broadcast && ((broadcast->logical_input(false)==input.owner && rdd.region()->children()[0]==input.boundary) ||
                (broadcast->logical_input(true)==input.owner && rdd.region()->children()[1]==input.boundary));
            const bool selected_parent=broadcast_input || (aggregate && aggregate->parent()==input.owner) ||
                (narrow && (e::CurrentAccess::get().cast<const e::SortExec>(rdd.region()) ||
                    e::CurrentAccess::get().cast<const e::BaseLimitExec>(rdd.region())) && narrow->parent()==input.owner) ||
                (ordered_local && input.role==NativeRDDRegionInputRole::OrderedLocalInput && narrow && narrow->parent()==input.owner);
            require(e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner) && (input.owner ? &*input.owner : nullptr)!=(selection.root ? &*selection.root : nullptr) &&
                selected_parent && (broadcast_input || (rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary)),
                "native Source output requires its selected immediate Sort/Aggregate/Limit parent");
            require(input.storage_schema && *input.storage_schema==native_rdd_task_output_schema(*input.owner),
                "native Source output cannot replace its complete positional schema");
            native.identity="__native_rdd_source_output";native.schema=*input.storage_schema;
            // The producer has already selected its physical columns. The
            // computation edge is identity-mapped, not its file-scan mapping.
        } else if (const auto source=e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(input.owner)) {
            native.identity=source->input()->table_name();native.schema=source->input()->definition().schema;
            mapping=source->output_to_source_column();
            require(!input.storage_schema || *input.storage_schema==native.schema,
                "native source cutoff cannot replace its fixed schema");
        } else if (const auto shuffle=e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(input.owner)) {
            shuffle->handle()->validate(shuffle->dependency());
            native.identity="__native_shuffle_input";native.schema=shuffle->input_schema();
            require(!input.storage_schema || *input.storage_schema==native.schema,
                "native Shuffle cutoff cannot replace its sealed schema");
        } else {
            require((input.owner ? &*input.owner : nullptr)!=(selection.root ? &*selection.root : nullptr), "native computed region cannot replace itself with an input proxy");
            const auto aggregate=dynamic_cast<const NativeAggregatePlanningRDD *>(&rdd);
            const bool immediate_aggregate_parent=aggregate && aggregate->parent()==input.owner &&
                rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            bool local_above_aggregate=false;
            if(e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(input.owner)) {
                auto local=rdd.region();
                while(local!=input.boundary && (::lemo::is_native_projection(local) ||
                        e::CurrentAccess::get().cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_aggregate=local==input.boundary;
            }
            const auto root_limit=e::CurrentAccess::get().cast<const e::BaseLimitExec>(rdd.region());
            const auto limit_owner=dynamic_cast<const NativeNarrowPlanningRDD *>(&rdd);
            const bool immediate_limit_parent=root_limit && limit_owner && limit_owner->limit_binding() &&
                limit_owner->parent()==input.owner && rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            bool local_above_limit=false;
            const auto cutoff_limit=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input.owner);
            if(cutoff_limit && cutoff_limit->limit_binding()) {
                auto local=rdd.region();
                while(local!=input.boundary && (::lemo::is_native_projection(local) ||
                        e::CurrentAccess::get().cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_limit=local==input.boundary;
            }
            const auto root_sort=e::CurrentAccess::get().cast<const e::SortExec>(rdd.region());
            const auto root_narrow=dynamic_cast<const NativeNarrowPlanningRDD *>(&rdd);
            const bool immediate_sort_parent=root_sort && root_narrow && root_narrow->parent()==input.owner &&
                rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            const bool immediate_local_parent=input.role==NativeRDDRegionInputRole::OrderedLocalInput && ordered_local && root_narrow &&
                (::lemo::is_native_projection(rdd.region()) || e::CurrentAccess::get().cast<const e::FilterExec>(rdd.region())) &&
                root_narrow->parent()==input.owner && rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            bool local_above_sort=false;
            if (e::CurrentAccess::get().cast<const e::SortExec>(input.owner->region())) {
                auto local=rdd.region();
                while(local!=input.boundary && (::lemo::is_native_projection(local) ||
                        e::CurrentAccess::get().cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_sort=local==input.boundary;
            }
            bool local_above_topk=false;
            if(const auto topk=e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(input.owner)) {
                qualify_take_ordered_final_output(*topk);
                auto local=rdd.region();
                while(local!=input.boundary && (::lemo::is_native_projection(local) ||
                        e::CurrentAccess::get().cast<const e::FilterExec>(local) ||
                        e::CurrentAccess::get().cast<const e::BaseLimitExec>(local) ||
                        e::CurrentAccess::get().cast<const e::SortExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_topk=local==input.boundary;
                require(local_above_topk,"native TopK Final cutoff requires an actual P/F, Limit or Sort consumer");
                require(rdd.region()->output_ordering().empty() || ordered_local ||
                    (root_narrow && (root_narrow->limit_binding() || root_narrow->sort_binding())),
                    "native TopK consumer ordering requires its qualified immediate input");
            }
            const auto broadcast=dynamic_cast<const NativeBroadcastJoinPlanningRDD *>(&rdd);
            const bool broadcast_input=broadcast && ((broadcast->logical_input(false)==input.owner && rdd.region()->children()[0]==input.boundary) ||
                (broadcast->logical_input(true)==input.owner && rdd.region()->children()[1]==input.boundary));
            const auto cartesian=dynamic_cast<const NativeCartesianPlanningRDD *>(&rdd);
            const bool cartesian_input=cartesian && selection.inputs.size()==2 &&
                ((cartesian->input(0)==input.owner && rdd.region()->children()[0]==input.boundary) ||
                 (cartesian->input(1)==input.owner && rdd.region()->children()[1]==input.boundary));
            if(cartesian_input)require(input.storage_schema && *input.storage_schema==
                e::CurrentAccess::get().cast<const NativeCartesianMapPlanningRDD>(input.owner)->typed_core()->input_schema(),
                "Cartesian cutoff changed its complete map output schema");
            const bool candidate_parent=candidate && candidate->parent()==input.owner &&
                rdd.region()->children()[0]==input.boundary;
            require(candidate_parent || e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(input.owner) ||
                cartesian_input || e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(input.owner) ||
                e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(input.owner) ||
                e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(input.owner) || broadcast_input || immediate_sort_parent || local_above_sort ||
                immediate_aggregate_parent || local_above_aggregate || immediate_limit_parent || local_above_limit || immediate_local_parent || local_above_topk ||
                immediate_expand_cut || (upper_expand && input.owner == expand_input) ||
                (union_rdd && (input.owner ? &*input.owner : nullptr)==union_rdd) || (window && window->parent()==input.owner) ||
                (upper_window && (input.owner ? &*input.owner : nullptr)==window_input),
                "native computed cutoff is not an actual Join or selected Sort region boundary");
            native.identity="__native_rdd_region_input";
            native.schema=native_rdd_task_output_schema(*input.owner,input.storage_schema);
        }
        if(input.boundary->output().empty()) {
            const auto layout=native_rdd_output_layout(input.owner,native.schema);
            require(layout->row_carrier_ordinal() && layout->business_to_storage().empty(),
                "zero-column input has no actual row-domain output layout");
            projections.push_back(NativeInputProjection::columns(layout->business_to_storage()));
        } else projections.push_back(mapping.empty()?NativeInputProjection::identity():NativeInputProjection::columns(mapping));
        validate_storage_schema(native.schema);sources.push_back(std::move(native));mappings.push_back(std::move(mapping));
    }
    auto compilation=rdd.planning_services()->open_compile_session();
    require(bool(compilation),"native RDD compile session unavailable");
    auto &connection=compilation->connection();
    auto binder=d::Binder::CreateBinder(*connection.context);
    const auto qualify_sorts=[&](const auto &self,const e::SparkPlan::Ptr &node)->void {
        if(cutoffs.count((node ? &*node : nullptr)))return;
        if(const auto actual_window=e::CurrentAccess::get().cast<const e::window::WindowExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Window has no actual RDD owner");
            const auto owner=e::CurrentAccess::get().cast<const NativeWindowPlanningRDD>(actual->owner);
            require(owner && owner->window_binding(),"native Window has no immutable typed binding");
            owner->window_binding()->validate(*actual_window,*owner->parent());
            owner->window_binding()->revalidate(connection,*actual_window);
        }
        if(const auto aggregate=e::CurrentAccess::get().cast<const e::aggregate::HashAggregateExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native aggregate has no actual RDD owner");
            const auto owner=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(actual->owner);
            require(owner && owner->phase_binding(),"native aggregate has no frozen phase binding");
            owner->phase_binding()->validate(*aggregate,owner->parent()->region()->output(),native_rdd_task_output_schema(*owner->parent()));
            owner->phase_binding()->revalidate(connection,*aggregate);
        }
        if(const auto aggregate=e::CurrentAccess::get().cast<const e::aggregate::SortAggregateExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Sort aggregate has no actual RDD owner");
            const auto owner=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(actual->owner);
            require(owner && owner->phase_binding(),"native Sort aggregate has no frozen phase binding");
            owner->phase_binding()->validate(*aggregate,owner->parent()->region()->output(),native_rdd_task_output_schema(*owner->parent()));
            owner->phase_binding()->revalidate(connection,*aggregate);
        }
        if(const auto limit=e::CurrentAccess::get().cast<const e::BaseLimitExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Limit has no actual RDD owner");
            const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(actual->owner);
            require(narrow && narrow->limit_binding(),"native Limit has no immutable phase binding");
            narrow->limit_binding()->validate(*limit,*narrow->parent());
        }
        if(const auto sort=e::CurrentAccess::get().cast<const e::SortExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Sort has no actual RDD owner");
            const auto narrow=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(actual->owner);
            require(narrow && narrow->sort_binding(),"native Sort has no frozen ordering certificate");
            narrow->sort_binding()->validate(*sort,narrow->parent()->region()->output(),native_rdd_task_output_schema(*narrow->parent()));
            narrow->sort_binding()->revalidate(connection,*sort);
        }
        for(const auto &child:node->children())self(self,child);
    };
    qualify_sorts(qualify_sorts,rdd.region());
    std::vector<NativeTaskInputBinding> bindings;
    for(size_t i=0;i<selection.inputs.size();++i) {
        const auto input=selection.inputs[i];const auto source=sources[i];const auto mapping=mappings[i];const auto projection=projections[i];
        bindings.push_back({input.boundary,[&,input,source,mapping,projection](d::Connection &target,const NativeTaskIndexAllocator &) {
            if (const auto scan=e::CurrentAccess::get().cast<const e::datasources::v2::BatchScanExec>(input.boundary))
                return compile_native_scan_input(target,*scan,source,*binder,mapping);
            auto native=compile_native_boundary_input(target,input.boundary->output(),source,*binder,projection);
            const auto root_limit = e::CurrentAccess::get().cast<const e::BaseLimitExec>(rdd.region());
            const bool ordered_limit = root_limit && !root_limit->child()->output_ordering().empty() &&
                rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            if(ordered_local || ordered_limit) {
                // Task proxies do not inherit an input stream's ordering. Like
                // the original TaskProxy OrderModifier, restore the actual
                // boundary order before evaluating its one Project/Filter.
                require(rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary,
                    "ordered local input must be its actual immediate child");
                const auto attributes=input.boundary->output();
                const auto ordering=input.boundary->output_ordering();
                require(!ordering.empty(),"ordered local computation has no actual input order");
                CatalystExpressionCompiler compiler(target,c::AttributeSeq(attributes));
                native->ResolveOperatorTypes();const auto columns=native->GetColumnBindings();
                d::vector<d::BoundOrderByNode> orders;
                for(const auto &key:ordering) {
                    const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(key->child());
                    const int32_t index=reference?c::AttributeSeq(attributes).index_of(reference->expr_id()):-1;
                    require(reference && index>=0 && size_t(index)<attributes.size() && same_key_reference(*reference,*attributes[size_t(index)]),
                        "ordered local boundary requires an unchanged actual attribute occurrence");
                    auto bound=compiler.compile_order(*compiler.bind_order(key));
                    require(bound.expression->GetExpressionClass()==d::ExpressionClass::BOUND_REF,
                        "ordered local boundary preparation rewrites its direct input slot");
                    const auto &slot=bound.expression->Cast<d::BoundReferenceExpression>();
                    require(slot.Index()==uint32_t(index) && slot.GetReturnType().EqualsIncludingCollation(attributes[size_t(index)]->data_type()) &&
                        size_t(index)<columns.size(),"ordered local boundary key/type differs from its actual input slot");
                    bound.expression=d::make_uniq<d::BoundColumnRefExpression>(slot.GetReturnType(),columns[size_t(index)]);
                    orders.push_back(std::move(bound));
                }
                auto restored=d::make_uniq<d::LogicalOrder>(std::move(orders));restored->children.push_back(std::move(native));
                restored->ResolveOperatorTypes();native=std::move(restored);
            }
            return native;
        }});
    }
    if (local) {
        const auto scan=e::CurrentAccess::get().cast<const e::LocalTableScanExec>(leaf);const auto count=local->slice_count();
        require(scan && local->region()->fast_equals(*scan) && (!scan->rows() || native_local_relation_data(*scan->rows())==local->native_data()) &&
            count==scan->row_count() &&
            (!count || (local->leaf_node_default_parallelism()>0 &&
                local->get_num_partitions()==int32_t(std::min<uint64_t>(count,uint64_t(local->leaf_node_default_parallelism()))))),
            "native LocalTableScan internal leaf facts differ from its actual owner");
        bindings.push_back({scan,[scan,count](d::Connection &target,const NativeTaskIndexAllocator &allocate) {
            return compile_native_local_table_scan(target,*scan,0,count,allocate());
        }});
    }
    if (range) {
        const auto node=e::CurrentAccess::get().cast<const e::RangeExec>(leaf);const auto parts=range->partitions();
        require(node && node->fast_equals(*range->region()) && !node->is_empty_range() && node->num_slices()>0 &&
            parts->size()==size_t(node->num_slices()), "native Range internal domain differs from its actual owner");
        const NativeRangeInputContract recipe{node->start(),node->end(),node->step(),uint32_t(node->num_slices())};
        for(size_t i=0;i<parts->size();++i) {
            require(std::dynamic_pointer_cast<const NativeRangeRDDPartition>(parts->at(i)) && parts->at(i)->index()==int32_t(i),
                "native Range lost its actual indexed Partition");
            const auto expected=node->partition_bounds(int32_t(i));
            const auto actual=native_range_input_bounds(recipe,uint32_t(i));
            require(actual[0]==expected.start && actual[1]==expected.end && actual[2]==expected.step,
                "native Range parameter recipe differs from Spark BigInt boundaries");
        }
        const auto slice=parts->front();
        bindings.push_back({node,[node,slice](d::Connection &target,const NativeTaskIndexAllocator &allocate) {
            const auto seed=allocate(), parameters=allocate(), output=allocate();
            return compile_native_range(target,*node,slice->index(),{seed,parameters,output});
        }});
    }
    NativeTaskRegionOptions options;options.binder=binder.get();options.allocate_index=[&]{return binder->GenerateTableIndex();};
    options.distinct_inputs = [&](const e::SparkPlan &node) {
        const auto found = std::find_if(allowed.begin(), allowed.end(), [&](const auto &entry) {
            return entry.boundary && &*entry.boundary == &node;
        });
        if (found == allowed.end()) return NativeAggregateDistinctInput::NoDistinct;
        const auto owner = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(found->owner);
        if (!owner || !owner->phase_binding()->prepared_distinct_input()) return NativeAggregateDistinctInput::NoDistinct;
        const auto hash = dynamic_cast<const e::aggregate::HashAggregateExec *>(&node);
        require(hash, "prepared DISTINCT input requires its actual Hash aggregate");
        owner->phase_binding()->validate(*hash, owner->parent()->region()->output(), native_rdd_task_output_schema(*owner->parent()));
        owner->phase_binding()->revalidate(connection, *hash);
        return NativeAggregateDistinctInput::PreparedByPlanner;
    };
    NativeLogicalPlan plan;plan.root=compile_native_task_region(connection,rdd.region(),bindings,options);
    auto output_layout=(native_rdd_output_layout(rdd.self(),storage_schema));
    const auto row_domain=retain_native_row_domains(plan.root,*binder);
    output_layout->validate_native(rdd,*plan.root,row_domain);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    auto output=output_layout->storage_schema();
    for(const auto &field:output)plan.names.emplace_back(field.name);
    uint32_t ordered_existence_join=0;
    bool ordered_left_join=false, ordered_join=false, composite_join=false, local_sort=false, global_sort=false, any_join=false;
    size_t local_limits=0,global_limits=0;
    const auto inspect=[&](const auto &self,const e::SparkPlan::Ptr &node)->void {
        if(cutoffs.count((node ? &*node : nullptr)))return;
        if(const auto join=e::CurrentAccess::get().cast<const e::joins::SortMergeJoinExec>(node)) {
            any_join=true;ordered_join=true;ordered_left_join=bool(e::CurrentAccess::get().cast<const c::LeftOuter>(join->join_type()));
            ordered_existence_join=e::CurrentAccess::get().cast<const c::LeftSemi>(join->join_type())?1:e::CurrentAccess::get().cast<const c::LeftAnti>(join->join_type())?2:0;
        }
        if(const auto join=e::CurrentAccess::get().cast<const e::joins::ShuffledHashJoinExec>(node)) {
            any_join=true;composite_join|=join->left_keys().size()>1;
        }
        if(e::CurrentAccess::get().cast<const e::joins::BroadcastNestedLoopJoinExec>(node))any_join=true;
        if(const auto join=e::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(node)) {
            any_join=true;composite_join|=join->left_keys().size()>1;
        }
        if(e::CurrentAccess::get().cast<const e::GlobalLimitExec>(node))++global_limits;
        else if(e::CurrentAccess::get().cast<const e::LocalLimitExec>(node))++local_limits;
        if(const auto sort=e::CurrentAccess::get().cast<const e::SortExec>(node)) {
            // The global flag is a distribution requirement. Each native
            // computation still executes Order over one actual RDD partition.
            local_sort=true;global_sort|=sort->global();
        }
        for(const auto &child:node->children())self(self,child);
    };
    inspect(inspect,rdd.region());
    // A local Order has a real partition-local capability, distinct from the
    // default serializer's conservative single-domain Order classification.
    const bool root_global_limit=bool(e::CurrentAccess::get().cast<const e::GlobalLimitExec>(rdd.region()));
    const bool root_local_limit=bool(e::CurrentAccess::get().cast<const e::LocalLimitExec>(rdd.region()));
    require(!global_limits || (!root_local_limit && (!local_sort || global_sort || root_global_limit)),
        "selected local Sort/Limit requires its actual GlobalLimit computed cutoff");
    require(partition_input || global_limits || local_limits<=1,"selected local Limit requires an actual preceding Limit cutoff");
    require(!local_limits || global_limits || (!any_join && !global_sort),
        "selected local Limit requires its actual preceding computed cutoff");
    const bool local_pipeline=!window && !global_limits && !any_join && (local_sort || local_limits || ordered_local);
    const auto window_hash=window?window->window_binding()->hash_binding():NativeHashShuffleBinding::Ptr{};
    const auto broadcast=dynamic_cast<const NativeBroadcastJoinPlanningRDD *>(&rdd);
    if(broadcast)broadcast->validate();
    const auto broadcast_roles=broadcast?NativeBroadcastJoin{broadcast->sides().build_index+1,broadcast->sides().stream_index+1}:NativeBroadcastJoin{};
    const auto cartesian=dynamic_cast<const NativeCartesianPlanningRDD *>(&rdd);
    if(cartesian)require(selection.inputs.size()==2 && sources.size()==2,"Cartesian requires both authenticated map inputs");
    const auto semantic_join=e::CurrentAccess::get().cast<const e::joins::BaseJoinExec>(rdd.region());
    const bool native_subquery=broadcast && semantic_join &&
        (e::CurrentAccess::get().cast<const c::NullableMarkJoin>(semantic_join->join_type()) ||
         e::CurrentAccess::get().cast<const c::ExistenceJoin>(semantic_join->join_type()) ||
         e::CurrentAccess::get().cast<const c::LeftSingle>(semantic_join->join_type()) ||
         (e::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(rdd.region()) &&
          e::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(rdd.region())->is_null_aware_anti_join()));
    auto fragment=native_subquery ? serialize_native_partitioned_subquery_fragment(connection,plan,
        broadcast_roles.probe_port,{broadcast_roles.build_port}) : candidate ? serialize_native_ordered_window_group_limit_fragment(connection,plan) : cartesian ? serialize_native_partitioned_nested_loop_fragment(connection,plan,NativeBroadcastJoin{2,1}) : e::CurrentAccess::get().cast<const e::ExpandExec>(rdd.region()) ? serialize_native_expand_fragment(connection,plan) : ordered_join ? serialize_native_ordered_join_fragment(connection,plan,ordered_left_join,ordered_existence_join) : broadcast && broadcast->is_nested_loop() ? serialize_native_partitioned_nested_loop_fragment(connection,plan,broadcast_roles) : broadcast ? (composite_join ? serialize_native_composite_join_fragment(connection,plan,broadcast_roles) :
        serialize_native_broadcast_fragment(connection,plan,broadcast_roles)) :
        lineage==NativeRegionLineage::LocalSort ? serialize_native_local_sort_lineage_fragment(connection,plan) :
        lineage==NativeRegionLineage::HashShuffle ? serialize_native_hash_lineage_fragment(connection,plan) :
        window_hash && window_hash->input_ordinals().size()>1 ? serialize_native_composite_window_fragment(connection,plan) :
        local_pipeline && !partition_input ? serialize_native_local_pipeline_fragment(connection,plan) :
        composite_join ? serialize_native_composite_join_fragment(connection,plan) :
        range && range->get_num_partitions()>1 ? serialize_native_range_input_fragment(connection,plan,
            {range->range()->start(),range->range()->end(),range->range()->step(),uint32_t(range->get_num_partitions())},input_pipeline,local_limits>0,false,local_sort) :
        local && local->get_num_partitions()>1 ? serialize_native_collection_fragment(connection,plan,uint32_t(local->get_num_partitions()),input_pipeline,local_limits>0,false,local_sort) :
        serialize_native_fragment(connection,plan);
    if(cartesian)fragment.partition_pairs=true;
    if(lineage==NativeRegionLineage::FinalAggregate) {
        const auto aggregate = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(rdd.self());
        require(bool(aggregate), "Final lineage lost its actual aggregate owner");
        attach_native_aggregate_lineage(fragment,plan,aggregate->phase_binding()->group_input_ordinals().size() > 1);
    }
    if(window) {
        require(fragment.window && !fragment.window_frames && !fragment.composition && fragment.partitioning,
            "native Window fragment differs from its qualified complete capability");
        if(window_hash) {
            require(fragment.partitioning->scope==NativePartitionScope::HashWindow &&
                fragment.partitioning->keys.size()==window_hash->input_ordinals().size() && sources.size()==1,
                "native Window fragment lost its complete Hash partition tuple");
            const auto &contract=window_hash->hash().physical_contract();
            require(contract.key_types.size()==window_hash->input_ordinals().size(),
                "native Window Hash family lost its exact tuple types");
            for(size_t i=0;i<window_hash->input_ordinals().size();++i) {
                const auto ordinal=window_hash->input_ordinals()[i];const auto &key=fragment.partitioning->keys[i];
                require(key.port==sources[0].port && key.field==ordinal && ordinal<sources[0].schema.size() &&
                    decode_duckdb_type(sources[0].schema[ordinal].type).EqualsIncludingCollation(contract.key_types[i]),
                    "native Window codec partition key differs from its actual Hash occurrence/family");
            }
        } else require(fragment.partitioning->scope==NativePartitionScope::Single,
            "native Window fragment differs from its qualified complete Single capability");
    }
    // Ordinary local Partial phases precede the actual Hash writer. Their
    // grouping fields do not prove an inherited bucket layout-> Keep the
    // native PartialAggregate capability without claiming retained Hash lineage.
    auto checked=finalize_native_task_fragment(fragment,sources,std::move(output));
    std::vector<NativeRDDTaskPortBinding> ports;
    for(size_t i=0;i<sources.size();++i)ports.push_back({uint32_t(i),sources[i].port});
    return {std::move(checked),sources.size()==1?sources.front().port:0,std::move(ports),std::move(output_layout)};
}
} // namespace
NativeRDDCompiledRegion compile_native_rdd_region(const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    const auto narrow = selection.root ? e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(selection.root) :
        e::PlanningBorrow<const NativeNarrowPlanningRDD>{};
    if (narrow && e::CurrentAccess::get().cast<const e::ExpandExec>(narrow->region()) && !selection.inputs.empty()) {
        require(selection.inputs.size() == 1 && selection.inputs[0].owner == narrow->parent() &&
            selection.inputs[0].boundary == narrow->region()->children()[0] && selection.inputs[0].storage_schema &&
            (selection.inputs[0].role == NativeRDDRegionInputRole::Boundary ||
             selection.inputs[0].role == NativeRDDRegionInputRole::SourceComputationOutput),
            "Expand selection requires its exact complete immediate parent cutoff");
        auto body = compile_native_expand_body(*narrow, *selection.inputs[0].storage_schema, storage_schema);
        if (narrow->region()->output().empty())
            return compose_expand_output(std::move(body), compile_native_expand_output(*narrow, storage_schema));
        return body;
    }
    return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::None);
}
NativeRDDCompiledRegion compile_native_local_sort_lineage(const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::LocalSort);
}
namespace {
NativeRDDCompiledRegion compile_native_aggregate_core_impl(const NativeAggregatePlanningRDD &rdd,
        const std::optional<Schema> &storage_schema,NativeRegionLineage lineage) {
    const auto actual=e::CurrentAccess::get().cast<const e::aggregate::SortAggregateExec>(rdd.region());
    const auto &phase=rdd.phase_binding();
    require(actual && phase && phase->is_sort_aggregate(),"native aggregate core requires actual SortAggregate phase proof");
    const auto input_schema=native_rdd_task_output_schema(*rdd.parent());
    phase->validate(*actual,rdd.parent()->region()->output(),input_schema);
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native aggregate core compile session unavailable");
    auto &connection=session->connection();phase->revalidate(connection,*actual);
    auto binder=d::Binder::CreateBinder(*connection.context);
    NativeTaskSource source;source.port=1;source.identity="__native_sort_aggregate_input";source.schema=input_schema;
    auto input=compile_native_boundary_input(connection,rdd.parent()->region()->output(),source,*binder,
        NativeInputProjection::columns(phase->input_layout()->business_to_storage()));
    NativeLogicalPlan plan;
    plan.root=compile_native_aggregate_phase(connection,phase->request(),std::move(input),
        {binder->GenerateTableIndex(),binder->GenerateTableIndex(),binder->GenerateTableIndex(),binder->GenerateTableIndex()},
        NativeAggregateDistinctInput::NoDistinct);
    auto layout=(native_rdd_output_layout(rdd.self(),storage_schema));
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    auto fragment=serialize_native_fragment(connection,plan);
    if(lineage==NativeRegionLineage::FinalAggregate) {
        require(bool(final_hash_input(rdd)),"native aggregate core lineage requires its actual complete Hash input");
        attach_native_aggregate_lineage(fragment,plan);
    }
    auto checked=finalize_native_task_fragment(fragment,{source},layout->storage_schema());
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
} // namespace
NativeRDDCompiledRegion compile_native_aggregate_core(const NativeAggregatePlanningRDD &rdd,
        const std::optional<Schema> &storage_schema) {
    return compile_native_aggregate_core_impl(rdd,storage_schema,NativeRegionLineage::None);
}
NativeRDDCompiledRegion compile_native_keyed_chain_lineage(const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    if(e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(selection.root))
        return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::HashShuffle);
    const auto aggregate=e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(selection.root);
    require(aggregate && final_hash_input(*aggregate),"keyed chain lineage requires actual Hash reader or grouped Final");
    if(aggregate->phase_binding()->is_sort_aggregate()) {
        require(selection.inputs.empty(),"SortAggregate core lineage uses only its own certified parent/layout");
        return compile_native_aggregate_core_impl(*aggregate,storage_schema,NativeRegionLineage::FinalAggregate);
    }
    return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::FinalAggregate);
}
NativeRDDCompiledRegion compile_native_aggregate_output_sort(const NativeAggregatePlanningRDD &rdd,
        const std::optional<Schema> &storage_schema) {
    const auto actual=e::CurrentAccess::get().cast<const e::aggregate::SortAggregateExec>(rdd.region());
    const auto &phase=rdd.phase_binding();
    require(actual && phase && phase->is_sort_aggregate() && !phase->output_ordering().empty(),
        "native aggregate output Sort requires its actual nonempty declared order");
    phase->validate(*actual,rdd.parent()->region()->output(),native_rdd_task_output_schema(*rdd.parent()));
    auto session=rdd.planning_services()->open_compile_session();require(bool(session),"native aggregate output Sort compile session unavailable");
    auto &connection=session->connection();phase->revalidate(connection,*actual);
    auto binder=d::Binder::CreateBinder(*connection.context);
    auto layout=(native_rdd_output_layout(rdd.self(),storage_schema));
    NativeTaskSource source;source.port=1;source.identity="__native_sort_aggregate_core";source.schema=layout->storage_schema();
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,layout->business_attributes(),source,*binder,
        NativeInputProjection::columns(layout->business_to_storage()));
    auto access=e::CurrentAccess::get();
    const auto sort=c::NodeFactory<e::SortExec>::make(access,phase->output_ordering(),false,rdd.region());
    plan.root=compile_native_sort(connection,*sort,std::move(plan.root));
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    // A Hash-backed Final already needs the local Sort lineage capability at
    // its input. Preserve the same ordering-only proof at its output so the
    // enclosing immutable region can carry a coalesced bucket set internally.
    auto fragment=phase->phase()==c::AggregateMode::Final && phase->group_input_ordinals().size()==1 && final_hash_input(rdd)?
        serialize_native_local_sort_lineage_fragment(connection,plan):serialize_native_local_pipeline_fragment(connection,plan);
    auto checked=finalize_native_task_fragment(fragment,{source},layout->storage_schema());
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
namespace {
void direct_orders(const c::SortOrder::Ordering &orders, const e::SparkPlan::Attributes &input) {
    const c::AttributeSeq attributes(input);
    for (const auto &order : orders) {
        require(bool(order) && order->same_order_expressions().empty(),
            "native Window requires ordinary direct ordering keys");
        const auto reference=e::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
        const auto ordinal=reference?attributes.index_of(reference->expr_id()):-1;
        // FinishAnalysis removes SubqueryAlias without rewriting bound key qualifiers.
        // Spark BindReferences resolves the actual ordinal by ExprId, not qualifier.
        require(reference && ordinal>=0 && reference->data_type().EqualsIncludingCollation(input[size_t(ordinal)]->data_type()) &&
            reference->metadata()==input[size_t(ordinal)]->metadata() &&
            c::same_type_annotations(reference->type_annotations(),input[size_t(ordinal)]->type_annotations()) &&
            (reference->nullable() || !input[size_t(ordinal)]->nullable()),
            "native Window ordering lost its actual input attribute occurrence");
    }
}
void metadata(const e::window::WindowExec &node) {
    require(!node.window_expressions().empty() && !node.order_spec().empty(),
        "native Window first profile requires ordered ranking");
    require(node.child() && !node.child()->output().empty() &&
        (node.partition_spec().empty()?bool(e::CurrentAccess::get().cast<const c::SinglePartition>(node.child()->output_partitioning())):
            bool(e::CurrentAccess::get().cast<const c::HashPartitioning>(node.child()->output_partitioning()))) &&
        e::exchange::ValidateRequirements::validate_node(node),
        node.partition_spec().empty()?"native Window requires its actual complete Single input and ordering":
            "native Window requires its actual complete Hash input and ordering");
    const auto input=node.child()->output();
    std::vector<c::ExprId> ids;
    for (const auto &attribute : input) {
        require(attribute && std::find(ids.begin(),ids.end(),attribute->expr_id())==ids.end(),
            "native Window first profile requires distinct actual input identities");
        ids.push_back(attribute->expr_id());
    }
    const c::AttributeSeq attributes(input);
    for(const auto &key:node.partition_spec()) {
        const auto attribute=e::CurrentAccess::get().cast<const c::AttributeReference>(key);
        const auto ordinal=attribute?attributes.index_of(attribute->expr_id()):-1;
        // FinishAnalysis may remove the source qualifier while retaining the
        // bound partition reference. Match the actual ExprId ordinal, preserving
        // name/type/metadata/annotations and conservative input nullability.
        require(attribute && ordinal>=0 && (attribute->nullable() || !input[size_t(ordinal)]->nullable()) &&
            attribute->with_qualifier({})->with_nullability(input[size_t(ordinal)]->nullable())->fast_equals(
                *input[size_t(ordinal)]->with_qualifier({})),
            "native Window partition requires its exact direct input attribute");
    }
    direct_orders(node.order_spec(),input);
    direct_orders(node.output_ordering(),input);
    for (const auto &named : node.window_expressions()) {
        const auto alias=e::CurrentAccess::get().cast<const c::Alias>(named);
        const auto expression=alias?e::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):e::PlanningBorrow<const c::WindowExpression>{};
        const auto function=expression?e::CurrentAccess::get().cast<const c::RankingWindowFunction>(expression->window_function()):e::PlanningBorrow<const c::RankingWindowFunction>{};
        require(alias && expression && expression->resolved() && function && function->binding_matches_input() &&
            function->data_type()==d::LogicalType::BIGINT && !function->nullable(),
            "native Window requires an actual native-bound ranking Alias");
        require(expression->window_spec()->partition_spec().size()==node.partition_spec().size() &&
            expression->window_spec()->order_spec().size()==node.order_spec().size(),
            "native Window expression specification differs from its actual operator");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(expression->window_spec()->partition_spec()[i]->fast_equals(*node.partition_spec()[i]),
                "native Window expression PARTITION differs from its actual operator");
        for (size_t i=0;i<node.order_spec().size();++i)
            require(expression->window_spec()->order_spec()[i]->fast_equals(*node.order_spec()[i]),
                "native Window expression ORDER differs from its actual operator");
        const auto frame=e::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
        require(frame && frame->frame_type()==c::RowFrame &&
            e::CurrentAccess::get().cast<const c::UnboundedPreceding>(frame->lower()) &&
            e::CurrentAccess::get().cast<const c::CurrentRow>(frame->upper()),
            "native Window first profile requires the analyzed ranking ROWS frame");
        require(std::find(ids.begin(),ids.end(),alias->expr_id())==ids.end(),
            "native Window result identity shadows an actual input/result");
        ids.push_back(alias->expr_id());
    }
}
}
d::unique_ptr<d::LogicalOperator> compile_native_window(d::Connection &connection,
        const e::window::WindowExec &node, d::unique_ptr<d::LogicalOperator> child, d::TableIndex index) {
    metadata(node);
    require(bool(child),"native Window requires its actual native child");
    child->ResolveOperatorTypes();
    const auto input=node.child()->output();
    require(child->types.size()==input.size(),"native Window child width differs");
    for (size_t i=0;i<input.size();++i)
        require(child->types[i].EqualsIncludingCollation(input[i]->data_type()),"native Window child type differs");
    const auto child_bindings=child->GetColumnBindings();
    const c::AttributeSeq attributes(input);
    auto window=d::make_uniq<d::LogicalWindow>(index);
    for (const auto &named : node.window_expressions()) {
        const auto alias=e::CurrentAccess::get().cast<const c::Alias>(named);
        const auto expression=e::CurrentAccess::get().cast<const c::WindowExpression>(alias->child());
        d::unique_ptr<d::Expression> bound=compile_native_ranking_window_expression(connection,*expression,attributes);
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(bound,[&](auto &reference, auto &value) {
            require(reference.Index()<child_bindings.size(),"native Window input slot is outside its actual child");
            value=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),child_bindings[reference.Index()]);
        });
        window->expressions.push_back(std::move(bound));
    }
    window->children.push_back(std::move(child));
    window->ResolveOperatorTypes();
    // DuckDB's partitioned Window has NO_ORDER; global FIXED_ORDER is not an
    // independent proof of every stronger trailing child-order key Spark
    // WindowExecBase promises. Restore the complete declared order natively.
    const auto bindings=window->GetColumnBindings();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(node.output()));
    d::vector<d::BoundOrderByNode> orders;
    for (const auto &key : node.output_ordering()) {
        auto order=compiler.compile_order(*compiler.bind_order(key));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(order.expression,[&](auto &reference, auto &value) {
            require(reference.Index()<bindings.size(),"native Window output ordering slot is outside its actual layout");
            value=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),bindings[reference.Index()]);
        });
        orders.push_back(std::move(order));
    }
    require(!orders.empty(),"native Window lost its declared output ordering");
    auto restored=d::make_uniq<d::LogicalOrder>(std::move(orders));
    restored->children.push_back(std::move(window));
    restored->ResolveOperatorTypes();
    return restored;
}

void NativeBatchPlanningRDD::seal_for_execution() const {
    auto access = e::CurrentAccess::get();
    (void)self();
    if (seal_state_ == SealState::Sealed) return;
    if (seal_state_ == SealState::Failed) c::PlanningFailure::rethrow(access, access.local(seal_failure_));
    if (seal_state_ == SealState::Sealing) throw std::logic_error("native RDD direct computation sealing is already in progress");
    seal_state_ = SealState::Sealing;
    try {
        const auto core = native_core();
        using Domain = NativeBatchRDD::DirectDomain;
        Domain domain = Domain::Shuffle;
        std::shared_ptr<const NativeRDDSealedCompute> capsule;
        std::vector<NativeFixedInputUris> inputs;
        std::shared_ptr<const NativeBatchRDD> boundary;
        auto expand_seed = self();
        const bool expanded = has_local_expand(*this);
        if (expanded) while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(expand_seed))
            expand_seed = narrow->parent();
        const bool inputless_expand = expanded && (access.cast<const NativeRangePlanningRDD>(expand_seed) ||
            access.cast<const NativeLocalTablePlanningRDD>(expand_seed) || access.cast<const NativeOneRowPlanningRDD>(expand_seed) ||
            access.cast<const NativeEmptyPlanningRDD>(expand_seed));
        const auto source_topk=access.cast<const NativeTakeOrderedPlanningRDD>(self());
        if (inputless_expand || (source_topk && find_native_partition_input(*source_topk->parent())) || find_native_partition_input(*this) || find_native_one_row_input(*this) || inputless_empty_chain(*this) || dynamic_cast<const NativeLocalTablePlanningRDD *>(this) || dynamic_cast<const NativeRangePlanningRDD *>(this)) {
            auto compiled = compile_native_rdd_region(*this);
            auto checked = std::move(compiled.computation);
            require(compiled.ports.empty() && compiled.source_port == 0 && checked->fragment().sources.empty(),
                "native inputless leaf computation fabricated external inputs");
            std::optional<uint32_t> recipe_partitions;
            if (const auto region = checked->region())
                for (const auto &node : region->nodes) if (node.partition_id) {
                    require(inputless_expand, "Region recipe direct binding requires its actual Expand seed");
                    recipe_partitions = uint32_t(get_num_partitions());
                }
            capsule = NativeRDDSealedCompute::prepare(std::move(checked), NativeRDDSealedCompute::Input::None,
                compiled.source_port, compiled.output_layout->storage_schema(), recipe_partitions);
            domain = recipe_partitions ? Domain::RegionRecipe :
                capsule->computation()->fragment().range_input ? Domain::Range :
                capsule->computation()->fragment().collection_partitions ? Domain::LocalCollection : Domain::Inputless;
        } else if (expanded && !access.cast<const NativeDataSourcePlanningRDD>(expand_seed)) {
            // A computed seed keeps its existing Worker-EP execution boundary.
            // One reachable file leaf does not prove one-to-one source splits
            // through Coalesce, Union, aggregation or selected Shuffle IO.
            domain = Domain::Shuffle; boundary = expand_seed->native_core();
        } else if (const auto window = find_native_window_input(*this)) {
            domain = Domain::Window; boundary = window->native_core();
        } else if (const auto coalesced = find_native_coalesced_input(*this)) {
            domain = Domain::Coalesced; boundary = coalesced->native_core();
        } else if (const auto union_rdd = find_native_union_input(*this)) {
            domain = Domain::Union; boundary = union_rdd->native_core();
        } else {
            const auto actual_inputs = task_inputs();
            // A single computed input is not a fixed-file boundary (for
            // example CollectLimit/TakeOrdered phases). Only the actual scan
            // boundary permits direct source binding; other domains retain
            // their existing Worker EP/selected Shuffle execution path.
            auto source_owner = self();
            for (;;) {
                if (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(source_owner)) source_owner = narrow->parent();
                else if (const auto aggregate = access.cast<const NativeAggregatePlanningRDD>(source_owner)) source_owner = aggregate->parent();
                else break;
            }
            const auto source = actual_inputs.size() == 1 && actual_inputs.front().owner == source_owner
                ? access.cast<const NativeDataSourcePlanningRDD>(source_owner) : nullptr;
            if (source) {
                const auto source_parts = source->partitions();
                const auto actual_parts = core->partitions();
                const auto fixed_parts = source->source_partitions();
                require(source_parts->size() == actual_parts->size() && source_parts->size() == fixed_parts.size(),
                    "native RDD direct source partition count differs from its actual core");
                for (size_t i = 0; i < source_parts->size(); ++i)
                    require(source_parts->at(i) == actual_parts->at(i) && source_parts->at(i)->index() == int32_t(i) &&
                        bool(std::dynamic_pointer_cast<const NativeSourceRDDPartition>(source_parts->at(i))),
                        "native RDD direct source partition identity differs from its actual core");
                auto compiled = compile_native_rdd_region(*this);
                inputs.reserve(fixed_parts.size());
                for (size_t i = 0; i < fixed_parts.size(); ++i)
                    inputs.push_back(native_fixed_uri_input(*fixed_parts[i], compiled.source_port));
                capsule = NativeRDDSealedCompute::prepare(std::move(compiled.computation), NativeRDDSealedCompute::Input::FixedSource,
                    compiled.source_port, compiled.output_layout->storage_schema());
                domain = Domain::FixedSource;
                boundary = source->native_core();
            }
        }
        // Publication owns only native values and the actual existing core.
        // No fallible work follows this single publication point.
        core->publish_direct_compute(domain, std::move(capsule), std::move(inputs), std::move(boundary));
        seal_state_ = SealState::Sealed;
    } catch (const std::bad_alloc &) {
        seal_state_ = SealState::Uninitialized; throw;
    } catch (const lemo::Cancelled &) {
        seal_state_ = SealState::Uninitialized; throw;
    } catch (...) {
        const auto original = std::current_exception();
        seal_state_ = SealState::Uninitialized;
        c::PlanningFailure::Ptr failure;
        try {
            failure = c::PlanningFailure::capture(access, original);
            seal_failure_ = access.member(failure);
        } catch (const std::bad_alloc &) { throw; }
        catch (const lemo::Cancelled &) { throw; }
        catch (...) { std::rethrow_exception(original); }
        seal_state_ = SealState::Failed;
        c::PlanningFailure::rethrow(access, failure);
    }
}

void NativeNarrowPlanningRDD::validate_input(e::SparkPlan::Ptr node, Ptr parent,
        NativeSortBinding::Ptr sort_binding, NativeLimitBinding::Ptr limit_binding,
        const std::shared_ptr<const NativeRDDPlanningServices> &services, const std::shared_ptr<SparkContext> &context) {
    auto access = e::CurrentAccess::get();
    if (const auto collector = access.cast<const e::CollectMetricsExec>(node)) {
        require(parent && parent->services() == services && parent->context() == context && !sort_binding && !limit_binding &&
            collector->child()->fast_equals(*parent->region()) && same_attributes(collector->child()->output(), parent->region()->output()),
            "CollectMetrics requires its actual same-query one-to-one parent");
        const auto layout = native_rdd_output_layout(parent);
        layout->validate(*parent, native_rdd_task_output_schema(*parent));
        return; // Kernel qualification is performed by the actual backend.
    }
    if (const auto filter = access.cast<const e::FilterExec>(node); filter && parent)
        qualify_native_filter_nullability(*filter, *parent);
    if (parent && has_local_expand(*parent)) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding) || access.cast<const e::ExpandExec>(node)),
            "Expand requires an actual row-local consumer or certified Limit/Sort cutoff");
        for (const auto &expression : node->expressions())
            require(expression && expression->deterministic(), "Expand requires deterministic row-local consumers");
    }
    if (const auto expand = access.cast<const e::ExpandExec>(node)) {
        require(parent && parent->services() == services && parent->context() == context &&
            !expand->projections().empty() && !sort_binding && !limit_binding &&
            node->children().size() == 1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(), parent->region()->output()),
            "Expand requires its actual complete same-query parent output");
        require(access.cast<const NativeDataSourcePlanningRDD>(parent) || access.cast<const NativeNarrowPlanningRDD>(parent) ||
            access.cast<const NativeShuffledPlanningRDD>(parent) || access.cast<const NativeJoinPlanningRDD>(parent) ||
            access.cast<const NativeBroadcastJoinPlanningRDD>(parent) || access.cast<const NativeAggregatePlanningRDD>(parent) ||
            access.cast<const NativeLocalTablePlanningRDD>(parent) || access.cast<const NativeRangePlanningRDD>(parent) ||
            access.cast<const NativeOneRowPlanningRDD>(parent) || access.cast<const NativeEmptyPlanningRDD>(parent) ||
            access.cast<const NativeUnionPlanningRDD>(parent) || access.cast<const NativeCoalescedPlanningRDD>(parent),
            "Expand parent has no installed complete-output qualification");
        const auto layout = native_rdd_output_layout(parent);
        layout->validate(*parent, native_rdd_task_output_schema(*parent));
        require(access.cast<const c::UnknownPartitioning>(expand->output_partitioning()) && expand->output_ordering().empty(),
            "Expand must not inherit its seed distribution or ordering");
        const auto output = expand->output();
        for (const auto &attribute : output)
            require(attribute && !native_value_codec_type(attribute->data_type()), "Expand requires direct native scalar output storage");
        for (const auto &projection : expand->projections()) {
            require(projection.size() == output.size(), "Expand projection width differs from output");
            for (size_t i = 0; i < projection.size(); ++i)
                require(projection[i] && projection[i]->resolved() && projection[i]->deterministic() &&
                    projection[i]->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
                    c::same_type_annotations(projection[i]->type_annotations(), output[i]->type_annotations()) &&
                    (output[i]->nullable() || !projection[i]->nullable()), "Expand projection type/nullability is not qualified");
        }
        return; // Native compilation and Worker restoration revalidate no-throw projection fields.
    }
    const auto topk = e::CurrentAccess::get().cast<const NativeTakeOrderedPlanningRDD>(parent);
    const auto coalesced = parent ? find_native_coalesced_input(*parent) : nullptr;
    const auto union_rdd = parent ? find_native_union_input(*parent) : nullptr;
    const auto window = parent ? find_native_window_input(*parent) : nullptr;
    if (window) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node)) && !sort_binding && !limit_binding,
            "native Window supports actual Project/Filter consumers only");
        for (const auto &expression : node->expressions()) require(expression && expression->deterministic(),
            "native Window requires deterministic Project/Filter consumers");
    }
    if (union_rdd) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "native Union requires actual P/F or a bound Limit/Sort consumer");
        for (const auto &expression : node->expressions()) require(expression && expression->deterministic(),
            "native Union requires deterministic Project/Filter consumers");
    }
    if (coalesced) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "native Coalesce requires actual P/F or a bound Limit/Sort consumer");
        for (const auto &expression : node->expressions()) require(expression && expression->deterministic(),
            "native Coalesce requires deterministic Project/Filter consumers");
    }
    if (topk) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "native TopK Final requires actual P/F or a bound Limit/Sort consumer");
        qualify_take_ordered_final_output(*topk);
    }
    if(parent && access.cast<const NativeWindowGroupLimitPlanningRDD>(parent)) {
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::SortExec>(node) && sort_binding)) && !limit_binding,
            "WindowGroupLimit consumers require deterministic P/F or an authenticated Sort");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "WindowGroupLimit requires deterministic local consumers");
    }
    const auto partition_input=parent?find_native_partition_input(*parent):NativeBatchPlanningRDD::Ptr{};
    if(partition_input)if(const auto sort=access.cast<const e::SortExec>(node)) {
        require(!sort->sort_order().empty() && sort->test_spill_frequency()<=0 &&
            (!sort->global() || (parent->get_num_partitions()>0 &&
             parent->region()->output_partitioning()->satisfies(*sort->required_child_distribution()[0]))),
            "partition Sort requires ordering and its prepared distribution without Spark test-spill hooks");
        for(const auto &key:sort->sort_order()) {
            const auto ref=access.cast<const c::AttributeReference>(key->child());
            require(ref && !native_value_codec_type(ref->data_type()),"partition Sort requires direct scalar AttributeReference keys");
        }
    }
    if(partition_input && (access.cast<const NativeRangePlanningRDD>(partition_input) || partition_input->get_num_partitions()>0))
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) || access.cast<const e::LocalLimitExec>(node) ||
            (access.cast<const e::GlobalLimitExec>(node) && parent->get_num_partitions()==1 &&
             access.cast<const c::SinglePartition>(parent->region()->output_partitioning())) ||
            (access.cast<const e::SortExec>(node) && sort_binding)) &&
            (!sort_binding || access.cast<const e::SortExec>(node)),
            "partition input requires P/F, LocalLimit, local Sort or actual Single GlobalLimit");
    if (parent && find_native_one_row_input(*parent))
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node) ||
            (access.cast<const e::BaseLimitExec>(node) && limit_binding) ||
            (access.cast<const e::SortExec>(node) && sort_binding)),
            "OneRowRelation requires actual P/F or a bound Limit/Sort consumer");
    if(parent && e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(parent))
        require(node && (::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node)),
            "Cartesian consumers support Project/Filter only");
    require(node && parent &&
        (e::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(parent) ||
         e::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeCartesianPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeBroadcastJoinPlanningRDD>(parent) ||
         e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(parent) ||
         (e::CurrentAccess::get().cast<const NativeLocalTablePlanningRDD>(parent)) || e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(parent) ||
         e::CurrentAccess::get().cast<const NativeOneRowPlanningRDD>(parent) || e::CurrentAccess::get().cast<const NativeEmptyPlanningRDD>(parent) || topk || coalesced || union_rdd || window) &&
        parent->services() == services && parent->context() == context,
        "native narrow backend requires its real same-query parent RDD");
}

bool native_expand_in_local_lineage(const NativeBatchPlanningRDD &root) { return has_local_expand(root); }
e::PlanningBorrow<const NativeNarrowPlanningRDD> native_expand_input(const NativeBatchPlanningRDD &root) {
    auto access = e::CurrentAccess::get();
    auto current = root.self();
    std::vector<e::PlanningBorrow<const NativeNarrowPlanningRDD>> prefix;
    e::PlanningBorrow<const NativeNarrowPlanningRDD> expand;
    while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(current)) {
        if (access.cast<const e::ExpandExec>(narrow->region())) { expand = narrow; break; }
        if (!::lemo::is_native_projection(narrow->region()) && !access.cast<const e::FilterExec>(narrow->region())) return {};
        prefix.push_back(narrow);
        current = narrow->parent();
    }
    if (!expand) return {};
    const auto parts = expand->partitions();
    require(parts->size() == size_t(expand->get_num_partitions()), "Expand actual partition domain differs");
    for (const auto &narrow : prefix) {
        const auto node = narrow->region();
        const auto parent = narrow->parent();
        require((::lemo::is_native_projection(node) || access.cast<const e::FilterExec>(node)) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "Expand prefix requires actual Project/Filter consumers");
        for (const auto &expression : node->expressions())
            require(expression && expression->deterministic(), "Expand requires deterministic Project/Filter consumers");
        require(narrow->context() == expand->context() && narrow->services() == expand->services() &&
            parent->context() == expand->context() && parent->services() == expand->services() &&
            node->children().size() == 1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(), parent->region()->output()),
            "Expand consumer lost its actual same-query physical input");
        if (const auto filter = e::CurrentAccess::get().cast<const e::FilterExec>(node))
            qualify_native_filter_nullability(*filter, *parent);
        const auto deps = narrow->dependencies();
        const auto dependency = deps->size() == 1 ?
            std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()) : nullptr;
        require(dependency && dependency->rdd() == parent->native_core() &&
            *narrow->partitions() == *parts && *parent->partitions() == *parts,
            "Expand consumer changed its actual one-to-one partition domain");
        for (size_t i = 0; i < parts->size(); ++i)
            require(dependency->get_parents(int32_t(i)) == std::vector<int32_t>{int32_t(i)},
                "Expand consumer changed its actual partition index");
    }
    return expand;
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

namespace lemo {
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_window_group_limit(duckdb::Connection &connection,
        const execution::window::WindowGroupLimitExec &node, duckdb::unique_ptr<duckdb::LogicalOperator> child,
        duckdb::TableIndex window_index, duckdb::TableIndex projection_index) {
    namespace d = duckdb;
    namespace c = catalyst;
    auto access = execution::CurrentAccess::get();
    const auto function = access.cast<const c::RankingWindowFunction>(node.rank_like_function());
    require(function && function->kind() == c::RankingWindowKind::RowNumber && node.limit() > 0 &&
        node.partition_spec().size() == 1 && !node.order_spec().empty(),
        "WindowGroupLimit first domain requires single-key ROW_NUMBER with positive N and ordering");
    require(bool(child) && window_index != projection_index, "WindowGroupLimit requires distinct native indexes and input");
    const auto input = node.child()->output();
    child->ResolveOperatorTypes();
    require(child->types.size() == input.size(), "WindowGroupLimit native input width differs");
    for (size_t i = 0; i < input.size(); ++i)
        require(child->types[i].EqualsIncludingCollation(input[i]->data_type()), "WindowGroupLimit native input type differs");
    require(bool(access.cast<const c::AttributeReference>(node.partition_spec()[0])),
        "WindowGroupLimit first domain requires a direct partition key");
    for (const auto &order : node.order_spec())
        require(bool(access.cast<const c::AttributeReference>(order->child())), "WindowGroupLimit first domain requires direct order keys");
    auto frame = c::NodeFactory<c::SpecifiedWindowFrame>::make(access, c::RowFrame,
        c::NodeFactory<c::UnboundedPreceding>::make(access), c::NodeFactory<c::CurrentRow>::make(access));
    auto spec = c::NodeFactory<c::WindowSpecDefinition>::make(access, node.partition_spec(), node.order_spec(), frame);
    auto expression = c::NodeFactory<c::WindowExpression>::make(access, bind_native_ranking_window(connection, function), spec);
    d::unique_ptr<d::Expression> rank = compile_native_ranking_window_expression(connection, *expression, c::AttributeSeq(input));
    const auto bindings = child->GetColumnBindings();
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(rank, [&](auto &reference, auto &value) {
        require(reference.Index() < bindings.size(), "WindowGroupLimit rank escaped its input slots");
        value = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), bindings[reference.Index()]);
    });
    auto window = d::make_uniq<d::LogicalWindow>(window_index);
    window->expressions.push_back(std::move(rank));window->children.push_back(std::move(child));window->ResolveOperatorTypes();
    const auto outputs = window->GetColumnBindings();
    auto predicate = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHANOREQUALTO,
        d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, outputs.at(input.size())),
        d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(node.limit())));
    auto filter = d::make_uniq<d::LogicalFilter>(std::move(predicate));filter->children.push_back(std::move(window));
    d::vector<d::unique_ptr<d::Expression>> columns;
    for (size_t i = 0; i < input.size(); ++i)
        columns.push_back(d::make_uniq<d::BoundColumnRefExpression>(input[i]->data_type(), outputs[i]));
    auto projection = d::make_uniq<d::LogicalProjection>(projection_index, std::move(columns));
    projection->children.push_back(std::move(filter));projection->ResolveOperatorTypes();
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(input));
    const auto projected = projection->GetColumnBindings();
    d::vector<d::BoundOrderByNode> orders;
    for (const auto &key : node.output_ordering()) {
        require(bool(access.cast<const c::AttributeReference>(key->child())),
            "WindowGroupLimit ordered candidate requires direct output order keys");
        auto order = compiler.compile_order(*compiler.bind_order(key));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(order.expression, [&](auto &reference, auto &value) {
            require(reference.Index() < projected.size(), "WindowGroupLimit ordering escaped its output slots");
            value = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), projected[reference.Index()]);
        });
        orders.push_back(std::move(order));
    }
    require(!orders.empty(), "WindowGroupLimit requires its declared input ordering");
    auto ordered = d::make_uniq<d::LogicalOrder>(std::move(orders));ordered->children.push_back(std::move(projection));
    ordered->ResolveOperatorTypes();return std::move(ordered);
}
}
