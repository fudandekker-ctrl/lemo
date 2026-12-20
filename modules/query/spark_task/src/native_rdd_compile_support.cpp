#include "native_rdd_compile_internal.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/sort_exec.hpp"
#include <unordered_set>
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include <limits>
#include <numeric>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
using namespace native_rdd_compile_detail;
namespace native_rdd_compile_detail {
void require(bool value,const char *message) {if(!value)throw std::invalid_argument(message);}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
// For a direct unary edge, only the operator root needs a fresh execution
// identity. Prove the original edge before substituting the detached region.
e::SparkPlan::Ptr copy_unary_region(const e::SparkPlan::Ptr &node, const NativeBatchPlanningRDD &parent) {
    // Range equality does not include the resolved default parallelism.
    // Keep the independent leaf for the later physical partition proof.
    if (node->exists([](const e::SparkPlan::Ptr &item) {
            return dynamic_cast<const e::RangeExec *>(&*item) != nullptr;
        })) return clone_native_region(node);
    const auto children = node->children();
    const auto input = parent.region();
    require(children.size() == 1 && children[0]->fast_equals(*input) &&
        same_attributes(children[0]->output(), input->output()),
        "native unary RDD parent does not match the planned physical input");
    return node->make_copy({input});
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
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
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
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
void qualify_take_ordered_final_output(const NativeTakeOrderedPlanningRDD &rdd) {
    const auto actual=e::CurrentAccess::get().cast<const e::TakeOrderedAndProjectExec>(rdd.region());
    require(actual && rdd.phase_binding() && rdd.phase_binding()->scope()==NativeTakeOrderedScope::Final,
        "native TopK computed output requires its actual Final phase");
    rdd.phase_binding()->validate(*actual,*rdd.parent());
    const auto layout=prepare_native_rdd_output_layout(rdd.self());
    layout->validate_owner(rdd);
    require(same_attributes(layout->business_attributes(),actual->output()),
        "native TopK Final output differs from its actual physical output");
}
} // namespace native_rdd_compile_detail

void qualify_native_collection_final_output(const NativeBatchPlanningRDD &rdd) {
    auto access = e::CurrentAccess::get();
    if (const auto collect = access.cast<const NativeCollectLimitPlanningRDD>(rdd.self())) {
        const auto actual = access.cast<const e::CollectLimitExec>(rdd.region());
        require(actual && collect->phase_binding() && collect->phase_binding()->scope() == NativeCollectLimitScope::Final,
            "native Collect computed output requires its actual Final phase");
        collect->phase_binding()->validate(*actual, *collect->parent());
    } else if (const auto tail = access.cast<const NativeCollectTailPlanningRDD>(rdd.self())) {
        const auto actual = access.cast<const e::CollectTailExec>(rdd.region());
        require(actual && tail->phase_binding() && tail->phase_binding()->scope() == NativeCollectTailScope::Final,
            "native Tail computed output requires its actual Final phase");
        tail->phase_binding()->validate(*actual, *tail->parent());
    } else throw std::invalid_argument("native collection output requires an actual Collect or Tail RDD");
    const auto layout = prepare_native_rdd_output_layout(rdd.self());
    layout->validate_owner(rdd);
    require(rdd.get_num_partitions() == 1 && same_attributes(layout->business_attributes(), rdd.region()->output()),
        "native collection Final output differs from its actual public singleton result");
}

namespace native_rdd_compile_detail {
bool same_key_reference(const c::Attribute &reference, const c::Attribute &input) {
    // FinishAnalysis removes SubqueryAlias nodes without rewriting reference
    // qualifiers. BindReferences resolves by ExprId, never qualifier text.
    // BindReferences takes nullability from the actual input; a conservative
    // nullable reference remains legal after InferFilters strengthens its input.
    // Reject an unsound non-NULL reference and seal actual input facts separately.
    if (input.nullable() && !reference.nullable()) return false;
    return reference.with_qualifier({})->with_nullability(input.nullable())->fast_equals(*input.with_qualifier({}));
}
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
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
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
NativeBatchPlanningRDD::Ptr local_owner(const NativeBatchPlanningRDD &rdd) { return rdd.self(); }
} // namespace native_rdd_compile_detail

namespace native_rdd_compile_detail {
e::PlanningBorrow<const NativeJoinPlanningRDD> computed_join_input_owner(const Correspondence &allowed,
        e::SparkPlan::Ptr boundary, NativeBatchPlanningRDD::Ptr owner, size_t *matched_side) {
    for(const auto &candidate:allowed)if(const auto join=e::CurrentAccess::get().cast<const NativeJoinPlanningRDD>(candidate.owner)) {
        // A cutoff can pair a BroadcastExchange with the Join RDD producing
        // its payload. Only the actual binary Join exposes its input sides.
        if (!candidate.boundary->fast_equals(*join->region())) continue;
        require(candidate.boundary->children().size() == 2, "native Join physical child arity differs");
        for(size_t side=0;side<2;++side)if(join->computed_input(side!=0) &&
                candidate.boundary->children()[side]==boundary && (side?join->right_input():join->left_input())==owner) {
            if (matched_side) *matched_side = side;
            return join;
        }
    }
    return {};
}
void collect_correspondence(const e::PlanningBorrow<const NativeBatchPlanningRDD> &rdd, const e::SparkPlan::Ptr &node,
        Correspondence &result, bool leaves_only) {
    const auto region = rdd ? rdd->region() : e::SparkPlan::Ptr{};
    require(region && node && (node == region ||
            (node->fast_equals(*region) && same_attributes(node->output(), region->output()))),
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
        if(window->window_binding()->direct_hash_input())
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
        join->validate_inputs();
        for(size_t side=0;side<2;++side) {
            const auto input=side?join->right_input():join->left_input();
            if(join->computed_input(side!=0))result.push_back({node->children()[side],input});
            else collect_correspondence(input,node->children()[side],result,leaves_only);
        }
        return;
    }
    throw std::invalid_argument("native region contains an unknown RDD role");
}
} // namespace native_rdd_compile_detail

} // namespace lemo
