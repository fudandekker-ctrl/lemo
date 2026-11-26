#include "physical_session_internal.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/task.hpp"
#include "cte_scopes.hpp"
#include <lemo/native_planning/state.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/result_modifier.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/function/window_function.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <set>

namespace lemo {
using namespace native_physical;
using namespace native_session_detail;

bool NativePlanningSession::Impl::same_columns(const p::Columns &a, const p::Columns &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i)
        if (a[i].value != b[i].value || !a[i].type.EqualsIncludingCollation(b[i].type) || a[i].nullable != b[i].nullable || a[i].role != b[i].role ||
            a[i].comparison.domain != b[i].comparison.domain || a[i].comparison.collation != b[i].comparison.collation ||
            a[i].comparison.nulls_equal != b[i].comparison.nulls_equal || a[i].comparison.nans_equal != b[i].comparison.nans_equal || a[i].comparison.decoded_type != b[i].comparison.decoded_type) return false;
    return true;
}

bool NativePlanningSession::Impl::same_slots(const std::vector<p::SlotBinding> &a, const std::vector<p::SlotBinding> &b) {
    if (a.size() != b.size()) return false;
    for (const auto &x : a) {
        const auto found = std::find_if(b.begin(),b.end(),[&](const p::SlotBinding &y) { return x.target_ordinal == y.target_ordinal; });
        if (found == b.end() || x.source_ordinal != found->source_ordinal || x.value != found->value) return false;
    }
    return true;
}

void NativePlanningSession::Impl::check_shared_request(const p::FragmentRequest &request) const {
    const auto frozen = shared_snapshots.find(request.node.id);
    require(frozen != shared_snapshots.end() && request.selected_node && request.selected_node->id() == request.node.id &&
        request.selected_node->kind() == request.kind && p::same_region_computation(*frozen->second,*request.selected_node),
        "shared contract differs from frozen computation");
    p::PhysicalNodePtr actual;
    if (request.kind == p::PhysicalNodeKind::SharedBoundary)
        actual = std::make_unique<p::SharedBoundaryNode>(request.node,dynamic_cast<const p::SharedBoundaryNode &>(*request.selected_node).parameters());
    else actual = std::make_unique<p::SharedReadNode>(request.node,dynamic_cast<const p::SharedReadNode &>(*request.selected_node).parameters());
    require(p::same_region_computation(*frozen->second,*actual) && request.inputs.size() == 1,
        "shared descriptor differs from frozen computation");
    const auto &declared = request.selected_node->inputs().front();
    const auto &described = request.node.inputs.front(); const auto &input = request.inputs.front();
    require(declared.producer == described.producer && input.producer == declared.producer && input.port == declared.port &&
        same_slots(declared.bindings,described.bindings) && same_slots(input.bindings,declared.bindings) &&
        same_columns(input.columns,declared.columns) && same_columns(input.source_columns,declared.columns),
        "shared input view differs from selected slots");
}

void NativePlanningSession::Impl::check_union_request(const p::FragmentRequest &request) const {
    if (request.kind != p::PhysicalNodeKind::UnionAll) {
        require(!request.union_phase,"Union phase attached to another computation"); return;
    }
    require(request.union_phase && request.selected_node && request.selected_node->kind() == request.kind &&
        request.selected_node->id() == request.node.id && request.inputs.size() == (*request.union_phase==p::UnionFragmentPhase::PartitionLocal?request.selected_node->inputs().size():1) && request.node.regions.empty(),
        "Union computation requires an explicit selected phase");
    const auto &selected = *request.selected_node;
    if(*request.union_phase==p::UnionFragmentPhase::PartitionLocal) {
        for(size_t i=0;i<request.inputs.size();++i) require(
            request.inputs[i].port==selected.inputs()[i].port &&
            request.inputs[i].producer==selected.inputs()[i].producer &&
            same_columns(request.inputs[i].columns,selected.inputs()[i].columns) &&
            same_slots(request.inputs[i].bindings,selected.inputs()[i].bindings),"local Union input differs");
        require(same_columns(request.node.outputs[0].columns,selected.outputs()[0].columns),"local Union output differs");
        return;
    }
    const auto &input = request.inputs.front();
    require(request.node.outputs[0].dataset == selected.outputs()[0].dataset &&
        same_columns(request.node.outputs[0].columns,selected.outputs()[0].columns),"Union output differs from selected computation");
    const auto branch = std::find_if(selected.inputs().begin(),selected.inputs().end(),
        [&](const p::InputPort &port) { return port.port == input.port && port.producer == input.producer; });
    require(branch != selected.inputs().end(),"Union phase has no declared branch anchor");
    if (*request.union_phase == p::UnionFragmentPhase::BranchProjection) {
        require(!request.public_result && same_columns(input.columns,branch->columns) && same_slots(input.bindings,branch->bindings),
            "Union branch projection differs from selected slots");
    } else {
        require(*request.union_phase == p::UnionFragmentPhase::Concatenate && input.ordering.empty() &&
            same_columns(input.columns,selected.outputs()[0].columns) && same_columns(input.source_columns,input.columns),
            "Union concatenation requires normalized intermediate columns");
        require(input.bindings.size() == input.columns.size(),"Union concatenation mapping width differs");
        for (size_t i = 0; i < input.columns.size(); ++i)
            require(input.bindings[i].source_ordinal == i && input.bindings[i].target_ordinal == i &&
                input.bindings[i].value == input.columns[i].value,"Union concatenation mapping is not identity");
    }
}

void NativePlanningSession::Impl::check_range_request(const p::FragmentRequest &request) {
    if (request.kind != p::PhysicalNodeKind::RangeBounds && request.kind != p::PhysicalNodeKind::RangeSummary && request.kind != p::PhysicalNodeKind::RangeRoute) return;
    require(request.selected_node && request.range,"Range computation contract is missing");
    const auto &range = *request.range; p::SortKeys keys; uint32_t buckets;
    if (request.kind == p::PhysicalNodeKind::RangeBounds) {
        const auto &spec = dynamic_cast<const p::RangeBoundsNode &>(*request.selected_node).parameters();
        require(range.role == (spec.phase==p::BoundsPhase::Partial?NativeRangeRole::PartialBounds:
            spec.phase==p::BoundsPhase::Final?NativeRangeRole::FinalBounds:NativeRangeRole::Bounds) && range.data_port == request.node.inputs[0].port &&
            range.sampled==(spec.algorithm==p::BoundsAlgorithm::SampledRangeV1) && range.bounds_port == 0 && range.bucket_column == 0,"Range Bounds role differs from selected computation");
        keys = spec.order; buckets = spec.buckets;
    } else {
        const auto &spec = dynamic_cast<const p::RangeRouteNode &>(*request.selected_node).parameters();
        const auto &columns = request.node.outputs[0].columns;
        const auto bucket = std::find_if(columns.begin(),columns.end(),[&](const p::PhysicalColumn &c) { return c.value == spec.bucket_output; });
        require(bucket != columns.end() && range.role == NativeRangeRole::Route && range.data_port == request.node.inputs[0].port &&
            range.sampled==spec.sampled && range.bounds_port == request.node.inputs[1].port && range.bucket_column == static_cast<uint32_t>(bucket-columns.begin()),
            "Range Route role differs from selected computation");
        keys = spec.order; buckets = spec.buckets;
    }
    require(!keys.empty() && range.key_type_identity==keys.front().comparison.domain && range.buckets == buckets && range.keys.size() == keys.size(),"Range slice differs from selected computation");
    for (size_t i = 0; i < keys.size(); ++i)
        require(range.keys[i].column_index == keys[i].value.ordinal && range.keys[i].descending == keys[i].descending &&
            range.keys[i].nulls_first == keys[i].nulls_first,"Range key differs from selected computation");
}

} // namespace lemo
