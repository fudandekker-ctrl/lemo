#pragma once
#include "region_records.hpp"
#include "lemo/plan/physical_lowering.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
namespace lemo::native_rdd_execution_detail {
enum class OrderedBodyEncoding { None, AggregateCore, AggregateOutputSort, NestedLoopCore, NestedLoopOutputSort };
enum class ExpandEncoding { None, Body, MarkerBody, ZeroOutput };
enum class KeyedEncoding { None, LocalSort, Chain };
struct Encoding {
    e::PlanningBorrow<const NativeBatchPlanningRDD> root;
    p::PhysicalNodeKind kind;
    Schema schema;
    std::shared_ptr<const p::PhysicalNode> selected_node;
    std::optional<NativeRDDRegionSelection> selection;
    NativeRDDOutputLayout::Ptr layout;
    NativeRDDOutputLayout::Ptr union_common_layout;
    std::vector<p::FragmentInput> union_inputs;
    OrderedBodyEncoding ordered_body = OrderedBodyEncoding::None;
    KeyedEncoding keyed = KeyedEncoding::None;
    ExpandEncoding expand = ExpandEncoding::None;
    bool full_outer_stage = false;
};

} // namespace lemo::native_rdd_execution_detail
