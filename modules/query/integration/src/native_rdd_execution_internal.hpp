#pragma once
#include "lemo/plan/physical_lowering.hpp"
#include "lemo/plan/capacity.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/compilation/execution_regions.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
namespace lemo { class NativeCartesianPlanningRDD; class NativeJoinPlanningRDD; class NativeWindowPlanningRDD; }
namespace lemo::native_rdd_execution_detail {
namespace p = physical;
namespace e = execution;
namespace c = catalyst;
using BatchRDD = rdd::RDD<duckdb::DataChunk>;
struct Region {
    e::PlanningBorrow<const NativeBatchPlanningRDD> root, boundary;
    e::PlanningBorrow<const NativeCoalescedPlanningRDD> coalesced;
    std::vector<e::SparkPlan::Ptr> steps;
    e::SparkPlan::Ptr boundary_node;
    std::vector<size_t> parents;
};
enum class AggregateEncoding { None, Core, OutputSort };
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
    AggregateEncoding aggregate = AggregateEncoding::None;
    KeyedEncoding keyed = KeyedEncoding::None;
    ExpandEncoding expand = ExpandEncoding::None;
    bool full_outer_stage = false;
};

bool same_comparison(const p::ComparisonSemantics &a,const p::ComparisonSemantics &b);
bool same_column(const p::PhysicalColumn &a,const p::PhysicalColumn &b);
bool same_columns(const p::Columns &a,const p::Columns &b);
bool same_bindings(const std::vector<p::SlotBinding> &a,const std::vector<p::SlotBinding> &b);
p::EncodedPhysicalFragment encode_selected_region(const p::FragmentRequest &, const Encoding &,
    p::PlanIdentity, p::SessionId);
struct RequestedRead {
    NativeRDDPath path;
    e::PlanningObjectIdentity occurrence;
    size_t region;
    std::optional<uint32_t> port;
};
RequestedRead locate_read(const e::PlanningBorrow<const NativeBatchPlanningRDD> &root,
        const std::vector<Region> &lineage, const NativeRDDPath &path);
void require(bool value, const char *message);
void unmaterialized(const std::shared_ptr<BatchRDD> &node);
void one_to_one(const std::shared_ptr<BatchRDD> &child, const std::shared_ptr<BatchRDD> &parent);
void unmaterialized(NativeBatchPlanningRDD::Ptr node);
void one_to_one(NativeBatchPlanningRDD::Ptr child, NativeBatchPlanningRDD::Ptr parent);
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right);
e::PlanningBorrow<const NativeShuffledPlanningRDD> window_hash_reader(const e::PlanningBorrow<const NativeWindowPlanningRDD> &window);
void validate_shuffle(const e::PlanningBorrow<const NativeShuffledPlanningRDD> &shuffle);
void validate_cartesian(const e::PlanningBorrow<const NativeCartesianPlanningRDD> &product);
void validate_join(const e::PlanningBorrow<const NativeJoinPlanningRDD> &join);
e::PlanningBorrow<const NativeShuffledPlanningRDD> aggregate_shuffle_reader(const e::PlanningBorrow<const NativeAggregatePlanningRDD> &aggregate);
void validate_aggregate(const e::PlanningBorrow<const NativeAggregatePlanningRDD> &aggregate);
std::vector<Region> regions(const e::PlanningBorrow<const NativeBatchPlanningRDD> &root);
std::vector<p::PhysicalSourcePartition> source_splits(const NativeDataSourcePlanningRDD &source);
std::vector<p::PhysicalSourcePartition> coalesced_source_splits(
        const NativeCoalescedPlanningRDD &coalesced, const NativeDataSourcePlanningRDD &source);
} // namespace lemo::native_rdd_execution_detail
