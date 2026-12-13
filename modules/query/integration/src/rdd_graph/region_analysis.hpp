#pragma once
#include "region_records.hpp"
#include "lemo/plan/source_partitions.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
namespace lemo { class NativeCartesianPlanningRDD; class NativeJoinPlanningRDD; class NativeWindowPlanningRDD; }
namespace lemo::native_rdd_execution_detail {
using BatchRDD = rdd::RDD<duckdb::DataChunk>;
RequestedRead locate_read(const e::PlanningBorrow<const NativeBatchPlanningRDD> &root,
        const std::vector<Region> &lineage, const NativeRDDPath &path);
void require(bool value, const char *message, const char *file=__builtin_FILE(), int line=__builtin_LINE());
void unmaterialized(const std::shared_ptr<BatchRDD> &node);
void one_to_one(const std::shared_ptr<BatchRDD> &child, const std::shared_ptr<BatchRDD> &parent);
void unmaterialized(NativeBatchPlanningRDD::Ptr node);
void one_to_one(NativeBatchPlanningRDD::Ptr child, NativeBatchPlanningRDD::Ptr parent);
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right);
e::PlanningBorrow<const NativeShuffledPlanningRDD> window_hash_reader(const e::PlanningBorrow<const NativeWindowPlanningRDD> &window);
e::PlanningBorrow<const NativeShuffledPlanningRDD> window_range_reader(const e::PlanningBorrow<const NativeWindowPlanningRDD> &window);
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
