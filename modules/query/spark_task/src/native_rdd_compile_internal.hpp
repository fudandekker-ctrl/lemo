#pragma once
#include "lemo/execution/native_rdd_attributes.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/catalyst/expressions/sort_order.hpp"
namespace lemo::execution::window { class WindowExec; }
namespace lemo::native_rdd_compile_detail {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
using Correspondence = std::vector<NativeRDDTaskInput>;
enum class NativeRegionLineage { None, LocalSort, HashShuffle, FinalAggregate, HashOutput };
void require(bool value,const char *message);
void trace_partial_shuffle(e::PlanningOwnerAccess &, NativeBatchPlanningRDD::Ptr input,
                           uint32_t ordinal, const StorageSchema &, uint32_t buckets, int32_t shuffle_id);
using execution::native_rdd::same_attributes;
e::SparkPlan::Ptr copy_unary_region(const e::SparkPlan::Ptr &node, const NativeBatchPlanningRDD &parent);
bool same_native_output_slot(const NativeBatchPlanningRDD &owner, size_t left, size_t right);
void qualify_native_filter_nullability(const e::FilterExec &filter, const NativeBatchPlanningRDD &parent);
void qualify_take_ordered_final_output(const NativeTakeOrderedPlanningRDD &rdd);
using execution::native_rdd::same_key_reference;
bool inputless_empty_chain(const NativeBatchPlanningRDD &root);
NativeBatchPlanningRDD::Ptr local_owner(const NativeBatchPlanningRDD &rdd);
void collect_correspondence(const e::PlanningBorrow<const NativeBatchPlanningRDD> &rdd, const e::SparkPlan::Ptr &node,
        Correspondence &result, bool leaves_only);
e::PlanningBorrow<const NativeJoinPlanningRDD> computed_join_input_owner(const Correspondence &,
        e::SparkPlan::Ptr boundary, NativeBatchPlanningRDD::Ptr owner, size_t *matched_side = nullptr);
NativeRDDCompiledRegion compile_union_identity(const NativeUnionPlanningRDD &rdd,std::optional<size_t> branch,
        const std::optional<StorageSchema> &storage_schema);
std::optional<NativeRDDCompiledRegion> try_compile_coalesced_region(const NativeBatchPlanningRDD &rdd,
    const std::optional<StorageSchema> &storage_schema);
const NativeCoalescedPlanningRDD *find_native_coalesced_input(const NativeBatchPlanningRDD &root);
const NativeUnionPlanningRDD *find_native_union_input(const NativeBatchPlanningRDD &root);
const NativeWindowPlanningRDD *find_native_window_input(const NativeBatchPlanningRDD &root);
bool has_local_expand(const NativeBatchPlanningRDD &root);
NativeRDDCompiledRegion compose_expand_output(NativeRDDCompiledRegion producer, NativeRDDCompiledRegion consumer);
NativeRDDCompiledRegion compile_take_ordered_phase(const NativeTakeOrderedPlanningRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema);
NativeRDDCompiledRegion compile_take_ordered_shuffle(const NativeShuffledPlanningRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema);
NativeRDDCompiledRegion compile_collect_phase(const NativeCollectLimitPlanningRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema);
e::PlanningBorrow<const NativeShuffledPlanningRDD> final_hash_input(const NativeAggregatePlanningRDD &aggregate);
NativeRDDCompiledRegion compile_native_rdd_region_impl(const NativeRDDRegionSelection &selection,
        const std::optional<StorageSchema> &storage_schema,NativeRegionLineage lineage, bool separate_join_sort = false,
        bool prepare_direct_output = false);
NativeRDDCompiledRegion compile_native_aggregate_core_impl(const NativeAggregatePlanningRDD &rdd,
        const std::optional<StorageSchema> &storage_schema,NativeRegionLineage lineage);
void validate_window_metadata(const e::window::WindowExec &node);
} // namespace lemo::native_rdd_compile_detail
