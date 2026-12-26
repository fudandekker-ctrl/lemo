#include "lemo/catalyst/expressions/native_integer_series.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "native_rdd_compile_internal.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include <functional>
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/spark_task/native_rdd_core.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/adaptive/optimize_shuffle_with_local_read.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/adaptive/broadcast_query_stage_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/joins/hashed_relation_broadcast_mode.hpp"
#include "lemo/rdd/dependency.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <numeric>
#include <climits>
#include <array>
#include "lemo/common/startup_trace.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/native_planning/state.hpp"
#include <limits>

namespace lemo {
execution::PlanningBorrow<const execution::exchange::BroadcastExchangeExec> native_broadcast_exchange(execution::SparkPlan::Ptr node) {
    auto access = execution::CurrentAccess::get();
    if (auto stage = access.cast<const execution::adaptive::BroadcastQueryStageExec>(node)) node = stage->broadcast();
    if (auto reused = access.cast<const execution::exchange::ReusedExchangeExec>(node)) node = reused->child();
    return access.cast<const execution::exchange::BroadcastExchangeExec>(node);
}
// Native RDD snapshots clone ordinary PP nodes, but an observation retains the
// actual source node that owns its registered accumulator. A deep TreeNode
// clone would silently create a second lazy collector under a Project/Join.
namespace {
struct RegionCloneTrace {
    uint64_t copied = 0, retained = 0;
    std::array<int32_t, 256> source_ids{};
    size_t recorded = 0;
    bool truncated = false;
    void visit(const execution::SparkPlan &node) {
        if (recorded < source_ids.size()) source_ids[recorded++] = node.id();
        else truncated = true;
    }
};
template<bool Trace>
execution::SparkPlan::Ptr clone_native_region_impl(execution::SparkPlan::Ptr node, RegionCloneTrace *trace) {
    if constexpr (Trace) trace->visit(*node);
    // ReusedExchange is a leaf with a hidden producer. A detached RDD
    // snapshot must not keep the executable producer or its LazyTry alive.
    auto access = execution::CurrentAccess::get();
    if (const auto view = access.cast<const execution::exchange::ReusedExchangeExec>(node);
            view && access.cast<const execution::exchange::BroadcastExchangeExec>(view->child())) {
        auto detached = access.cast<const execution::exchange::BroadcastExchangeExec>(
            clone_native_region_impl<Trace>(view->child(), trace));
        if constexpr (Trace) ++trace->copied;
        return catalyst::NodeFactory<execution::exchange::ReusedExchangeExec>::make(access, view->output(), detached);
    }
    const bool retained = bool(execution::CurrentAccess::get().cast<const execution::CollectMetricsExec>(node)) ||
        bool(execution::CurrentAccess::get().cast<const execution::adaptive::AQEShuffleReadExec>(node)) ||
        bool(execution::CurrentAccess::get().cast<const execution::adaptive::QueryStageExec>(node));
    if (retained) {
        if constexpr (Trace) ++trace->retained;
        return node;
    }
    if (const auto generated = execution::CurrentAccess::get().cast<const execution::GenerateExec>(node);
            generated && generated->native_output_rows_metric()) {
        if constexpr (Trace) ++trace->retained;
        return node;
    }
    execution::SparkPlan::Children children;
    for (auto child : node->children()) children.push_back(clone_native_region_impl<Trace>(child, trace));
    auto result = node->make_copy(std::move(children));
    if constexpr (Trace) ++trace->copied;
    return result;
}
} // namespace
execution::SparkPlan::Ptr clone_native_region(execution::SparkPlan::Ptr node) {
    if (!lemo_query_trace_enabled()) return clone_native_region_impl<false>(std::move(node), nullptr);
    RegionCloneTrace trace;
    const auto begin = std::chrono::steady_clock::now();
    const auto unix_begin = std::chrono::system_clock::now();
    const auto emit = [&](bool completed) noexcept {
        const auto end = std::chrono::steady_clock::now();
        log_planning_decision("native_region", "native_region_clone", [&](LogRecord &record) {
            std::string source_ids;
            for (size_t i = 0; i < trace.recorded; ++i) {
                if (i) source_ids += ',';
                source_ids += std::to_string(trace.source_ids[i]);
            }
            if (trace.recorded) record.field("root_plan_id", uint64_t(trace.source_ids[0]));
            record.field("copy_calls", trace.copied).field("retained_boundaries", trace.retained)
                .field("source_plan_ids", source_ids).field("ids_truncated", uint64_t(trace.truncated))
                .field("completed", uint64_t(completed))
                .field("begin_unix_ns", uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(unix_begin.time_since_epoch()).count()))
                .field("duration_ns", uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(end - begin).count()));
        });
    };
    try {
        auto result = clone_native_region_impl<true>(std::move(node), &trace);
        emit(true);
        return result;
    } catch (...) {
        emit(false);
        throw;
    }
}
namespace {
using execution::native_rdd::same_attributes;
using execution::native_rdd::same_key_reference;
namespace e = execution;
namespace c = catalyst;
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
std::vector<e::SparkPlan::Ptr> find_input_boundaries(const e::SparkPlan::Ptr &root) {
    require(bool(root), "native RDD requires a detached physical region");
    std::vector<e::SparkPlan::Ptr> result;
    const auto visit = [&](const auto &self, const e::SparkPlan::Ptr &node) -> void {
        if (execution::CurrentAccess::get().cast<const e::adaptive::AQEShuffleReadExec>(node)) {
            result.push_back(node); return;
        }
        if (execution::CurrentAccess::get().cast<const e::adaptive::BroadcastQueryStageExec>(node)) {
            result.push_back(node); return;
        }
        if (const auto collector = execution::CurrentAccess::get().cast<const e::CollectMetricsExec>(node)) {
            self(self, collector->child()); return;
        }
        if (execution::CurrentAccess::get().cast<const e::RDDScanExec>(node) || execution::CurrentAccess::get().cast<const e::EmptyRelationExec>(node) || execution::CurrentAccess::get().cast<const e::LocalTableScanExec>(node) || execution::CurrentAccess::get().cast<const e::RangeExec>(node)) {
            require(node->children().empty(), "native LocalTableScan must remain a leaf");return;
        }
        if (execution::CurrentAccess::get().cast<const e::datasources::v2::BatchScanExec>(node) ||
            execution::CurrentAccess::get().cast<const e::columnar::InMemoryTableScanExec>(node) ||
            execution::CurrentAccess::get().cast<const e::exchange::ShuffleExchangeExec>(node)) { result.push_back(node); return; }
        if(const auto union_node=execution::CurrentAccess::get().cast<const e::UnionExec>(node)) {
            require(union_node->children().size()<=128,"native Union exceeds the supported physical child domain");
            for(const auto &child:union_node->children())self(self,child);
            return;
        }
        if (const auto candidate=execution::CurrentAccess::get().cast<const e::window::WindowGroupLimitExec>(node)) {
            self(self,candidate->child());return;
        }
        const auto aggregate=execution::CurrentAccess::get().cast<const e::aggregate::HashAggregateExec>(node);
        const auto sort_aggregate=execution::CurrentAccess::get().cast<const e::aggregate::SortAggregateExec>(node);
        if (native_broadcast_exchange(node)) {
            result.push_back(node); return;
        }
        if (const auto join=execution::CurrentAccess::get().cast<const e::joins::BroadcastNestedLoopJoinExec>(node)) {
            require(e::joins::NativeBroadcastJoinSides(join->build_side()).supports(join->join_type()),
                "native BNLJ region requires Inner/Cross either build side, LeftOuter/LeftSemi/LeftAnti BuildRight or RightOuter BuildLeft");
            self(self,join->left());self(self,join->right());return;
        }
        if (const auto broadcast = execution::CurrentAccess::get().cast<const e::joins::BroadcastHashJoinExec>(node)) {
            require(e::joins::NativeBroadcastJoinSides(broadcast->build_side()).supports(broadcast->join_type()),
                "native broadcast region requires Inner/Cross either build side, LeftOuter/LeftSemi/LeftAnti BuildRight or RightOuter BuildLeft");
            self(self,broadcast->left());self(self,broadcast->right());return;
        }
        if (const auto cartesian = execution::CurrentAccess::get().cast<const e::joins::CartesianProductExec>(node)) {
            self(self, cartesian->left()); self(self, cartesian->right()); return;
        }
        const auto merge = execution::CurrentAccess::get().cast<const e::joins::SortMergeJoinExec>(node);
        if (merge) {
            require((execution::CurrentAccess::get().cast<const c::InnerLike>(merge->join_type()) || execution::CurrentAccess::get().cast<const c::LeftOuter>(merge->join_type()) ||
            execution::CurrentAccess::get().cast<const c::RightOuter>(merge->join_type()) || execution::CurrentAccess::get().cast<const c::FullOuter>(merge->join_type()) ||
            c::LeftSemiOrAnti::unapply(merge->join_type()) ||
            e::CurrentAccess::get().cast<const c::ExistenceJoin>(merge->join_type())) && !merge->is_skew_join(),
                "native SMJ requires ordinary Inner/Cross/LeftOuter/RightOuter/FullOuter/LeftSemi/LeftAnti");
            self(self,merge->left());self(self,merge->right());return;
        }
        const auto join = execution::CurrentAccess::get().cast<const e::joins::ShuffledHashJoinExec>(node);
        const bool supported = bool(execution::CurrentAccess::get().cast<const e::SampleExec>(node)) ||
            bool(aggregate) || bool(sort_aggregate) || bool(execution::CurrentAccess::get().cast<const e::window::WindowExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::CoalesceExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::TakeOrderedAndProjectExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::CollectLimitExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::CollectTailExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::BaseLimitExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::datasources::v2::MergeRowsExec>(node)) ||
            bool(execution::CurrentAccess::get().cast<const e::ExpandExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::ReplicateRowsExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::GenerateExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::joins::FullOuterStageExec>(node)) || bool(::lemo::is_native_projection(node)) || bool(execution::CurrentAccess::get().cast<const e::FilterExec>(node)) || bool(execution::CurrentAccess::get().cast<const e::SortExec>(node)) ||
            (join && (execution::CurrentAccess::get().cast<const c::InnerLike>(join->join_type()) ||
                execution::CurrentAccess::get().cast<const c::LeftOuter>(join->join_type()) || execution::CurrentAccess::get().cast<const c::RightOuter>(join->join_type()) || execution::CurrentAccess::get().cast<const c::FullOuter>(join->join_type()) || ((execution::CurrentAccess::get().cast<const c::LeftSemi>(join->join_type()) || execution::CurrentAccess::get().cast<const c::LeftAnti>(join->join_type())) && join->build_side()==c::BuildRight)) && !join->is_skew_join());
        if (!supported) throw std::invalid_argument(
            "native RDD supports only prepared Scan/Project/Filter/Sort/Window/HashAggregate/Inner/Cross/LeftOuter/RightOuter/FullOuter/LeftSemi/LeftAnti ShuffledHashJoin regions: " + node->simple_string(8) + " (root " + root->node_name() + ")");
        require(node->children().size() == (join ? 2U : 1U), "native physical region arity differs");
        for (const auto &child : node->children()) self(self,child);
    };
    visit(visit,root);return result;
}
} // namespace
NativeBatchPlanningRDD::BaseGCArgs NativeBatchPlanningRDD::prepare_base(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr region, std::vector<Ptr> inputs, NativeRDDCoreAttachment core) {
    if (!region) throw std::invalid_argument("native planning RDD requires its actual physical region");
    auto boundaries = find_input_boundaries(region);
    StoredBoundaries stored_boundaries;
    for (const auto &boundary : boundaries) stored_boundaries.push_back(access.member(boundary));
    auto stored_region = access.member(region);
    StoredInputs stored_inputs;
    auto prepared_core = catalyst::qualify_native(std::move(core));
    const auto dependencies = prepared_core.get().get()->dependencies();
    if (dependencies->size() != inputs.size())
        throw std::invalid_argument("native planning inputs differ from the original RDD dependencies");
    // A Cartesian map is an identity facade for an already qualified actual
    // computation, not another physical consumer of its recipe leaf.
    const auto cartesian_map = std::dynamic_pointer_cast<NativeCartesianMapRDD>(prepared_core.get().get());
    if (cartesian_map) {
        require(inputs.size() == 1 && inputs[0] && cartesian_map->parent() == inputs[0]->native_core() &&
            region->fast_equals(*inputs[0]->region()) && same_attributes(region->output(), inputs[0]->region()->output()) &&
            cartesian_map->input_schema() == prepare_native_rdd_output_schema(*inputs[0]),
            "Cartesian map facade changed its actual producer or complete output layout");
    }
    for (size_t i = 0; i < inputs.size(); ++i) {
        execution::PlanningRDD::Ptr input = inputs[i];
        if (!input) throw std::invalid_argument("native planning RDD has a null actual input");
        const auto partition_input=find_native_partition_input(*inputs[i]);
        if(!cartesian_map && partition_input && (access.cast<const NativeRangePlanningRDD>(partition_input) || partition_input->get_num_partitions()>0))
            require(bool(::lemo::is_native_projection(region)) || bool(access.cast<const execution::FilterExec>(region)) ||
                bool(access.cast<const execution::datasources::v2::MergeRowsExec>(region)) ||
                bool(access.cast<const execution::ExpandExec>(region)) || bool(access.cast<const execution::ReplicateRowsExec>(region)) || bool(access.cast<const execution::GenerateExec>(region)) || bool(access.cast<const execution::joins::FullOuterStageExec>(region)) || bool(access.cast<const execution::CollectMetricsExec>(region)) ||
                bool(access.cast<const execution::adaptive::AQEShuffleReadExec>(region)) ||
                bool(access.cast<const execution::aggregate::HashAggregateExec>(region)) ||
                bool(access.cast<const execution::aggregate::SortAggregateExec>(region)) ||
                bool(access.cast<const execution::window::WindowExec>(region)) ||
                bool(access.cast<const execution::window::WindowGroupLimitExec>(region)) ||
                bool(access.cast<const execution::joins::BroadcastHashJoinExec>(region)) ||
                bool(access.cast<const execution::joins::BroadcastNestedLoopJoinExec>(region)) ||
                bool(access.cast<const execution::LocalLimitExec>(region)) || bool(access.cast<const execution::GlobalLimitExec>(region)) ||
                (access.cast<const execution::SortExec>(region) &&
                 (!access.cast<const execution::SortExec>(region)->global() ||
                  (inputs[i]->get_num_partitions()>0 && inputs[i]->region()->output_partitioning()->satisfies(
                    *access.cast<const execution::SortExec>(region)->required_child_distribution()[0])))) ||
                bool(access.cast<const execution::CollectLimitExec>(region)) || bool(access.cast<const execution::CollectTailExec>(region)) ||
                bool(access.cast<const execution::TakeOrderedAndProjectExec>(region)) ||
                bool(access.cast<const execution::UnionExec>(region)) || bool(access.cast<const execution::CoalesceExec>(region)) ||
                (access.cast<const execution::exchange::ShuffleExchangeExec>(region) &&
                 (access.cast<const catalyst::SinglePartition>(region->output_partitioning()) ||
                  access.cast<const catalyst::HashPartitioning>(region->output_partitioning()) ||
                  access.cast<const catalyst::RangePartitioning>(region->output_partitioning()) ||
                  access.cast<const catalyst::RoundRobinPartitioning>(region->output_partitioning())) &&
                 !access.cast<const NativeCollectLimitPlanningRDD>(inputs[i])),
                "partition input requires a qualified narrow, collection or Exchange consumer");
        if (!cartesian_map && find_native_one_row_input(*inputs[i]))
            require(bool(::lemo::is_native_projection(region)) || bool(access.cast<const execution::FilterExec>(region)) ||
                bool(access.cast<const execution::datasources::v2::MergeRowsExec>(region)) ||
                bool(access.cast<const execution::ExpandExec>(region)) || bool(access.cast<const execution::ReplicateRowsExec>(region)) || bool(access.cast<const execution::GenerateExec>(region)) || bool(access.cast<const execution::joins::FullOuterStageExec>(region)) || bool(access.cast<const execution::CollectMetricsExec>(region)) ||
                bool(access.cast<const execution::adaptive::AQEShuffleReadExec>(region)) ||
                bool(access.cast<const execution::aggregate::HashAggregateExec>(region)) ||
                bool(access.cast<const execution::aggregate::SortAggregateExec>(region)) ||
                bool(access.cast<const execution::window::WindowExec>(region)) ||
                bool(access.cast<const execution::joins::BroadcastHashJoinExec>(region)) ||
                bool(access.cast<const execution::joins::BroadcastNestedLoopJoinExec>(region)) ||
                bool(access.cast<const execution::BaseLimitExec>(region)) || bool(access.cast<const execution::SortExec>(region)) ||
                bool(access.cast<const execution::CollectLimitExec>(region)) || bool(access.cast<const execution::CollectTailExec>(region)) ||
                bool(access.cast<const execution::TakeOrderedAndProjectExec>(region)) || bool(access.cast<const execution::UnionExec>(region)) ||
                bool(access.cast<const execution::CoalesceExec>(region)) || bool(access.cast<const execution::exchange::ShuffleExchangeExec>(region)),
                "OneRowRelation requires a qualified row-domain consumer");
        auto member = access.member(input);
        if (dependencies->at(i)->rdd_node() != inputs[i]->native_core()) {
            const auto window=access.cast<const e::window::WindowExec>(region);
            const auto sort=access.cast<const NativeNarrowPlanningRDD>(inputs[i]);
            const auto local=std::dynamic_pointer_cast<NativeWindowRDD>(dependencies->at(i)->rdd_node());
            require(window && window->uses_global_ntile_phases() && sort && local &&
                local->parent()==sort->parent()->native_core(),
                "native planning input does not name its actual dependency occurrence");
        }
        stored_inputs.push_back(member);
    }
    return {stored_region, std::move(stored_inputs), std::move(prepared_core), std::move(stored_boundaries)};
}
std::shared_ptr<NativeBatchRDD> NativeBatchPlanningRDD::native_core() const { return base_fields_.get<2>().get().get(); }
execution::SparkPlan::Ptr NativeBatchPlanningRDD::region() const {
    return execution::CurrentAccess::get().local(base_fields_.get<0>());
}
catalyst::PlanningChildrenView<const execution::PlanningRDD> NativeBatchPlanningRDD::inputs() const {
    return member_view(base_fields_.get<1>());
}
NativeBatchPlanningRDD::BatchRDDPtr NativeBatchPlanningRDD::core() const { return native_core(); }
int32_t NativeBatchPlanningRDD::id() const { return native_core()->id(); }
const std::shared_ptr<SparkContext> &NativeBatchPlanningRDD::context() const { return native_core()->context(); }
const std::shared_ptr<const NativeRDDPlanningServices> &NativeBatchPlanningRDD::services() const {
    return native_core()->services();
}
NativeBatchPlanningRDD::PartitionSnapshot NativeBatchPlanningRDD::partitions() const { return native_core()->partitions(); }
NativeBatchPlanningRDD::DependencySnapshot NativeBatchPlanningRDD::dependencies() const { return native_core()->dependencies(); }
int32_t NativeBatchPlanningRDD::get_num_partitions() const { return native_core()->get_num_partitions(); }
std::vector<std::string> NativeBatchPlanningRDD::preferred_locations(const rdd::Partition &partition) const {
    return native_core()->preferred_locations(partition);
}
std::shared_ptr<const rdd::Partitioner> NativeBatchPlanningRDD::partitioner() const { return native_core()->partitioner(); }
} // namespace lemo

namespace lemo {
execution::SparkPlan::Ptr NativeBatchPlanningRDD::input_boundary() const {
    const auto &stored = base_fields_.get<3>();
    if (stored.size() != 1) throw std::logic_error("multi-input native region has no singular input boundary");
    return execution::CurrentAccess::get().local(stored.front());
}
execution::PlanningBorrow<const execution::datasources::v2::BatchScanExec> NativeBatchPlanningRDD::scan_boundary() const {
    auto scan = execution::CurrentAccess::get().cast<const execution::datasources::v2::BatchScanExec>(input_boundary());
    if (!scan) throw std::logic_error("Shuffle boundary has no Scan boundary");
    return scan;
}
} // namespace lemo

namespace lemo {
namespace {
namespace d = duckdb;
std::shared_ptr<const NativeLocalRelationData> qualified_local_data(execution::PlanningBorrow<const e::LocalTableScanExec> scan, bool for_partition_execution = true) {
    require(scan && !scan->get_stream(), "native LocalTableScan requires a batch leaf");
    auto data=scan->rows()?native_local_relation_data(*scan->rows()):std::shared_ptr<const NativeLocalRelationData>{};
    if (!data) {
        require(scan->row_count()==0, "native empty LocalTableScan cardinality differs");
        return {};
    }
    const auto parallelism=scan->leaf_node_default_parallelism();
    if (for_partition_execution)
        require(!data->row_count() || (parallelism && *parallelism>0), "native LocalTableScan requires query-owned leafNodeDefaultParallelism");
    require(data->types().size()==scan->output().size() && data->row_count()==scan->row_count(),
        "native LocalTableScan collection schema/cardinality differs");
    // Zero-field rows occupy one private witness in the compiled collection.
    if (for_partition_execution) require(data->types().size()<=10000 && data->row_count()<=10000/std::max<size_t>(1,data->types().size()),
        "native LocalTableScan collection exceeds native fragment cell budget");
    const auto output=scan->output();
    std::vector<size_t> nonnull;
    for(size_t i=0;i<output.size();++i) {
        const auto annotations=output[i]->type_annotations();
        require(!annotations || (annotations->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
            annotations->fields().empty() && annotations->children().empty() && !annotations->contains_null()),
            "native LocalTableScan nested annotations require an owned collection proof");
        if(!output[i]->nullable())nonnull.push_back(i);
    }
    // Collection types carry no top-level NOT NULL contract. Ask DuckDB's
    // native vector validity kernel to prove the actual immutable snapshot;
    // do not extract or evaluate individual values in C++.
    if(!nonnull.empty())data->for_each_chunk([&](const d::DataChunk &chunk) {
        for(auto column:nonnull)require(!d::VectorOperations::HasNull(chunk.data[column]),
            "native LocalTableScan non-null output declaration contains NULL data");
    });
    return data;
}
} // namespace
std::shared_ptr<const NativeLocalRelationData> qualified_native_local_table_data(
        execution::PlanningBorrow<const execution::LocalTableScanExec> scan, bool for_partition_execution) {
    return qualified_local_data(scan, for_partition_execution);
}

NativeRangePlanningRDD::GCArgs NativeRangePlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const execution::RangeExec> node, NativePlanningServicesAttachment services) {
    require(bool(node), "native Range requires its actual physical node");
    auto region = access.cast<const execution::RangeExec>(clone_native_region(node));
    require(region && !region->range()->is_streaming(), "native Range requires a batch leaf");
    require(region->is_empty_range() || (region->num_slices()>0 && region->num_slices()<=10000),
        "native Range requires a positive numSlices within partition capacity");
    auto core = std::shared_ptr<NativeRangeRDD>(new NativeRangeRDD(services.context(), services.get(),
        region->is_empty_range()?0:region->num_slices()));
    require(region->output().size() == 1 && region->output()[0] && region->output()[0]->resolved() &&
        region->output()[0]->data_type() == d::LogicalType::BIGINT, "native Range requires one resolved BIGINT output");
    auto attribute = region->output()[0];
    require(bool(access.cast<const catalyst::AttributeReference>(attribute)), "native Range requires its actual AttributeReference output");
    const auto annotations = attribute->type_annotations();
    require(!annotations || (annotations->data_type() == d::LogicalType::BIGINT && annotations->fields().empty() &&
        annotations->children().empty() && !annotations->contains_null()), "native Range output annotations are not qualified");
    return prepare_base(access, region, {}, NativeRDDCoreAttachment(std::move(core)));
}
execution::PlanningBorrow<const execution::RangeExec> NativeRangePlanningRDD::range() const {
    return execution::CurrentAccess::get().cast<const execution::RangeExec>(region());
}
std::shared_ptr<NativeRangeRDD> NativeRangePlanningRDD::typed_core() const {
    return std::static_pointer_cast<NativeRangeRDD>(native_core());
}
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeRangePlanningRDD::source_rdd() const {
    throw std::logic_error("native Range owns an internal generator, not a fixed file source");
}
NativeOneRowPlanningRDD::GCArgs NativeOneRowPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, NativePlanningServicesAttachment services) {
    const auto scan = access.cast<const execution::RDDScanExec>(node);
    require(scan && scan->is_one_row() && scan->output().empty() && scan->children().empty() && !scan->get_stream(),
        "OneRowRelation requires its actual zero-column singleton scan");
    auto core=std::shared_ptr<NativeOneRowRDD>(new NativeOneRowRDD(services.context(),services.get()));
    return prepare_base(access,clone_native_region(node),{},NativeRDDCoreAttachment(std::move(core)));
}
NativeBatchPlanningRDD::Ptr find_native_partition_input(const NativeBatchPlanningRDD &root) {
    auto current=root.self();auto access=e::CurrentAccess::get();
    if(const auto collect=access.cast<const NativeCollectLimitPlanningRDD>(current))current=collect->parent();
    while(const auto narrow=access.cast<const NativeNarrowPlanningRDD>(current)) {
        if (const auto input = narrow->projection_filter_input()) {
            current = input;
            continue;
        }
        if (!access.cast<const execution::CollectMetricsExec>(narrow->region()) &&
            !access.cast<const execution::LocalLimitExec>(narrow->region()) &&
            !(access.cast<const execution::SortExec>(narrow->region()) &&
              (!access.cast<const execution::SortExec>(narrow->region())->global() ||
               narrow->parent()->region()->output_partitioning()->satisfies(
                   *access.cast<const execution::SortExec>(narrow->region())->required_child_distribution()[0]))) &&
            !(access.cast<const execution::GlobalLimitExec>(narrow->region()) && narrow->parent()->get_num_partitions()==1 &&
              access.cast<const catalyst::SinglePartition>(narrow->parent()->region()->output_partitioning())))return {};
        current=narrow->parent();
    }
    return access.cast<const NativeLocalTablePlanningRDD>(current) || access.cast<const NativeRangePlanningRDD>(current)?current:NativeBatchPlanningRDD::Ptr{};
}
execution::PlanningBorrow<const NativeOneRowPlanningRDD> find_native_one_row_input(const NativeBatchPlanningRDD &root) {
    auto current=root.self();
    auto access=execution::CurrentAccess::get();
    while(const auto narrow=access.cast<const NativeNarrowPlanningRDD>(current)) {
        if (const auto input = narrow->projection_filter_input()) {
            current = input;
            continue;
        }
        if (!access.cast<const execution::CollectMetricsExec>(narrow->region()) &&
           !access.cast<const execution::BaseLimitExec>(narrow->region()) &&
           !access.cast<const execution::SortExec>(narrow->region()))return {};
        current=narrow->parent();
    }
    return access.cast<const NativeOneRowPlanningRDD>(current);
}
NativeEmptyPlanningRDD::GCArgs NativeEmptyPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, NativePlanningServicesAttachment services, Ptr parent, Ptr right) {
    const auto collect=access.cast<const execution::CollectLimitExec>(node);
    if (const auto cartesian=access.cast<const execution::joins::CartesianProductExec>(node)) {
        require(parent && right && parent->context()==services.context() && right->context()==services.context() &&
            parent->services()==services.get() && right->services()==services.get() &&
            (parent->get_num_partitions()==0 || right->get_num_partitions()==0) &&
            cartesian->left()->fast_equals(*parent->region()) && cartesian->right()->fast_equals(*right->region()) &&
            same_attributes(cartesian->left()->output(),parent->region()->output()) &&
            same_attributes(cartesian->right()->output(),right->region()->output()),
            "native empty Cartesian requires its actual same-query zero-partition parent pair");
    } else if (collect) {
        require(parent && parent->context()==services.context() && parent->services()==services.get() &&
            collect->child()->fast_equals(*parent->region()) &&
            ((collect->limit() >= 0 && collect->offset() >= collect->limit()) || parent->get_num_partitions()==0), "native empty Collect has no actual empty branch");
    } else if(const auto topk=access.cast<const execution::TakeOrderedAndProjectExec>(node)) {
        require(parent && parent->context()==services.context() && parent->services()==services.get() &&
            (topk->offset() >= topk->limit() || parent->get_num_partitions()==0) &&
            topk->child()->fast_equals(*parent->region()), "native empty TopK has no actual zero-partition input");
        NativeTakeOrderedBinding::validate_source(*topk,*parent);
    } else if (const auto tail=access.cast<const execution::CollectTailExec>(node)) {
        require(parent && parent->context()==services.context() && parent->services()==services.get() &&
            tail->child()->fast_equals(*parent->region()) &&
            (tail->limit()==0 || parent->get_num_partitions()==0),
            "native empty Tail has no actual empty branch");
    } else require(bool(access.cast<const execution::EmptyRelationExec>(node)), "native empty leaf has no source proof");
    auto core=std::shared_ptr<NativeEmptyRDD>(new NativeEmptyRDD(services.context(),services.get(),
        bool(collect) || bool(access.cast<const execution::TakeOrderedAndProjectExec>(node)) ||
        bool(access.cast<const execution::CollectTailExec>(node))));
    auto base=prepare_base(access,clone_native_region(node),{},NativeRDDCoreAttachment(std::move(core)));
    std::get<3>(base).clear();
    return base;
}
NativeLocalTablePlanningRDD::GCArgs NativeLocalTablePlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const execution::LocalTableScanExec> node, NativePlanningServicesAttachment services) {
    require(bool(node), "native LocalTableScan requires its actual physical node");
    auto region = access.cast<const execution::LocalTableScanExec>(clone_native_region(node));
    auto data = qualified_local_data(region);
    auto parallelism = region->leaf_node_default_parallelism().value_or(0);
    // The parallel collection fragment only transports direct values.
    // Keep a bounded collection with codec values in the ordinary local fragment.
    if (data && std::any_of(data->types().begin(), data->types().end(), native_value_codec_type))
        parallelism = 1;
    auto core = std::shared_ptr<NativeLocalTableRDD>(new NativeLocalTableRDD(services.context(), services.get(),
        std::move(data), parallelism));
    return prepare_base(access, region, {}, NativeRDDCoreAttachment(std::move(core)));
}
execution::PlanningBorrow<const execution::LocalTableScanExec> NativeLocalTablePlanningRDD::scan() const {
    return execution::CurrentAccess::get().cast<const execution::LocalTableScanExec>(region());
}
std::shared_ptr<NativeLocalTableRDD> NativeLocalTablePlanningRDD::typed_core() const {
    return std::static_pointer_cast<NativeLocalTableRDD>(native_core());
}
const std::shared_ptr<const NativeLocalRelationData> &NativeLocalTablePlanningRDD::native_data() const { return typed_core()->native_data(); }
uint64_t NativeLocalTablePlanningRDD::slice_count() const { return typed_core()->slice_count(); }
int32_t NativeLocalTablePlanningRDD::leaf_node_default_parallelism() const { return typed_core()->leaf_node_default_parallelism(); }
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeLocalTablePlanningRDD::source_rdd() const {
    throw std::logic_error("native LocalTableScan owns an inline collection, not a fixed file source");
}
} // namespace lemo

namespace lemo {
namespace {
NativeBatchPlanningRDD::Ptr actual_parent(const NativeBatchPlanningRDD &view) {
    const auto children = view.inputs();
    if (children.size() != 1) throw std::logic_error("native planning RDD has no singular actual parent");
    return execution::CurrentAccess::get().cast<const NativeBatchPlanningRDD>(children[0]);
}
}
NativeNarrowPlanningRDD::GCArgs NativeNarrowPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, Ptr parent, NativePlanningServicesAttachment services,
        NativeSortBinding::Ptr sort_binding, NativeLimitBinding::Ptr limit_binding) {
    validate_input(node, parent, sort_binding, limit_binding, services.get(), services.context());
    require(node && parent, "native narrow RDD requires its real node and parent");
    execution::SparkPlan::Ptr region;
    if (access.cast<const execution::ProjectExec>(node) || access.cast<const execution::FilterExec>(node) ||
            access.cast<const execution::SortExec>(node)) {
        region = native_rdd_compile_detail::copy_unary_region(node, *parent);
    } else {
        region = clone_native_region(node);
    }
    require(region->children().size() == 1 && (::lemo::is_native_projection(region) ||
        access.cast<const execution::FilterExec>(region) || access.cast<const execution::SortExec>(region) ||
        access.cast<const execution::datasources::v2::MergeRowsExec>(region) ||
        access.cast<const execution::BaseLimitExec>(region) || access.cast<const execution::joins::FullOuterStageExec>(region) || access.cast<const execution::ExpandExec>(region) || access.cast<const execution::ReplicateRowsExec>(region) || access.cast<const execution::GenerateExec>(region) ||
        access.cast<const execution::CollectMetricsExec>(region) || access.cast<const execution::SampleExec>(region)), "native narrow RDD requires its actual supported unary region");
    require(services.get() == parent->services(), "native narrow parent belongs to different Task services");
    auto sort = access.cast<const execution::SortExec>(region);
    require(bool(sort) == bool(sort_binding), "native Sort RDD requires its actual immutable ordering certificate");
    if (sort) sort_binding->validate(*sort, parent->region()->output(), prepare_native_rdd_output_schema(*parent));
    auto limit = access.cast<const execution::BaseLimitExec>(region);
    require(bool(limit) == bool(limit_binding), "native Limit RDD requires its actual immutable phase binding");
    if (limit) limit_binding->validate(*limit, *parent);
    require(region->children()[0]->fast_equals(*parent->region()) &&
        same_attributes(region->children()[0]->output(), parent->region()->output()),
        "native narrow RDD parent does not match the planned physical input");
    auto stored_sort = access.member(sort_binding);
    auto stored_limit = access.member(limit_binding);
    auto core = std::shared_ptr<NativeNarrowRDD>(new NativeNarrowRDD(parent->native_core(), services.get()));
    Ptr input;
    if (::lemo::is_native_projection(region) || access.cast<const execution::FilterExec>(region)) {
        const auto narrow = access.cast<const NativeNarrowPlanningRDD>(parent);
        input = narrow ? narrow->projection_filter_input() : Ptr{};
        if (!input) input = parent;
    }
    return {prepare_base(access, region, {parent}, NativeRDDCoreAttachment(std::move(core))),
        {stored_sort, stored_limit, access.member(input)}};
}
NativeBatchPlanningRDD::Ptr NativeNarrowPlanningRDD::projection_filter_input() const {
    return execution::CurrentAccess::get().local(fields_.get<2>());
}
void NativeNarrowPlanningRDD::validate() const {
    validate_input(region(), parent(), sort_binding(), limit_binding(), services(), context());
}
NativeBatchPlanningRDD::Ptr NativeNarrowPlanningRDD::parent() const { return actual_parent(*this); }
std::shared_ptr<NativeNarrowRDD> NativeNarrowPlanningRDD::typed_core() const { return std::static_pointer_cast<NativeNarrowRDD>(native_core()); }
NativeSortBinding::Ptr NativeNarrowPlanningRDD::sort_binding() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
NativeLimitBinding::Ptr NativeNarrowPlanningRDD::limit_binding() const { return execution::CurrentAccess::get().local(fields_.get<1>()); }

NativeBatchPlanningRDD::Ptr NativeAggregatePlanningRDD::parent() const { return actual_parent(*this); }
std::shared_ptr<NativeAggregateRDD> NativeAggregatePlanningRDD::typed_core() const { return std::static_pointer_cast<NativeAggregateRDD>(native_core()); }
NativeAggregatePhaseBinding::Ptr NativeAggregatePlanningRDD::phase_binding() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
NativeAggregatePlanningRDD::GCArgs NativeAggregatePlanningRDD::prepare(execution::PlanningOwnerAccess &access, execution::SparkPlan::Ptr node,
        Ptr parent, NativePlanningServicesAttachment services, NativeAggregatePhaseBinding::Ptr binding) {
    require(node && parent && binding && services.get() == parent->services(), "native phase RDD requires its actual same-query binding");
    const auto source_hash = access.cast<const execution::aggregate::HashAggregateExec>(node);
    const auto source_sort = access.cast<const execution::aggregate::SortAggregateExec>(node);
    require(source_hash || source_sort, "native aggregate RDD requires its actual same-query phase owner");
    const auto input = parent->region()->output();
    const auto schema = prepare_native_rdd_output_schema(*parent);
    if (source_hash) binding->validate(*source_hash, input, schema);
    else binding->validate(*source_sort, input, schema);
    // The certificate owns the detached structural witness; execution gets a
    // separate root without recursively preparing the same child subtree again.
    // Role-specific producer/state/domain checks remain in binding validation.
    const auto frozen = binding->actual_plan();
    auto region = frozen->make_copy(frozen->children().to_vector());
    auto hash = access.cast<const execution::aggregate::HashAggregateExec>(region);
    auto sort = access.cast<const execution::aggregate::SortAggregateExec>(region);
    require(hash || sort, "native aggregate RDD requires its actual same-query phase owner");
    if (hash) binding->validate(*hash, input, schema);
    else binding->validate(*sort, input, schema);
    auto stored_binding = access.member(binding);
    auto core = std::shared_ptr<NativeAggregateRDD>(new NativeAggregateRDD(parent->native_core(), services.get()));
    return {prepare_base(access, region, {parent}, NativeRDDCoreAttachment(std::move(core))), {stored_binding}};
}
NativeBatchPlanningRDD::Ptr NativeAggregatePlanningRDD::boundary_rdd() const { return parent()->boundary_rdd(); }
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeAggregatePlanningRDD::source_rdd() const { return parent()->source_rdd(); }
std::vector<NativeRDDTaskInput> NativeAggregatePlanningRDD::task_inputs() const { return NativeBatchPlanningRDD::task_inputs(); }

NativeBatchPlanningRDD::Ptr NativeCollectLimitPlanningRDD::parent() const { return actual_parent(*this); }
std::shared_ptr<NativeCollectLimitRDD> NativeCollectLimitPlanningRDD::typed_core() const { return std::static_pointer_cast<NativeCollectLimitRDD>(native_core()); }
NativeCollectLimitBinding::Ptr NativeCollectLimitPlanningRDD::phase_binding() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
NativeCollectLimitPlanningRDD::GCArgs NativeCollectLimitPlanningRDD::prepare(execution::PlanningOwnerAccess &access, execution::SparkPlan::Ptr node,
        Ptr parent, NativePlanningServicesAttachment services, NativeCollectLimitBinding::Ptr binding) {
    require(node && parent && binding && services.get() == parent->services(), "native phase RDD requires its actual same-query binding");
    auto region = clone_native_region(node);
    auto actual = access.cast<const execution::CollectLimitExec>(region);
    require(bool(actual), "native phase RDD has a different physical owner");
    binding->validate(*actual, *parent);
    auto stored_binding = access.member(binding);
    auto core = std::shared_ptr<NativeCollectLimitRDD>(new NativeCollectLimitRDD(parent->native_core(), services.get()));
    return {prepare_base(access, region, {parent}, NativeRDDCoreAttachment(std::move(core))), {stored_binding}};
}
NativeBatchPlanningRDD::Ptr NativeCollectLimitPlanningRDD::boundary_rdd() const { return self(); }
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeCollectLimitPlanningRDD::source_rdd() const {
    throw std::logic_error("Collect phase consumes actual computed output, not a source scan");
}
std::vector<NativeRDDTaskInput> NativeCollectLimitPlanningRDD::task_inputs() const {
    if(find_native_partition_input(*this))return {};
    return {{region()->children()[0], parent()}};
}

NativeBatchPlanningRDD::Ptr NativeTakeOrderedPlanningRDD::parent() const { return actual_parent(*this); }
std::shared_ptr<NativeTakeOrderedRDD> NativeTakeOrderedPlanningRDD::typed_core() const { return std::static_pointer_cast<NativeTakeOrderedRDD>(native_core()); }
NativeTakeOrderedBinding::Ptr NativeTakeOrderedPlanningRDD::phase_binding() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
NativeTakeOrderedPlanningRDD::GCArgs NativeTakeOrderedPlanningRDD::prepare(execution::PlanningOwnerAccess &access, execution::SparkPlan::Ptr node,
        Ptr parent, NativePlanningServicesAttachment services, NativeTakeOrderedBinding::Ptr binding) {
    require(node && parent && binding && services.get() == parent->services(), "native phase RDD requires its actual same-query binding");
    const auto frozen = binding->actual();
    require(node->fast_equals(*frozen), "native TakeOrdered phase differs from its physical owner");
    auto region = frozen->make_copy(frozen->children().to_vector());
    auto actual = access.cast<const execution::TakeOrderedAndProjectExec>(region);
    require(bool(actual), "native phase RDD has a different physical owner");
    binding->validate(*actual, *parent);
    auto stored_binding = access.member(binding);
    auto core = std::shared_ptr<NativeTakeOrderedRDD>(new NativeTakeOrderedRDD(parent->native_core(), services.get()));
    return {prepare_base(access, region, {parent}, NativeRDDCoreAttachment(std::move(core))), {stored_binding}};
}
NativeBatchPlanningRDD::Ptr NativeTakeOrderedPlanningRDD::boundary_rdd() const { return self(); }
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeTakeOrderedPlanningRDD::source_rdd() const {
    throw std::logic_error("TakeOrdered phase consumes actual computed output, not a source scan");
}
std::vector<NativeRDDTaskInput> NativeTakeOrderedPlanningRDD::task_inputs() const {
    if(find_native_partition_input(*parent()))return {};
    return {{region()->children()[0], parent()}};
}
} // namespace lemo

namespace lemo {
namespace {
void validate_window_core(execution::PlanningBorrow<const execution::window::WindowExec> node,
        NativeBatchPlanningRDD::Ptr parent, NativeWindowBinding::Ptr binding, const std::shared_ptr<NativeWindowRDD> &core) {
    require(node && parent && binding && core->services() == parent->services() && core->context() == parent->context(),
        "native Window requires its actual same-query binding/parent");
    binding->validate(*node, *parent);
    const auto deps = core->dependencies();
    const auto dependency = deps->size() == 1 ?
        std::dynamic_pointer_cast<rdd::OneToOneDependency<duckdb::DataChunk>>(deps->front()) : nullptr;
    const auto parts = core->partitions();
    require(dependency && dependency->rdd() == parent->native_core() && *parts == *parent->partitions(),
        "native Window lost its complete actual OneToOne domain");
    for (size_t i = 0; i < parts->size(); ++i)
        require(parts->at(i)->index() == int32_t(i) && dependency->get_parents(int32_t(i)) == std::vector<int32_t>{int32_t(i)},
            "native Window changed its actual bucket partition mapping");
}
void validate_global_ntile_core(execution::PlanningBorrow<const execution::window::WindowExec> node,
        NativeBatchPlanningRDD::Ptr parent, NativeWindowBinding::Ptr binding,
        const std::shared_ptr<NativeBroadcastJoinRDD> &apply) {
    require(node && node->uses_global_ntile_phases() && parent && binding && apply &&
        apply->context()==parent->context() && apply->services()==parent->services(),
        "Global NTILE requires its actual same-query phase graph");
    binding->validate(*node,*parent);
    const auto sort=e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(parent);
    const auto local=std::dynamic_pointer_cast<NativeWindowRDD>(apply->stream());
    const auto prefix=std::dynamic_pointer_cast<NativeWindowRDD>(apply->build().parent());
    const auto gather=prefix?std::dynamic_pointer_cast<NativeShuffledRDD>(prefix->parent()):nullptr;
    const auto count=gather?std::dynamic_pointer_cast<NativeWindowRDD>(gather->parent()):nullptr;
    require(sort && local && prefix && gather && count && local->parent()==sort->parent()->native_core() &&
        count->parent()==local && gather->handle()->num_partitions()==1 && prefix->get_num_partitions()==1 &&
        *apply->partitions()==*sort->partitions() && *count->partitions()==*local->partitions(),
        "Global NTILE phases changed the Range, shared Local or complete Prefix partition domain");
}
}
NativeWindowPlanningRDD::GCArgs NativeWindowPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, Ptr parent, NativePlanningServicesAttachment services, NativeWindowBinding::Ptr binding) {
    require(node && parent, "native Window requires its actual physical node and parent");
    auto region = access.cast<const execution::window::WindowExec>(clone_native_region(node));
    auto stored_binding = access.member(binding);
    if (region->uses_global_ntile_phases()) {
        binding->validate(*region,*parent);
        const auto sort=access.cast<const NativeNarrowPlanningRDD>(parent);
        require(bool(sort),"Global NTILE lost its actual Range Sort owner");
        const auto local=std::shared_ptr<NativeWindowRDD>(new NativeWindowRDD(sort->parent()->native_core(),services.get()));
        const auto count=std::shared_ptr<NativeWindowRDD>(new NativeWindowRDD(local,services.get()));
        NativeBatchShuffleDependency::Options roles;
        roles.serializer=std::shared_ptr<serializer::Serializer>{};
        roles.shuffle_writer_processor=std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
        auto dependency=NativeBatchShuffleDependency::create(count,std::make_shared<rdd::ConstantPartitioner>(),roles);
        const StorageType bigint{StorageTypeId::BigInt};
        StorageSchema counts{{1,"__rank_partition",bigint,false},{2,"__rank_rows",bigint,false},{3,"__rank_groups",bigint,false}};
        const auto gather=std::shared_ptr<NativeShuffledRDD>(new NativeShuffledRDD(count,std::move(dependency),
            services.get(),std::move(counts)));
        const auto prefix=std::shared_ptr<NativeWindowRDD>(new NativeWindowRDD(gather,services.get()));
        StorageSchema metadata{{1,"__rank_partition",bigint,false},{2,"__rank_before_rows",bigint,false},
            {3,"__rank_before_groups",bigint,false},{4,"__rank_total",bigint,false}};
        const auto apply=std::shared_ptr<NativeBroadcastJoinRDD>(new NativeBroadcastJoinRDD(local,
            NativeBroadcastBuild(prefix,std::move(metadata)),services.get()));
        validate_global_ntile_core(region,parent,binding,apply);
        return {prepare_base(access,region,{parent},NativeRDDCoreAttachment(apply)),{stored_binding}};
    }
    auto core = std::shared_ptr<NativeWindowRDD>(new NativeWindowRDD(parent->native_core(), services.get()));
    validate_window_core(region, parent, binding, core);
    return {prepare_base(access, region, {parent}, NativeRDDCoreAttachment(std::move(core))), {stored_binding}};
}
NativeBatchPlanningRDD::Ptr NativeWindowPlanningRDD::parent() const { return actual_parent(*this); }
NativeWindowBinding::Ptr NativeWindowPlanningRDD::window_binding() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
std::shared_ptr<NativeWindowRDD> NativeWindowPlanningRDD::typed_core() const { return std::dynamic_pointer_cast<NativeWindowRDD>(native_core()); }
std::shared_ptr<NativeBroadcastJoinRDD> NativeWindowPlanningRDD::global_ntile_apply() const {
    return std::dynamic_pointer_cast<NativeBroadcastJoinRDD>(native_core());
}
void NativeWindowPlanningRDD::validate() const {
    auto node = execution::CurrentAccess::get().cast<const execution::window::WindowExec>(region());
    if (node && node->uses_global_ntile_phases()) {
        validate_global_ntile_core(node,parent(),window_binding(),global_ntile_apply());
        return;
    }
    validate_window_core(node, parent(), window_binding(), typed_core());
}
std::vector<NativeRDDTaskInput> NativeWindowPlanningRDD::task_inputs() const {
    validate();
    if (global_ntile_apply()) {
        const auto sorted=execution::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(parent());
        return {{region()->children()[0]->children()[0],sorted->parent()}};
    }
    if (execution::CurrentAccess::get().cast<const NativeWindowGroupLimitPlanningRDD>(parent()))
        return {{region()->children()[0],parent()}};
    if (window_binding()->direct_hash_input()) {
        auto sorted = execution::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(parent());
        return {{region()->children()[0]->children()[0], sorted->parent()}};
    }
    return {{region()->children()[0], parent()}};
}
} // namespace lemo

namespace lemo {
NativeDataSourcePlanningRDD::GCArgs NativeDataSourcePlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const execution::datasources::v2::BatchScanExec> scan, NativePlanningServicesAttachment services) {
    require(bool(scan), "native RDD backend requires its physical Scan");
    auto table = native_scan_source(scan->table());
    require(bool(table), "native source RDD requires its actual fixed-source Table");
    // Validate the pinned source before requesting the potentially filtered
    // partitions, then obtain the selected domain they actually refer to.
    validate_native_fixed_scan(*scan->scan(), table->relation());
    const auto inputs = scan->input_partitions();
    const auto input = validate_native_fixed_scan(*scan->selected_scan(), table->relation());
    require(!inputs.empty() && inputs.size() <= size_t(std::numeric_limits<int32_t>::max()),
        "native fixed source RDD requires its actual fixed input partitions");
    StoredPartitions stored;
    Partitions native_parts;
    for (const auto &part : inputs) {
        auto fixed = access.cast<const NativeFixedInputPartition>(part);
        require(bool(fixed), "native source RDD requires NativeFixedInputPartition");
        require(fixed->input() == input, "native Scan partition belongs to a different fixed input");
        stored.push_back(access.member(fixed));
        auto artifact = native_fixed_uri_input(*fixed, 0);
        native_parts.push_back(std::make_shared<NativeSourceRDDPartition>(int32_t(native_parts.size()),
            std::move(artifact), fixed->preferred_locations()));
    }
    auto region = access.cast<const execution::datasources::v2::BatchScanExec>(clone_native_region(scan));
    require(region && region->output().size() == input->definition().schema.size(),
        "native fixed source RDD requires an explicit full positional read layout");
    std::vector<uint32_t> mapping(region->output().size());
    std::iota(mapping.begin(), mapping.end(), uint32_t(0));
    auto stored_input = access.member(input);
    auto core = std::shared_ptr<NativeDataSourceRDD>(new NativeDataSourceRDD(services.context(), services.get(),
        std::move(native_parts), std::move(mapping)));
    return {prepare_base(access, region, {}, NativeRDDCoreAttachment(std::move(core))),
        Fields({stored_input, std::move(stored), c::qualify_native(scalar_storage_schema(input->definition().schema)), uint64_t(0)})};
}
NativeDataSourcePlanningRDD::GCArgs NativeDataSourcePlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const execution::columnar::InMemoryTableScanExec> scan,
        NativePlanningServicesAttachment services, StorageSchema schema, uint64_t generation, uint32_t partitions) {
    require(scan && generation && partitions && partitions <= 4096, "invalid native cache read domain");
    validate_storage_schema(schema);
    const auto attributes = scan->relation()->output();
    require(attributes.size() == schema.size(), "cache storage schema differs from its complete output");
    for (size_t i = 0; i < attributes.size(); ++i)
        require(schema[i].type == native_boundary_storage_type(attributes[i]->data_type()) &&
            (!schema[i].nullable || attributes[i]->nullable()), "cache storage column type or nullability differs");
    std::vector<uint32_t> mapping;
    for (const auto &attribute : scan->output()) {
        const auto slot = std::find_if(attributes.begin(), attributes.end(),
            [&](const auto &candidate) { return candidate->expr_id() == attribute->expr_id(); });
        require(slot != attributes.end() && (*slot)->data_type() == attribute->data_type() &&
            (!(*slot)->nullable() || attribute->nullable()), "cache projection differs from its stored column");
        mapping.push_back(static_cast<uint32_t>(slot - attributes.begin()));
    }
    Partitions parts;
    parts.reserve(partitions);
    for (uint32_t index = 0; index < partitions; ++index)
        parts.push_back(std::make_shared<NativeCachedRDDPartition>(static_cast<int32_t>(index), generation));
    auto core = std::shared_ptr<NativeDataSourceRDD>(new NativeDataSourceRDD(services.context(), services.get(),
        std::move(parts), std::move(mapping)));
    return {prepare_base(access, scan, {}, NativeRDDCoreAttachment(std::move(core))),
        Fields({nullptr, {}, c::qualify_native(std::move(schema)), generation})};
}
const StorageSchema &NativeDataSourcePlanningRDD::source_schema() const {
    return fields_.get<2>().get();
}
std::string NativeDataSourcePlanningRDD::source_identity() const {
    return cache_generation() ? "__native_cached_partition" : input()->table_name();
}
execution::SparkPlan::Attributes NativeDataSourcePlanningRDD::source_attributes() const {
    if (cache_generation())
        return execution::CurrentAccess::get().cast<const execution::columnar::InMemoryTableScanExec>(region())->relation()->output();
    return region()->output();
}
std::shared_ptr<NativeDataSourceRDD> NativeDataSourcePlanningRDD::typed_core() const {
    return std::static_pointer_cast<NativeDataSourceRDD>(native_core());
}
const std::vector<uint32_t> &NativeDataSourcePlanningRDD::output_to_source_column() const { return typed_core()->output_to_source_column(); }
execution::PlanningBorrow<const NativeFixedInput> NativeDataSourcePlanningRDD::input() const {
    return execution::CurrentAccess::get().local(fields_.get<0>());
}
catalyst::PlanningChildrenView<const NativeFixedInputPartition> NativeDataSourcePlanningRDD::source_partitions() const {
    return member_view(fields_.get<1>());
}
} // namespace lemo

namespace lemo {
namespace {
void validate_shuffle(execution::PlanningOwnerAccess &access, execution::SparkPlan::Ptr region,
        NativeBatchPlanningRDD::Ptr parent, NativeHashShuffleBinding::Ptr hash_binding, NativeRangeShuffleBinding::Ptr range_binding,
        execution::PlanningBorrow<const execution::CollectLimitExec> collect,
        execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec> topk, execution::PlanningBorrow<const execution::CollectTailExec> tail,
        const std::shared_ptr<NativeShuffledRDD> &core) {
    const auto &dependency = core->dependency(); const auto &handle = core->handle();
    require(handle && dependency->rdd() == parent->native_core() && core->services() == parent->services(),
        "native Gather parent identity differs");
    handle->validate(dependency);
    require(unsigned(bool(collect)) + unsigned(bool(topk)) + unsigned(bool(tail)) <= 1 &&
        !(range_binding && (collect || topk || tail)), "conflicting native Shuffle origins");
    if (tail) {
        auto candidate = access.cast<const NativeCollectTailPlanningRDD>(parent);
        require(candidate && candidate->phase_binding()->scope() == NativeCollectTailScope::Candidate &&
            region->fast_equals(*tail) && parent->get_num_partitions() > 1 && !hash_binding &&
            dynamic_cast<const rdd::ConstantPartitioner *>(dependency->partitioner().get()) && handle->num_partitions() == 1,
            "Tail internal Single Shuffle differs");
        candidate->phase_binding()->validate(*tail, *candidate->parent());
        return;
    }
    if (topk) {
        auto candidate = access.cast<const NativeTakeOrderedPlanningRDD>(parent);
        require(candidate && candidate->phase_binding()->scope() == NativeTakeOrderedScope::Candidate &&
            region->fast_equals(*topk) && parent->get_num_partitions() > 1 && !hash_binding &&
            dynamic_cast<const rdd::ConstantPartitioner *>(dependency->partitioner().get()) && handle->num_partitions() == 1,
            "native TakeOrdered internal Single Shuffle differs");
        candidate->phase_binding()->validate(*topk, *candidate->parent());
        return;
    }
    if (collect) {
        auto candidate = access.cast<const NativeCollectLimitPlanningRDD>(parent);
        require(region->fast_equals(*collect) && parent->get_num_partitions() > 1 && !hash_binding &&
            dynamic_cast<const rdd::ConstantPartitioner *>(dependency->partitioner().get()) && handle->num_partitions() == 1 &&
            same_attributes(region->output(), parent->region()->output()), "native Collect internal Single Shuffle differs");
        if (collect->limit() > 0) {
            require(candidate && candidate->phase_binding()->scope() == NativeCollectLimitScope::Candidate,
                "native Collect positive multi-input Shuffle requires Candidate producer");
            candidate->phase_binding()->validate(*collect, *candidate->parent());
        } else require(collect->limit() == -1 && collect->offset() > 0 && collect->child()->fast_equals(*parent->region()),
            "native Collect offset-only Shuffle requires its actual child");
        return;
    }
    auto exchange = access.cast<const execution::exchange::ShuffleExchangeExec>(region);
    require(exchange && region->children().size() == 1 && (range_binding || region->children()[0]->fast_equals(*parent->region())) &&
        same_attributes(region->output(), parent->region()->output()), "native Gather physical child differs");
    (void)prepare_native_rdd_output_schema(*parent, core->input_schema());
    require(!(hash_binding && range_binding),"Shuffle cannot have both Hash and Range bindings");
    if(range_binding) {
        range_binding->validate();
        require(region->fast_equals(*range_binding->actual()) && range_binding->parent()->native_core()==parent->native_core() &&
            dependency->partitioner()==range_binding->native_partitioner() &&
            handle->num_partitions()==range_binding->partitioner().num_partitions(),"native Range declaration partitioner differs");
    } else if (hash_binding) {
        auto hash = access.cast<const catalyst::HashPartitioning>(exchange->output_partitioning());
        require(hash && dynamic_cast<const rdd::PartitionIdPassthrough *>(dependency->partitioner().get()) &&
            hash->num_partitions() == handle->num_partitions(), "native Hash declaration partitioner differs");
        hash_binding->validate(*hash, parent->region()->output(), core->input_schema());
        if (lemo_query_trace_enabled() && hash_binding->input_ordinals().size() == 1 &&
                hash_binding->input_ordinals().front() == 0) {
            capture_log([&] {
                const auto partial = access.cast<const NativeAggregatePlanningRDD>(parent);
                if (!partial) return;
                const auto binding = partial->phase_binding();
                if (binding->phase() != catalyst::AggregateMode::Partial ||
                        binding->distinct_role() != NativeCountDistinctRole::LocalKeys ||
                        binding->group_input_ordinals().size() != 1 || binding->buffer_output_ordinals().empty() ||
                        binding->multi_distinct_count_upper()) return;
                native_rdd_compile_detail::trace_partial_shuffle(access, partial->parent(),
                    binding->group_input_ordinals().front(), core->input_schema(), hash->num_partitions(),
                    dependency->shuffle_id());
            });
        }
    } else if (const auto round_robin = access.cast<const catalyst::RoundRobinPartitioning>(exchange->output_partitioning())) {
        require(round_robin->num_partitions() > 1 && handle->num_partitions() == round_robin->num_partitions() &&
            dynamic_cast<const rdd::PartitionIdPassthrough *>(dependency->partitioner().get()),
            "native RoundRobin declaration partitioner differs");
    } else require(access.cast<const catalyst::SinglePartition>(exchange->output_partitioning()) &&
        dynamic_cast<const rdd::ConstantPartitioner *>(dependency->partitioner().get()) && handle->num_partitions() == 1,
        "native Single declaration partitioner differs");
}
}
NativeShuffledPlanningRDD::GCArgs NativeShuffledPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, Ptr parent, std::shared_ptr<NativeBatchShuffleDependency> dependency,
        NativePlanningServicesAttachment services, NativeHashShuffleBinding::Ptr hash, InternalOrigin origin, NativeRangeShuffleBinding::Ptr range) {
    require(node && parent, "native Gather requires its actual physical node and parent");
    execution::PlanningBorrow<const execution::CollectLimitExec> collect;
    execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec> topk;
    execution::PlanningBorrow<const execution::CollectTailExec> tail;
    if (const auto value = std::get_if<execution::PlanningBorrow<const execution::CollectLimitExec>>(&origin)) collect = *value;
    if (const auto value = std::get_if<execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec>>(&origin)) topk = *value;
    if (const auto value = std::get_if<execution::PlanningBorrow<const execution::CollectTailExec>>(&origin)) tail = *value;
    const auto candidate = topk ? access.cast<const NativeTakeOrderedPlanningRDD>(parent) : execution::PlanningBorrow<const NativeTakeOrderedPlanningRDD>{};
    const bool frozen_topk = candidate && topk == node && candidate->phase_binding()->actual() == topk;
    execution::SparkPlan::Ptr region;
    if (frozen_topk) region = node->make_copy(node->children().to_vector());
    else if (!range && !collect && !topk && !tail && access.cast<const execution::exchange::ShuffleExchangeExec>(node))
        region = native_rdd_compile_detail::copy_unary_region(node, *parent);
    else region = clone_native_region(node);
    auto stored_tail = access.member(tail);
    auto stored_hash = access.member(hash);
    auto stored_collect = access.member(collect);
    auto stored_topk = access.member(topk);
    auto stored_range = access.member(range);
    auto schema = prepare_native_rdd_output_schema(*parent);
    auto core = std::shared_ptr<NativeShuffledRDD>(new NativeShuffledRDD(parent->native_core(), std::move(dependency), services.get(), std::move(schema)));
    validate_shuffle(access, region, parent, hash, range, collect, topk, tail, core);
    return {prepare_base(access, region, {parent}, NativeRDDCoreAttachment(std::move(core))), {stored_hash, stored_collect, stored_topk,stored_range,stored_tail,{}}};
}
NativeShuffledPlanningRDD::GCArgs NativeShuffledPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::PlanningBorrow<const execution::adaptive::AQEShuffleReadExec> read,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD> source) {
    const auto stage = read ? access.cast<const execution::adaptive::ShuffleQueryStageExec>(read->child()) :
        execution::PlanningBorrow<const execution::adaptive::ShuffleQueryStageExec>{};
    const bool round_robin = source && bool(access.cast<const catalyst::RoundRobinPartitioning>(source->routing_partitioning()));
    const bool rectangular_read = read && (read->is_local_read() || read->has_skewed_partition());
    const bool keyed_rebalance = stage && source && source->hash_binding() && !read->is_local_read() &&
        stage->shuffle()->shuffle_origin() == execution::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL;
    require(stage && stage->is_materialized() && source && stage->read_source() == source &&
        (!rectangular_read || round_robin || keyed_rebalance) &&
        (source->hash_binding() || source->range_binding() || round_robin ||
            access.cast<const catalyst::SinglePartition>(source->routing_partitioning())) &&
        same_attributes(read->output(), source->region()->output()),
        "native AQE read requires its materialized Stage and exact native reader");
    auto exchange = source->actual_exchange();
    require(exchange && (stage->shuffle()->fast_equals(*exchange) || stage->shuffle()->execute()==source),
        "native AQE read changed its original Exchange");
    auto core = std::shared_ptr<NativeShuffledRDD>(new NativeShuffledRDD(source->parent()->native_core(),
        source->dependency(), source->services(), source->input_schema(),
        execution::NativePartitionSpecs::create(read->partition_specs()).get(), rectangular_read));
    return {prepare_base(access, read, {source->parent()}, NativeRDDCoreAttachment(std::move(core))),
        {access.member(source->hash_binding()), {}, {}, access.member(source->range_binding()), {}, access.member(exchange)}};
}
NativeBatchPlanningRDD::Ptr NativeShuffledPlanningRDD::parent() const { return actual_parent(*this); }
std::shared_ptr<NativeShuffledRDD> NativeShuffledPlanningRDD::typed_core() const { return std::static_pointer_cast<NativeShuffledRDD>(native_core()); }
NativeHashShuffleBinding::Ptr NativeShuffledPlanningRDD::hash_binding() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
NativeRangeShuffleBinding::Ptr NativeShuffledPlanningRDD::range_binding() const { return execution::CurrentAccess::get().local(fields_.get<3>()); }
execution::PlanningBorrow<const execution::exchange::ShuffleExchangeLike> NativeShuffledPlanningRDD::actual_exchange() const {
    auto access = execution::CurrentAccess::get();
    auto original = access.local(fields_.get<5>());
    return original ? original : access.cast<const execution::exchange::ShuffleExchangeLike>(region());
}
execution::PlanningBorrow<const catalyst::Partitioning> NativeShuffledPlanningRDD::routing_partitioning() const {
    const auto exchange = actual_exchange();
    return exchange ? exchange->output_partitioning() : region()->output_partitioning();
}
execution::PlanningBorrow<const execution::CollectTailExec> NativeShuffledPlanningRDD::tail_origin() const { return execution::CurrentAccess::get().local(fields_.get<4>()); }
execution::PlanningBorrow<const execution::CollectLimitExec> NativeShuffledPlanningRDD::collect_origin() const { return execution::CurrentAccess::get().local(fields_.get<1>()); }
execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec> NativeShuffledPlanningRDD::take_ordered_origin() const { return execution::CurrentAccess::get().local(fields_.get<2>()); }
const std::shared_ptr<NativeBatchShuffleDependency> &NativeShuffledPlanningRDD::dependency() const { return typed_core()->dependency(); }
const std::shared_ptr<const NativeShuffleHandle> &NativeShuffledPlanningRDD::handle() const { return typed_core()->handle(); }
const StorageSchema &NativeShuffledPlanningRDD::input_schema() const { return typed_core()->input_schema(); }
const std::vector<std::shared_ptr<const execution::ShufflePartitionSpec>> &NativeShuffledPlanningRDD::partition_specs() const { return typed_core()->partition_specs(); }
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeShuffledPlanningRDD::source_rdd() const {
    throw std::logic_error("Shuffle boundary has no fixed source RDD");
}
} // namespace lemo

namespace lemo {
namespace {
void qualify_coalesce_input(const e::CoalesceExec &node,const execution::PlanningBorrow<const NativeBatchPlanningRDD> &parent,
        const std::shared_ptr<const NativeRDDPlanningServices> &services,const std::shared_ptr<SparkContext> &context) {
    require(node.num_partitions()>0,"native Coalesce requires a positive requested partition count");
    require(parent && parent->services()==services && parent->context()==context,
        "native Coalesce parent belongs to another query");
    require(node.children().size()==1 && node.child()->fast_equals(*parent->region()) &&
        same_attributes(node.child()->output(),parent->region()->output()) &&
        same_attributes(node.output(),parent->region()->output()) &&
        node.output_ordering().empty(),"native Coalesce requires its actual physical child");
    if(node.num_partitions()==1) require(bool(execution::CurrentAccess::get().cast<const c::SinglePartition>(node.output_partitioning())),
        "native Coalesce lost its requested SinglePartition");
    else {
        const auto unknown=execution::CurrentAccess::get().cast<const c::UnknownPartitioning>(node.output_partitioning());
        require(unknown && unknown->num_partitions()==node.num_partitions(),"native Coalesce lost its requested unknown partitioning");
    }
    const auto parts=parent->partitions();
    require(parts->size()<=size_t(INT32_MAX),"native Coalesce parent partition domain overflow");
    for(size_t i=0;i<parts->size();++i)
        require(parts->at(i) && parts->at(i)->index()==int32_t(i),
            "native Coalesce requires actual contiguous parent partitions");
    const auto layout=prepare_native_rdd_output_layout(parent);
    layout->validate_owner(*parent);
    require(same_attributes(layout->business_attributes(),node.output()),
        "native Coalesce requires its actual complete business output");
}
void qualify_union_inputs(const e::UnionExec &node,const std::vector<execution::PlanningBorrow<const NativeBatchPlanningRDD>> &parents,
        const std::shared_ptr<const NativeRDDPlanningServices> &services,const std::shared_ptr<SparkContext> &context) {
    require(parents.size()<=128 && node.children().size()==parents.size(),
        "native Union requires at most 128 actual parent occurrences");
    const auto output=node.output();
    require(output.size()<=10000 && node.output_ordering().empty() &&
        bool(execution::CurrentAccess::get().cast<const c::UnknownPartitioning>(node.output_partitioning())),
        "native Union requires its actual business/unknown-partitioning output");
    std::vector<bool> nullable(output.size(),false);
    int64_t count=0;
    for(size_t side=0;side<parents.size();++side) {
        const auto &parent=parents[side];
        require(parent && parent->services()==services && parent->context()==context,
            "native Union parent belongs to another query");
        require(node.children()[side]->fast_equals(*parent->region()) &&
            same_attributes(node.children()[side]->output(),parent->region()->output()),
            "native Union parent differs from its actual physical child occurrence");
        const auto attributes=parent->region()->output();
        const auto layout=prepare_native_rdd_output_layout(parent);
        layout->validate_owner(*parent);
        require(attributes.size()==output.size() && same_attributes(layout->business_attributes(),attributes),"native Union requires each actual complete business output");
        for(size_t i=0;i<output.size();++i) {
            require(attributes[i] && output[i] && attributes[i]->resolved() && output[i]->resolved() &&
                attributes[i]->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
                c::same_type_annotations(attributes[i]->type_annotations(),output[i]->type_annotations()),
                "native Union requires exact aligned native types/annotations without implicit casts");
            nullable[i]=nullable[i] || attributes[i]->nullable();
        }
        const auto partitions=parent->partitions();
        require(partitions->size()<=size_t(INT32_MAX),
            "native Union parent partition domain overflow");
        for(size_t i=0;i<partitions->size();++i)
            require(partitions->at(i) && partitions->at(i)->index()==int32_t(i),
                "native Union requires each actual contiguous parent partition domain");
        count+=int64_t(partitions->size());
        require(count<=INT32_MAX,"native Union partition domain exceeds its signed index contract");
    }
    const auto first=parents.empty()?e::SparkPlan::Attributes{}:parents.front()->region()->output();
    for(size_t i=0;i<output.size();++i)
        require(output[i]->nullable()==nullable[i] &&
            output[i]->fast_equals(*first[i]->with_nullability(nullable[i])),
            "native Union output differs from actual first-side identity/nullable merge");
}
template<class Join>
void qualify_join(const Join &join,
        const execution::PlanningBorrow<const NativeShuffledPlanningRDD> &left, const execution::PlanningBorrow<const NativeShuffledPlanningRDD> &right,
        NativeBatchPlanningRDD::Ptr left_input, NativeBatchPlanningRDD::Ptr right_input) {
    require(left && right && left->context()==right->context() && left->services()==right->services(),
        "native Join requires its actual same-query shuffled parents");
    if (!left->hash_binding() || !right->hash_binding() ||
            !left->hash_binding()->hash().equals(right->hash_binding()->hash())) {
        const auto describe = [](const auto &reader) {
            const auto binding = reader->hash_binding();
            if (!binding) return std::string("no Hash binding");
            std::string result;
            for (const auto &type : binding->hash().physical_contract().key_types) {
                if (!result.empty()) result += ", ";
                result += type.ToString();
            }
            return result;
        };
        throw std::invalid_argument("native Join requires the same qualified native Hash family on both inputs; left: " +
            describe(left) + "; right: " + describe(right));
    }
    const auto validate_side = [&](const execution::PlanningBorrow<const NativeShuffledPlanningRDD> &shuffle,
            NativeBatchPlanningRDD::Ptr input, const e::SparkPlan::Expressions &keys) {
        const auto physical=execution::CurrentAccess::get().cast<const e::exchange::ShuffleExchangeExec>(shuffle->actual_exchange());
        const auto hash=physical ? execution::CurrentAccess::get().cast<const c::HashPartitioning>(physical->output_partitioning()) : execution::PlanningBorrow<const c::HashPartitioning>{};
        require(hash && shuffle->hash_binding(), "native Join requires its real Hash Exchange");
        shuffle->hash_binding()->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
        shuffle->handle()->validate(shuffle->dependency());
        require(dynamic_cast<const rdd::PartitionIdPassthrough *>(shuffle->dependency()->partitioner().get()) &&
            shuffle->handle()->num_partitions()==hash->num_partitions(), "native Join Shuffle declaration differs from Hash partitioner");
        require(keys.size()==shuffle->hash_binding()->key_expr_ids().size(), "native Join requires exact complete ordered Hash key pairs");
        for (size_t i=0;i<keys.size();++i) {
            require(NativeJoinPlanningRDD::matches_hash_input_key(input, shuffle, i, keys[i]),
                "native Join key differs from its exact Hash input occurrence");
        }
        const auto parts=shuffle->partitions();
        require(parts->size()==shuffle->partition_specs().size(), "native Join read domain differs from its partitions");
        int32_t end=0;
        for(size_t i=0;i<parts->size();++i) {
            const auto part=std::dynamic_pointer_cast<const NativeShuffledRDDPartition>(parts->at(i));
            const auto spec=part ? std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(part->spec()) : nullptr;
            require(part && spec && part->spec()==shuffle->partition_specs()[i] && part->index()==int32_t(i) &&
                spec->start_reducer_index==end && spec->end_reducer_index>end && spec->end_reducer_index<=hash->num_partitions(),
                "native Join requires a complete consecutive reducer cover");
            end=spec->end_reducer_index;
        }
        require(end==hash->num_partitions(),"native Join read omitted reducers");
    };
    validate_side(left,left_input,join.left_keys());validate_side(right,right_input,join.right_keys());
    require(left->get_num_partitions()==right->get_num_partitions(), "native Join cannot zip unequal partition counts");
    for(size_t i=0;i<left->partition_specs().size();++i) {
        const auto l=std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(left->partition_specs()[i]);
        const auto r=std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(right->partition_specs()[i]);
        require(l && r && l->start_reducer_index==r->start_reducer_index && l->end_reducer_index==r->end_reducer_index,
            "native Join cannot zip different reducer intervals");
    }
}
} // namespace

namespace {
void qualify_broadcast_parent(NativeBatchPlanningRDD::Ptr parent,bool complete_build=false) {
    auto access=execution::CurrentAccess::get();
    auto leaf=parent;
    while(const auto narrow=access.cast<const NativeNarrowPlanningRDD>(leaf)) {
        if(access.cast<const e::joins::FullOuterStageExec>(narrow->region())) break;
        require(narrow->native_core()->get_storage_level()->equals(*storage::StorageLevel::none()) &&
            !narrow->native_core()->is_checkpointed_and_materialized(),"native broadcast input does not support cached/checkpointed lineage");
        if (const auto generate = access.cast<const e::GenerateExec>(narrow->region())) {
            const auto series = access.cast<const c::NativeIntegerSeriesGenerator>(generate->generator());
            require(complete_build && series && series->lateral_ordinal(),
                "native broadcast Generate requires its decorrelated ordinal build");
            narrow->validate();
            leaf = narrow->parent();
            continue;
        }
        const auto sort=access.cast<const e::SortExec>(narrow->region());
        const auto limit=access.cast<const e::BaseLimitExec>(narrow->region());
        if(sort || limit) {
            // These are complete computed outputs, not row-local steps to
            // replay inside the Join or a newly discovered fixed-file scan.
            narrow->validate();
            if(sort) {
                require(bool(narrow->sort_binding()),"broadcast Sort input lost its native binding");
                narrow->sort_binding()->validate(*sort,narrow->parent()->region()->output(),
                    prepare_native_rdd_output_schema(*narrow->parent()));
            } else {
                require(bool(narrow->limit_binding()),"broadcast Limit input lost its phase binding");
                narrow->limit_binding()->validate(*limit,*narrow->parent());
            }
            // Inspect the remaining lineage for cache and producer eligibility;
            // the Join still consumes parent itself as its complete cutoff.
            leaf=narrow->parent();continue;
        }
        require(::lemo::is_native_projection(narrow->region()) ||
            access.cast<const e::FilterExec>(narrow->region()),
            "native broadcast input requires P/F or an authenticated computed producer");
        for(const auto &expression:narrow->region()->expressions())
            require(expression && expression->deterministic(),"native broadcast input requires deterministic Project/Filter");
        leaf=narrow->parent();
    }
    // Each computed producer already owns its validated layout and actual RDD
    // dependencies. The entry materializes its complete output in the existing
    // Broadcast exchange; it must not be mistaken for a fresh fixed scan.
    const auto coalesced=access.cast<const NativeCoalescedPlanningRDD>(leaf);
    if(coalesced) {
        const auto node=access.cast<const e::CoalesceExec>(coalesced->region());
        require(node && node->num_partitions()>0,
            "broadcast Coalesce requires its actual positive-count physical owner");
        coalesced->validate();qualify_broadcast_parent(coalesced->parent());
    }
    const auto full=access.cast<const NativeNarrowPlanningRDD>(leaf);
    const bool full_stage=full && access.cast<const e::joins::FullOuterStageExec>(full->region());
    if(full_stage)full->validate();
    const bool supported=full_stage || access.cast<const NativeDataSourcePlanningRDD>(leaf) ||
        access.cast<const NativeRangePlanningRDD>(leaf) || access.cast<const NativeWindowPlanningRDD>(leaf) ||
        access.cast<const NativeAggregatePlanningRDD>(leaf) || access.cast<const NativeJoinPlanningRDD>(leaf) ||
        access.cast<const NativeBroadcastJoinPlanningRDD>(leaf) || access.cast<const NativeShuffledPlanningRDD>(leaf) ||
        access.cast<const NativeCollectLimitPlanningRDD>(leaf) || access.cast<const NativeTakeOrderedPlanningRDD>(leaf) ||
        access.cast<const NativeOneRowPlanningRDD>(leaf) || access.cast<const NativeLocalTablePlanningRDD>(leaf) ||
        access.cast<const NativeUnionPlanningRDD>(leaf) || access.cast<const NativeEmptyPlanningRDD>(leaf) || coalesced ||
        // The region builder verifies each Cartesian partition against its
        // two map dependencies. Broadcast reads the completed product.
        access.cast<const NativeCartesianPlanningRDD>(leaf);
    if (!supported)
        throw std::invalid_argument("native broadcast input has an unsupported producer: " + leaf->region()->node_name());
    require((!complete_build || parent->get_num_partitions()>0) && leaf->native_core()->get_storage_level()->equals(*storage::StorageLevel::none()) &&
        !leaf->native_core()->is_checkpointed_and_materialized(),"native broadcast input requires a positive uncached actual native producer domain");
}
bool matches_broadcast_build(e::PlanningBorrow<const e::exchange::BroadcastExchangeExec> exchange,
        NativeBatchPlanningRDD::Ptr build) {
    if(!exchange || !build)return false;
    const auto matches_parent=[&](const NativeBatchPlanningRDD::Ptr &parent) {
        return parent && same_attributes(exchange->output(),parent->region()->output()) &&
            (exchange->child()->fast_equals(*parent->region()) || exchange->child()->execute()==parent);
    };
    const auto empty=e::CurrentAccess::get().cast<const NativeCoalescedPlanningRDD>(build);
    if(empty && empty->parent()->get_num_partitions()==0) {
        // The empty Broadcast build owns an explicit one-partition wrapper.
        // Compare the actual source before considering the ordinary facade:
        // a detached Exchange snapshot must never execute its unbound clone.
        const auto node=e::CurrentAccess::get().cast<const e::CoalesceExec>(empty->region());
        if(!node || node->num_partitions()!=1 || !matches_parent(empty->parent()))return false;
        empty->validate();
        return same_attributes(exchange->output(),empty->region()->output());
    }
    return matches_parent(build);
}
}
NativeBroadcastJoinPlanningRDD::GCArgs NativeBroadcastJoinPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, Ptr stream, Ptr build, NativeBroadcastBuild declaration,
        NativePlanningServicesAttachment services) {
    require(node && stream && build && stream->services()==services.get() && build->services()==services.get() &&
        stream->context()==build->context() && declaration.parent()==build->native_core() &&
        declaration.schema()==prepare_native_rdd_output_schema(*build),"native broadcast mixes query/build ownership or schema");
    qualify_broadcast_parent(stream);qualify_broadcast_parent(build,true);
    const auto hash=access.cast<const e::joins::BroadcastHashJoinExec>(node);
    const auto loop=access.cast<const e::joins::BroadcastNestedLoopJoinExec>(node);
    require(hash || loop,"native broadcast requires its selected Hash/NestedLoop physical Join");
    const e::joins::NativeBroadcastJoinSides sides(hash?hash->build_side():loop->build_side());
    const auto exchange=access.cast<const e::exchange::BroadcastExchangeExec>(node->children()[sides.build_index]);
    if (exchange && !exchange->child()->fast_equals(*build->region())) {
        auto parent=build;
        if (const auto empty=access.cast<const NativeCoalescedPlanningRDD>(build)) {
            if (empty->parent()->get_num_partitions()==0) parent=empty->parent();
        }
        if (!exchange->child()->fast_equals(*parent->region())) {
            require(exchange->child()->execute()==parent && same_attributes(exchange->output(),parent->region()->output()),
                "native broadcast build facade differs from its actual RDD");
            auto children=node->children().to_vector();
            children[sides.build_index]=exchange->make_copy({parent->region()});
            node=node->make_copy(std::move(children));
        }
    }
    auto region=clone_native_region(node);
    require(access.cast<const e::joins::BroadcastHashJoinExec>(region) || access.cast<const e::joins::BroadcastNestedLoopJoinExec>(region),
        "native broadcast requires its selected Hash/NestedLoop physical Join");
    auto core=std::shared_ptr<NativeBroadcastJoinRDD>(new NativeBroadcastJoinRDD(stream->native_core(),declaration,services.get()));
    return {prepare_base(access,region,{stream},NativeRDDCoreAttachment(std::move(core))),
        {access.member(build),c::qualify_native(std::move(declaration))}};
}
NativeBatchPlanningRDD::Ptr NativeBroadcastJoinPlanningRDD::stream() const {
    return execution::CurrentAccess::get().cast<const NativeBatchPlanningRDD>(inputs()[0]);
}
NativeBatchPlanningRDD::Ptr NativeBroadcastJoinPlanningRDD::build() const {
    return execution::CurrentAccess::get().local(fields_.get<0>());
}
bool NativeBroadcastJoinPlanningRDD::is_nested_loop() const {
    return bool(execution::CurrentAccess::get().cast<const e::joins::BroadcastNestedLoopJoinExec>(region()));
}
bool NativeBroadcastJoinPlanningRDD::has_computed_keys() const {
    auto access = execution::CurrentAccess::get();
    const auto join = access.cast<const e::joins::BroadcastHashJoinExec>(region());
    if (!join) return false;
    const auto computed = [&](const auto &key) { return !access.cast<const c::AttributeReference>(key); };
    const auto left = join->left_keys(), right = join->right_keys();
    return std::any_of(left.begin(), left.end(), computed) || std::any_of(right.begin(), right.end(), computed);
}
e::joins::NativeBroadcastJoinSides NativeBroadcastJoinPlanningRDD::sides() const {
    auto access=e::CurrentAccess::get();
    if(const auto hash=access.cast<const e::joins::BroadcastHashJoinExec>(region()))return e::joins::NativeBroadcastJoinSides(hash->build_side());
    const auto loop=access.cast<const e::joins::BroadcastNestedLoopJoinExec>(region());
    require(bool(loop),"native broadcast lost its selected physical type");
    return e::joins::NativeBroadcastJoinSides(loop->build_side());
}
bool NativeBroadcastJoinPlanningRDD::build_left() const { return sides().build_index==0; }
NativeBatchPlanningRDD::Ptr NativeBroadcastJoinPlanningRDD::logical_input(bool right) const {
    return uint32_t(right)==sides().stream_index?stream():build();
}
std::vector<uint32_t> NativeBroadcastJoinPlanningRDD::key_ordinals(bool build_side) const {
    auto access=execution::CurrentAccess::get();
    const auto join=access.cast<const e::joins::BroadcastHashJoinExec>(region());
    require(bool(join),"native broadcast lost its selected physical type");
    const auto index=build_side?sides().build_index:sides().stream_index;
    const auto keys=index?join->right_keys():join->left_keys();
    const c::AttributeSeq attributes(region()->children()[index]->output());
    std::vector<uint32_t> result;
    for(const auto &key:keys) {
        const auto reference=access.cast<const c::AttributeReference>(key);
        require(bool(reference),"native broadcast requires direct attribute equi keys");
        const auto ordinal=attributes.index_of(reference->expr_id());
        require(ordinal>=0 && same_key_reference(*reference, *attributes[size_t(ordinal)]),
            "native broadcast key differs from its actual input occurrence");
        result.push_back(uint32_t(ordinal));
    }
    return result;
}
void NativeBroadcastJoinPlanningRDD::validate() const {
    auto access=execution::CurrentAccess::get();
    const auto hash=access.cast<const e::joins::BroadcastHashJoinExec>(region());
    const auto loop=access.cast<const e::joins::BroadcastNestedLoopJoinExec>(region());
    const auto join=access.cast<const e::joins::BaseJoinExec>(region());
    const auto roles=sides();
    const auto exchange=join?native_broadcast_exchange(join->children()[roles.build_index]):nullptr;
    const auto mode=exchange?access.cast<const e::joins::HashedRelationBroadcastMode>(exchange->mode()):nullptr;
    const bool hash_valid=hash && roles.supports(hash->join_type()) &&
        mode && mode->is_null_aware()==hash->is_null_aware_anti_join();
    const bool loop_valid=loop && roles.supports(loop->join_type()) &&
        exchange && access.cast<const c::IdentityBroadcastMode>(exchange->mode());
    require(join && (hash_valid || loop_valid) && exchange &&
        join->children()[roles.stream_index]->fast_equals(*stream()->region()) && matches_broadcast_build(exchange,build()) &&
        same_attributes(join->children()[roles.stream_index]->output(),stream()->region()->output()) &&
        same_attributes(exchange->output(),build()->region()->output()) &&
        e::exchange::ValidateRequirements::validate_node(*join),"native broadcast differs from its supported Join/mode/children");
    const auto build_view = join->children()[roles.build_index];
    const auto actual = exchange->output(), visible = build_view->output();
    if (!same_attributes(visible, actual)) {
        const auto stage = access.cast<const e::adaptive::BroadcastQueryStageExec>(build_view);
        const auto reused = access.cast<const e::exchange::ReusedExchangeExec>(stage ? stage->plan() : build_view);
        require(reused && reused->child() == exchange && same_attributes(reused->output(),visible) &&
            actual.size() == visible.size() &&
            std::equal(actual.begin(),actual.end(),visible.begin(),[](const auto &producer,const auto &consumer) {
                return producer->data_type().EqualsIncludingCollation(consumer->data_type()) &&
                    producer->nullable() == consumer->nullable() &&
                    c::same_type_annotations(producer->type_annotations(),consumer->type_annotations());
            }),"native Broadcast reuse requires the installed producer's complete positional output");
    }
    qualify_broadcast_parent(stream());qualify_broadcast_parent(build(),true);
    const auto core=std::dynamic_pointer_cast<NativeBroadcastJoinRDD>(native_core());
    require(core && core->stream()==stream()->native_core() && core->build().parent()==declaration().parent() &&
        declaration().parent()==build()->native_core() && declaration().schema()==prepare_native_rdd_output_schema(*build()) &&
        stream()->context()==context() && build()->context()==context() && stream()->services()==services() && build()->services()==services(),
        "native broadcast declaration changed its actual query/build domain");
    const auto deps=dependencies();
    require(deps->size()==1 && std::dynamic_pointer_cast<rdd::OneToOneDependency<duckdb::DataChunk>>(deps->front()) &&
        deps->front()->rdd_node()==stream()->native_core() && *partitions()==*stream()->partitions(),
        "native broadcast must retain only its actual streamed narrow RDD dependency");
    if(loop)return; // Identity mode has no equi-key or hash-family contract.
    if (has_computed_keys()) {
        const auto left = hash->left_keys(), right = hash->right_keys();
        require(!left.empty() && left.size() == right.size(), "native broadcast requires paired computed keys");
        for (size_t i = 0; i < left.size(); ++i)
            require(left[i]->resolved() && right[i]->resolved() && left[i]->deterministic() && right[i]->deterministic() &&
                left[i]->data_type().EqualsIncludingCollation(right[i]->data_type()) &&
                c::same_type_annotations(left[i]->type_annotations(), right[i]->type_annotations()),
                "native broadcast computed keys changed type or evaluation properties");
        return; // Full predicate remains in DuckDB's Join; no routing slots are claimed.
    }
    const auto left=key_ordinals(false),right=key_ordinals(true);
    require(!left.empty() && left.size()==right.size(),"native broadcast requires nonempty paired keys");
    for(size_t i=0;i<left.size();++i)
        require(hash->left_keys()[i]->data_type().EqualsIncludingCollation(hash->right_keys()[i]->data_type()) &&
            c::same_type_annotations(hash->left_keys()[i]->type_annotations(),hash->right_keys()[i]->type_annotations()),
            "native broadcast key types/annotations differ");
}
NativeBatchPlanningRDD::Ptr NativeBroadcastJoinPlanningRDD::boundary_rdd() const {
    throw std::logic_error("multi-input native broadcast has no singular boundary RDD");
}
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeBroadcastJoinPlanningRDD::source_rdd() const {
    throw std::logic_error("multi-input native broadcast has no singular source RDD");
}
namespace {
bool is_shuffled_hash_input(NativeBatchPlanningRDD::Ptr input,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD> reader) {
    while (input != reader) {
        const auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input);
        if (!narrow) return false;
        const auto region = narrow->region();
        const auto child = e::adaptive::OptimizeShuffleWithLocalRead::probe_shuffle_input(region);
        if (child == region || !child->fast_equals(*narrow->parent()->region())) return false;
        input = narrow->parent();
    }
    return true;
}

execution::PlanningBorrow<const NativeShuffledPlanningRDD> join_shuffle(NativeBatchPlanningRDD::Ptr input) {
    auto access=e::CurrentAccess::get();
    while (const auto narrow=access.cast<const NativeNarrowPlanningRDD>(input)) {
        const auto sort=access.cast<const e::SortExec>(narrow->region());
        require((sort && !sort->global()) || ::lemo::is_native_projection(narrow->region()) ||
            access.cast<const e::FilterExec>(narrow->region()), "native SMJ input crossed a nonlocal operator");
        input=narrow->parent();
    }
    auto shuffle=access.cast<const NativeShuffledPlanningRDD>(input);
    if (!shuffle && access.cast<const NativeBroadcastJoinPlanningRDD>(input))
        // An unsupported Broadcast shape is never a synthetic Shuffle reader.
        throw e::UnsupportedNativePreparation("native shuffled Join lacks a qualified computed Broadcast input");
    if (!shuffle)
        throw std::invalid_argument("native Join requires actual Hash Shuffle lineage, found " +
            input->region()->simple_string(12) + " with " + std::to_string(input->get_num_partitions()) + " partitions");
    return shuffle;
}
NativeBatchPlanningRDD::Ptr computed_join_input_base(NativeBatchPlanningRDD::Ptr input) {
    auto access=e::CurrentAccess::get();
    while(const auto narrow=access.cast<const NativeNarrowPlanningRDD>(input)) {
        const auto sort=access.cast<const e::SortExec>(narrow->region());
        if(!(::lemo::is_native_projection(narrow->region()) || access.cast<const e::FilterExec>(narrow->region()) ||
                (sort && (!sort->global() || input->get_num_partitions()==1))))return {};
        input=narrow->parent();
    }
    return input;
}
bool is_complete_single_gather_join_input(const NativeBatchPlanningRDD::Ptr &input) {
    auto access=e::CurrentAccess::get();
    const auto reader=access.cast<const NativeShuffledPlanningRDD>(computed_join_input_base(input));
    if (!reader || reader->hash_binding() || input->get_num_partitions()!=1 || reader->get_num_partitions()!=1 ||
            !access.cast<const c::SinglePartition>(input->region()->output_partitioning()) ||
            !access.cast<const c::SinglePartition>(reader->routing_partitioning()) ||
            reader->partition_specs().size()!=1) return false;
    const auto spec=std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(reader->partition_specs().front());
    return spec && spec->start_reducer_index==0 && spec->end_reducer_index==1;
}
bool is_single_fixed_join_input(const NativeBatchPlanningRDD::Ptr &input) {
    auto access = e::CurrentAccess::get();
    const auto grouped = access.cast<const NativeCoalescedPlanningRDD>(input);
    if (!grouped || grouped->get_num_partitions() != 1 || grouped->parent()->get_num_partitions() != 1 ||
            !access.cast<const c::SinglePartition>(grouped->region()->output_partitioning()) ||
            !native_coalesced_source_input(*grouped)) return false;
    const auto source = grouped->source_rdd();
    return source && !source->cache_generation() && source->source_partitions().size() == 1;
}
bool is_single_key_full_outer_hash(e::PlanningBorrow<const e::joins::ShuffledHashJoinExec> join) {
    return join && e::CurrentAccess::get().cast<const c::FullOuter>(join->join_type()) &&
        join->left_keys().size()==1 && join->right_keys().size()==1;
}
bool direct_inner_broadcast(e::PlanningBorrow<const NativeBroadcastJoinPlanningRDD> broadcast) {
    auto access = e::CurrentAccess::get();
    const auto join = access.cast<const e::joins::BroadcastHashJoinExec>(broadcast->region());
    return join && access.cast<const c::Inner>(join->join_type()) && !broadcast->has_computed_keys();
}
bool is_computed_join_input(NativeBatchPlanningRDD::Ptr input, e::SparkPlan::Ptr consumer) {
    auto access = e::CurrentAccess::get();
    input = computed_join_input_base(input);
    if (!input) return false;
    if (access.cast<const NativeWindowPlanningRDD>(input)) return true;
    const auto hash_consumer = access.cast<const e::joins::ShuffledHashJoinExec>(consumer);
    const bool sort_merge = bool(access.cast<const e::joins::SortMergeJoinExec>(consumer));
    if (const auto broadcast = access.cast<const NativeBroadcastJoinPlanningRDD>(input)) {
        const bool inner_hash = hash_consumer && access.cast<const c::Inner>(hash_consumer->join_type()) &&
            hash_consumer->left_keys().size() == 1 && hash_consumer->right_keys().size() == 1;
        if (input->get_num_partitions() <= 1) return false;
        if (!(sort_merge || inner_hash) || !direct_inner_broadcast(broadcast))
            throw e::UnsupportedNativePreparation("native shuffled Join lacks a qualified computed Broadcast input");
        return true;
    }
    // A final grouped aggregate can retain its input Hash distribution.
    // The consuming plan still proves the exact key and bucket lineage.
    if ((sort_merge || is_single_key_full_outer_hash(hash_consumer)) && access.cast<const NativeAggregatePlanningRDD>(input)) return true;
    if (!sort_merge) {
        const auto join = access.cast<const NativeJoinPlanningRDD>(input);
        const auto hash = join ? access.cast<const e::joins::ShuffledHashJoinExec>(join->region()) :
            e::PlanningBorrow<const e::joins::ShuffledHashJoinExec>{};
        return hash && !hash->is_skew_join() && access.cast<const c::Inner>(hash->join_type()) &&
            hash->left_keys().size() == 1 && hash->right_keys().size() == 1;
    }
    if (const auto join = access.cast<const NativeJoinPlanningRDD>(input)) {
        const auto merge = access.cast<const e::joins::SortMergeJoinExec>(join->region());
        if (!merge) return false;
        const auto type = merge->join_type();
        return access.cast<const c::InnerLike>(type) ||
            access.cast<const c::LeftOuter>(type) ||
            access.cast<const c::RightOuter>(type);
    }
    return false;
}
std::vector<uint32_t> join_key_ordinals(NativeBatchPlanningRDD::Ptr input,const e::SparkPlan::Expressions &keys) {
    auto access=e::CurrentAccess::get();const auto attrs=input->region()->output();const c::AttributeSeq scope(attrs);
    std::vector<uint32_t> result;std::vector<d::LogicalType> types;
    for(const auto &key:keys) {
        const auto attribute=access.cast<const c::AttributeReference>(key);
        const auto ordinal=attribute?scope.index_of(attribute->expr_id()):-1;
        require(attribute && ordinal>=0 && same_key_reference(*attribute,*attrs[size_t(ordinal)]),
            "native computed Join key is not its actual direct input occurrence");
        const auto type=attribute->data_type();const auto annotations=attribute->type_annotations();
        require(native_join_hash_type(type,true) && !type.HasAlias() &&
            (!annotations || (annotations->fields().empty() && annotations->children().empty() && !annotations->contains_null())),
            "native computed Join key is outside the existing scalar domain");
        result.push_back(uint32_t(ordinal));types.push_back(type);
    }
    require(!result.empty(),"native computed Join requires complete equi keys");
    (void)native_physical::NativeHashContract(std::move(types));
    return result;
}
NativeHashShuffleBinding::Ptr join_input_hash(NativeBatchPlanningRDD::Ptr input,
        const e::SparkPlan::Expressions &keys, bool broadcast_pair = false) {
    auto access=e::CurrentAccess::get();
    const auto attrs=input->region()->output();const auto layout=prepare_native_rdd_output_layout(input);
    layout->validate_owner(*input);
    (void)join_key_ordinals(input,keys);
    // BroadcastHashJoinExec can expand its partitioning to equivalent build
    // keys. The native Broadcast node retains only actual probe columns.
    // Follow direct projections back to the probe, including nested broadcasts.
    auto source = input;
    auto stream_keys = keys;
    while (const auto broadcast = access.cast<const NativeBroadcastJoinPlanningRDD>(
               computed_join_input_base(source))) {
        if (!direct_inner_broadcast(broadcast))
            throw e::UnsupportedNativePreparation("native shuffled Join requires direct inner Broadcast lineage");
        broadcast->validate();
        while (source != broadcast) {
            const auto narrow = access.cast<const NativeNarrowPlanningRDD>(source);
            if (const auto project = ::lemo::native_project_view(narrow->region())) {
                const auto ordinals = join_key_ordinals(source, stream_keys);
                const auto fields = project->project_list();
                for (size_t i = 0; i < ordinals.size(); ++i) {
                    const auto field = fields.at(ordinals[i]);
                    const auto alias = access.cast<const c::Alias>(field);
                    stream_keys[i] = alias ? alias->child() : c::Expression::Ptr(field);
                }
            }
            source = narrow->parent();
        }
        source = broadcast->stream();
        const c::AttributeSeq probe(source->region()->output());
        for (const auto &key : stream_keys) {
            const auto attribute = access.cast<const c::AttributeReference>(key);
            if (!attribute || probe.index_of(attribute->expr_id()) < 0)
                throw e::UnsupportedNativePreparation("native shuffled Join requires actual Broadcast probe keys");
        }
    }
    std::function<e::PlanningBorrow<const c::HashPartitioning>(c::PartitioningPtr)> find;
    find=[&](c::PartitioningPtr value)->e::PlanningBorrow<const c::HashPartitioning> {
        if(const auto collection=access.cast<const c::PartitioningCollection>(value)) {
            for(const auto &child:collection->partitionings())if(const auto hash=find(child))return hash;
            return {};
        }
        const auto hash=access.cast<const c::HashPartitioning>(value);
        if(!hash || hash->num_partitions()!=input->get_num_partitions() || hash->expressions().size()!=keys.size())return {};
        for(size_t i=0;i<keys.size();++i)if(!hash->expressions()[i]->semantic_equals(*keys[i]))return {};
        return hash;
    };
    const auto partitioning=input->region()->output_partitioning();
    const auto hash=find(partitioning);
    // Relaxed Spark clustering may accept a subset of the requested keys.
    // Only a complete tuple qualifies a new Broadcast pair for native execution.
    if (!hash && broadcast_pair && partitioning->num_partitions() == input->get_num_partitions())
        throw e::UnsupportedNativePreparation("native Broadcast pair requires the complete ordered Hash tuple");
    require(bool(hash),"native computed Join requires its exact actual ordered Hash tuple");
    // A certificate names business occurrences. Transport may contain hidden
    // fields; its actual business-to-storage mapping is applied by the consumer.
    StorageSchema business;
    for(auto slot:layout->business_to_storage())business.push_back(layout->storage_schema().at(slot));
    return c::NodeFactory<NativeHashShuffleBinding>::make(access,hash,attrs,std::move(business));
}
void qualify_join_inputs(e::SparkPlan::Ptr node,NativeBatchPlanningRDD::Ptr left,NativeBatchPlanningRDD::Ptr right) {
    auto access=e::CurrentAccess::get();
    const auto physical=access.cast<const e::joins::ShuffledJoin>(node);
    const auto hash=access.cast<const e::joins::ShuffledHashJoinExec>(node);
    const auto merge=access.cast<const e::joins::SortMergeJoinExec>(node);
    require(physical && (hash || merge) && !physical->is_skew_join(),"native Join requires ordinary SHJ or SMJ");
    const bool kind=access.cast<const c::InnerLike>(physical->join_type()) || access.cast<const c::LeftOuter>(physical->join_type()) ||
        access.cast<const c::FullOuter>(physical->join_type()) ||
        access.cast<const c::RightOuter>(physical->join_type()) ||
        (merge && access.cast<const c::ExistenceJoin>(physical->join_type())) ||
        (c::LeftSemiOrAnti::unapply(physical->join_type()) && (!hash || hash->build_side()==c::BuildRight));
    require(kind,"native Join type/build side is outside its original qualified domain");
    require(node->children()[0]->fast_equals(*left->region()) && node->children()[1]->fast_equals(*right->region()) &&
        same_attributes(node->children()[0]->output(),left->region()->output()) && same_attributes(node->children()[1]->output(),right->region()->output()) &&
        left->context()==right->context() && left->services()==right->services() &&
        e::exchange::ValidateRequirements::validate_node(*node),"native Join lost its actual prepared same-query inputs");
    const bool fixed_pair = hash && !hash->condition() && access.cast<const c::Inner>(hash->join_type()) &&
        is_single_fixed_join_input(left) && is_single_fixed_join_input(right);
    if (fixed_pair || (is_complete_single_gather_join_input(left) && is_complete_single_gather_join_input(right))) {
        qualify_broadcast_parent(left);qualify_broadcast_parent(right);
        (void)join_key_ordinals(left,physical->left_keys());(void)join_key_ordinals(right,physical->right_keys());
        return;
    }
    const bool full_outer_hash=is_single_key_full_outer_hash(hash);
    const bool computed_left=is_computed_join_input(left, node),
        computed_right=is_computed_join_input(right, node);
    if(!computed_left && !computed_right) {
        const auto l=join_shuffle(left),r=join_shuffle(right);
        if (hash) {
            if (!is_shuffled_hash_input(left,l) || !is_shuffled_hash_input(right,r))
                throw std::invalid_argument("native SHJ requires its actual Shuffle readers through column-only projections; left: " +
                    left->region()->tree_string() + "; right: " + right->region()->tree_string());
            qualify_join(*hash,l,r,left,right);
        } else qualify_join(*merge,l,r,left,right);
        return;
    }
    if (hash) {
        const bool window_inputs_only =
            (!computed_left || access.cast<const NativeWindowPlanningRDD>(computed_join_input_base(left))) &&
            (!computed_right || access.cast<const NativeWindowPlanningRDD>(computed_join_input_base(right)));
        const bool aggregate_inputs_only=full_outer_hash &&
            (!computed_left || access.cast<const NativeAggregatePlanningRDD>(computed_join_input_base(left))) &&
            (!computed_right || access.cast<const NativeAggregatePlanningRDD>(computed_join_input_base(right)));
        require(window_inputs_only || aggregate_inputs_only || (access.cast<const c::Inner>(hash->join_type()) &&
            hash->left_keys().size()==1 && hash->right_keys().size()==1),
            "native SHJ computed input requires Window, single-key Inner Join, or single-key Full Outer with grouped aggregate");
    }
    qualify_broadcast_parent(left);qualify_broadcast_parent(right);
    require(left->get_num_partitions()>0 && left->get_num_partitions()==right->get_num_partitions(),
        "native computed Join requires paired actual partition domains");
    (void)join_key_ordinals(left,physical->left_keys());(void)join_key_ordinals(right,physical->right_keys());
    if(left->get_num_partitions()==1)return; // Complete input, not a synthetic Hash.
    const bool broadcast_pair = access.cast<const NativeBroadcastJoinPlanningRDD>(computed_join_input_base(left)) ||
        access.cast<const NativeBroadcastJoinPlanningRDD>(computed_join_input_base(right));
    for (auto input : {left,right}) if (!(input == left ? computed_left : computed_right)) {
        const auto base = computed_join_input_base(input);
        if (broadcast_pair && (access.cast<const NativeJoinPlanningRDD>(base) ||
                               access.cast<const NativeAggregatePlanningRDD>(base)))
            throw e::UnsupportedNativePreparation("native Broadcast pair lacks a qualified computed partner");
        const auto reader=join_shuffle(input);
        if (hash && !is_shuffled_hash_input(input,reader)) {
            if (broadcast_pair)
                throw e::UnsupportedNativePreparation("native Broadcast pair requires a column-only SHJ reader");
            throw std::invalid_argument("native SHJ requires its actual Shuffle reader on the other input");
        }
    }
    const auto l=join_input_hash(left,physical->left_keys(),broadcast_pair),
        r=join_input_hash(right,physical->right_keys(),broadcast_pair);
    require(l->hash().equals(r->hash()),"native computed Join inputs have different native Hash families");
}

}
bool NativeJoinPlanningRDD::matches_hash_input_key(Ptr input,
        execution::PlanningBorrow<const NativeShuffledPlanningRDD> shuffle, size_t index, c::Expression::Ptr key) {
    auto access = e::CurrentAccess::get();
    auto attribute = access.cast<const c::AttributeReference>(key);
    if (!attribute || !shuffle || !shuffle->hash_binding() || index >= shuffle->hash_binding()->input_ordinals().size())
        return false;
    if (shuffle->hash_binding()->matches_key(index, *attribute)) return true;
    const auto ordinal = shuffle->hash_binding()->input_ordinals()[index];
    while (auto narrow = access.cast<const NativeNarrowPlanningRDD>(input)) {
        if (auto project = ::lemo::native_project_view(narrow->region())) {
            const auto expressions = project->project_list();
            const auto child = project->child()->output();
            if (ordinal >= expressions.size() || ordinal >= child.size() ||
                    expressions[ordinal]->expr_id() != attribute->expr_id() ||
                    !expressions[ordinal]->data_type().EqualsIncludingCollation(attribute->data_type()) ||
                    !c::same_type_annotations(expressions[ordinal]->type_annotations(), attribute->type_annotations())) return false;
            auto alias = access.cast<const c::Alias>(expressions[ordinal]);
            auto original = access.cast<const c::AttributeReference>(alias ? alias->child() : c::Expression::Ptr(expressions[ordinal]));
            if (!original || !same_key_reference(*original, *child[ordinal]))
                return false;
            attribute = access.cast<const c::AttributeReference>(child[ordinal]);
            if (!attribute) return false;
        }
        input = narrow->parent();
    }
    return input == shuffle && shuffle->hash_binding()->matches_key(index, *attribute);
}
NativeJoinPlanningRDD::GCArgs NativeJoinPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, Ptr left, Ptr right, NativePlanningServicesAttachment services) {
    require(node && left && right, "native Join RDD requires actual parents");
    auto region=clone_native_region(node);
    qualify_join_inputs(region,left,right);
    require(services.get()==left->services() && services.get()==right->services() && left->context()==right->context(),
        "native Join belongs to different Task services/context");
    auto core=std::shared_ptr<NativeJoinRDD>(new NativeJoinRDD(left->native_core(),right->native_core(),services.get()));
    return prepare_base(access,region,{left,right},NativeRDDCoreAttachment(std::move(core)));
}
NativeBatchPlanningRDD::Ptr NativeJoinPlanningRDD::left_input() const { return e::CurrentAccess::get().cast<const NativeBatchPlanningRDD>(inputs()[0]); }
NativeBatchPlanningRDD::Ptr NativeJoinPlanningRDD::right_input() const { return e::CurrentAccess::get().cast<const NativeBatchPlanningRDD>(inputs()[1]); }
execution::PlanningBorrow<const NativeShuffledPlanningRDD> NativeJoinPlanningRDD::left() const { return join_shuffle(left_input()); }
execution::PlanningBorrow<const NativeShuffledPlanningRDD> NativeJoinPlanningRDD::right() const { return join_shuffle(right_input()); }
bool NativeJoinPlanningRDD::computed_input(bool right) const {
    const auto input=right?right_input():left_input();
    return single_input_domain() || is_computed_join_input(input, region());
}
bool NativeJoinPlanningRDD::single_input_domain() const {
    auto access=e::CurrentAccess::get();
    return left_input()->get_num_partitions()==1 && right_input()->get_num_partitions()==1 &&
        (is_computed_join_input(left_input(), region()) ||
         is_computed_join_input(right_input(), region()) ||
         (is_complete_single_gather_join_input(left_input()) && is_complete_single_gather_join_input(right_input())) ||
         // Only qualify_join_inputs admits two Coalesced parents. Their
         // immutable identities distinguish this pair from one-bucket Hash.
         (access.cast<const NativeCoalescedPlanningRDD>(left_input()) &&
          access.cast<const NativeCoalescedPlanningRDD>(right_input())));
}
NativeHashShuffleBinding::Ptr NativeJoinPlanningRDD::input_hash_binding(bool right) const {
    require(!single_input_domain(),"complete Single Join has no Hash witness");
    const auto input=right?right_input():left_input();
    if(!computed_input(right))return (right?this->right():left())->hash_binding();
    const auto join=e::CurrentAccess::get().cast<const e::joins::ShuffledJoin>(region());
    return join_input_hash(input,right?join->right_keys():join->left_keys());
}
std::vector<uint32_t> NativeJoinPlanningRDD::input_key_ordinals(bool right) const {
    const auto join=e::CurrentAccess::get().cast<const e::joins::ShuffledJoin>(region());
    return join_key_ordinals(right?right_input():left_input(),right?join->right_keys():join->left_keys());
}
void NativeJoinPlanningRDD::validate_inputs() const {qualify_join_inputs(region(),left_input(),right_input());}
std::shared_ptr<NativeJoinRDD> NativeJoinPlanningRDD::typed_core() const { return std::static_pointer_cast<NativeJoinRDD>(native_core()); }
NativeBatchPlanningRDD::Ptr NativeJoinPlanningRDD::boundary_rdd() const {
    throw std::logic_error("multi-input native Join has no singular boundary RDD");
}
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeJoinPlanningRDD::source_rdd() const {
    throw std::logic_error("multi-input native Join has no singular source RDD");
}
NativeCoalescedPlanningRDD::GCArgs NativeCoalescedPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, Ptr parent, NativePlanningServicesAttachment services, NativePartitionGroups groups) {
    require(node && parent, "native Coalesce requires its actual physical node and parent");
    auto region = access.cast<const execution::CoalesceExec>(clone_native_region(node));
    require(bool(region), "native Coalesce requires its actual CoalesceExec owner");
    qualify_coalesce_input(*region, parent, services.get(), services.context());
    auto core = std::shared_ptr<NativeCoalescedRDD>(new NativeCoalescedRDD(parent->native_core(), services.get(), std::move(groups)));
    core->validate_groups();
    require(core->get_num_partitions() == (parent->get_num_partitions()==0 && region->num_partitions()==1 ? 1 : std::min(region->num_partitions(), parent->get_num_partitions())),
        "native Coalesce grouping count differs from its actual requested/parent domain");
    return prepare_base(access, region, {parent}, NativeRDDCoreAttachment(std::move(core)));
}
NativeBatchPlanningRDD::Ptr NativeCoalescedPlanningRDD::parent() const { return actual_parent(*this); }
std::shared_ptr<NativeCoalescedRDD> NativeCoalescedPlanningRDD::typed_core() const { return std::static_pointer_cast<NativeCoalescedRDD>(native_core()); }
void NativeCoalescedPlanningRDD::validate() const {
    auto node = execution::CurrentAccess::get().cast<const execution::CoalesceExec>(region());
    require(bool(node), "native Coalesce requires its actual CoalesceExec owner");
    qualify_coalesce_input(*node, parent(), services(), context());
    typed_core()->validate_groups();
    require(get_num_partitions() == (parent()->get_num_partitions()==0 && node->num_partitions()==1 ? 1 : std::min(node->num_partitions(), parent()->get_num_partitions())),
        "native Coalesce grouping count differs from its actual requested/parent domain");
}
std::vector<NativeRDDTaskInput> NativeCoalescedPlanningRDD::task_inputs() const {
    validate(); return {{region()->children()[0], parent()}};
}
NativeUnionPlanningRDD::GCArgs NativeUnionPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, std::vector<Ptr> parents, NativePlanningServicesAttachment services) {
    require(bool(node), "native Union requires its actual physical node");
    auto region = access.cast<const execution::UnionExec>(clone_native_region(node));
    require(bool(region), "native Union requires its actual UnionExec owner");
    qualify_union_inputs(*region, parents, services.get(), services.context());
    std::vector<std::shared_ptr<NativeBatchRDD>> native;
    for (const auto &parent : parents) native.push_back(parent->native_core());
    auto core = std::shared_ptr<NativeUnionRDD>(new NativeUnionRDD(std::move(native), services.get()));
    core->validate_ranges();
    return prepare_base(access, region, std::move(parents), NativeRDDCoreAttachment(std::move(core)));
}
std::vector<NativeBatchPlanningRDD::Ptr> NativeUnionPlanningRDD::parents() const {
    std::vector<Ptr> result;
    auto access = execution::CurrentAccess::get();
    for (auto input : inputs()) result.push_back(access.cast<const NativeBatchPlanningRDD>(input));
    return result;
}
std::shared_ptr<NativeUnionRDD> NativeUnionPlanningRDD::typed_core() const { return std::static_pointer_cast<NativeUnionRDD>(native_core()); }
void NativeUnionPlanningRDD::validate() const {
    auto node = execution::CurrentAccess::get().cast<const execution::UnionExec>(region());
    require(bool(node), "native Union requires its actual UnionExec owner");
    qualify_union_inputs(*node, parents(), services(), context()); typed_core()->validate_ranges();
}
std::vector<NativeRDDTaskInput> NativeUnionPlanningRDD::task_inputs() const {
    validate(); std::vector<NativeRDDTaskInput> result;
    const auto nodes = region()->children(); auto actual = parents();
    for (size_t i = 0; i < actual.size(); ++i) result.push_back({nodes[i], actual[i]});
    return result;
}
NativeBatchPlanningRDD::Ptr NativeUnionPlanningRDD::boundary_rdd() const {
    throw std::logic_error("native Union has multiple actual parent computation boundaries");
}
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeUnionPlanningRDD::source_rdd() const {
    throw std::logic_error("native Union has multiple actual fixed-source occurrences");
}
} // namespace lemo

namespace lemo {
void NativeCoalescedPlanningRDD::validate_input(const execution::CoalesceExec &node, Ptr parent,
        const std::shared_ptr<const NativeRDDPlanningServices> &services, const std::shared_ptr<SparkContext> &context) {
    qualify_coalesce_input(node, parent, services, context);
}
} // namespace lemo

namespace lemo {
NativeCartesianMapPlanningRDD::GCArgs NativeCartesianMapPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        Ptr parent, std::shared_ptr<NativeBatchShuffleDependency> dependency) {
    require(bool(parent), "Cartesian map requires its actual source computation");
    auto core = std::shared_ptr<NativeCartesianMapRDD>(new NativeCartesianMapRDD(parent->native_core(),
        std::move(dependency), prepare_native_rdd_output_schema(*parent)));
    return prepare_base(access, clone_native_region(parent->region()), {parent}, NativeRDDCoreAttachment(std::move(core)));
}
NativeBatchPlanningRDD::Ptr NativeCartesianMapPlanningRDD::parent() const { return actual_parent(*this); }
std::shared_ptr<NativeCartesianMapRDD> NativeCartesianMapPlanningRDD::typed_core() const {
    return std::static_pointer_cast<NativeCartesianMapRDD>(native_core());
}
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeCartesianMapPlanningRDD::source_rdd() const {
    throw std::logic_error("Cartesian map is a Shuffle input, not a fixed-file source");
}
NativeCartesianPlanningRDD::GCArgs NativeCartesianPlanningRDD::prepare(execution::PlanningOwnerAccess &access,
        execution::SparkPlan::Ptr node, Ptr left, Ptr right) {
    const auto cartesian = access.cast<const execution::joins::CartesianProductExec>(node);
    require(cartesian && access.cast<const NativeCartesianMapPlanningRDD>(left) &&
        access.cast<const NativeCartesianMapPlanningRDD>(right) && left->context() == right->context() &&
        left->services() == right->services() && cartesian->left()->fast_equals(*left->region()) &&
        cartesian->right()->fast_equals(*right->region()) && same_attributes(cartesian->left()->output(),left->region()->output()) &&
        same_attributes(cartesian->right()->output(),right->region()->output()),
        "Cartesian requires its two actual same-query map preparations");
    auto core = std::shared_ptr<NativeCartesianRDD>(new NativeCartesianRDD(left->native_core(), right->native_core()));
    return prepare_base(access, clone_native_region(node), {left,right}, NativeRDDCoreAttachment(std::move(core)));
}
execution::PlanningBorrow<const NativeCartesianMapPlanningRDD> NativeCartesianPlanningRDD::input(size_t side) const {
    require(side < 2, "Cartesian input side is out of bounds");
    return execution::CurrentAccess::get().cast<const NativeCartesianMapPlanningRDD>(inputs()[side]);
}
execution::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeCartesianPlanningRDD::source_rdd() const {
    throw std::logic_error("Cartesian has two actual Shuffle input domains");
}
} // namespace lemo

namespace lemo {
NativeWindowGroupLimitPlanningRDD::GCArgs NativeWindowGroupLimitPlanningRDD::prepare(
        execution::PlanningOwnerAccess &access, execution::SparkPlan::Ptr node, Ptr parent,
        NativePlanningServicesAttachment services) {
    require(node && parent && parent->context()==services.context() && parent->services()==services.get(),
        "WindowGroupLimit requires actual same-query planning services");
    auto core=std::shared_ptr<NativeWindowGroupLimitRDD>(new NativeWindowGroupLimitRDD(parent->native_core(),services.get()));
    auto base=prepare_base(access,clone_native_region(node),{parent},NativeRDDCoreAttachment(std::move(core)));
    // Validation is repeated by lowering; no runtime state is kept in this view.
    const auto candidate=access.cast<const execution::window::WindowGroupLimitExec>(node);
    require(bool(candidate),"WindowGroupLimit requires its actual permanent node");
    require(candidate->child()->fast_equals(*parent->region()) && same_attributes(candidate->output(),parent->region()->output()),
        "WindowGroupLimit physical child differs from actual parent");
    const auto hash=candidate->mode()==execution::window::WindowGroupLimitMode::Final ?
        qualify_native_window_group_limit_input(*candidate,*parent) : NativeHashShuffleBinding::Ptr{};
    return {std::move(base),{access.member(hash)}};
}
NativeBatchPlanningRDD::Ptr NativeWindowGroupLimitPlanningRDD::parent() const { return actual_parent(*this); }
std::shared_ptr<NativeWindowGroupLimitRDD> NativeWindowGroupLimitPlanningRDD::typed_core() const {
    return std::static_pointer_cast<NativeWindowGroupLimitRDD>(native_core());
}
execution::PlanningBorrow<const execution::window::WindowGroupLimitExec> NativeWindowGroupLimitPlanningRDD::actual() const {
    return execution::CurrentAccess::get().cast<const execution::window::WindowGroupLimitExec>(region());
}
execution::PlanningBorrow<const NativeShuffledPlanningRDD> NativeWindowGroupLimitPlanningRDD::hash_reader() const {
    if(actual()->mode()!=execution::window::WindowGroupLimitMode::Final)return {};
    auto access=execution::CurrentAccess::get();
    const auto sorted=access.cast<const NativeNarrowPlanningRDD>(parent());
    const auto sort=access.cast<const execution::SortExec>(parent()->region());
    return sorted && sort && !sort->global() ? access.cast<const NativeShuffledPlanningRDD>(sorted->parent()) :
        execution::PlanningBorrow<const NativeShuffledPlanningRDD>{};
}
NativeHashShuffleBinding::Ptr NativeWindowGroupLimitPlanningRDD::hash_binding() const {
    return execution::CurrentAccess::get().local(fields_.get<0>());
}
void NativeWindowGroupLimitPlanningRDD::validate() const {
    auto access=execution::CurrentAccess::get();
    const auto node=actual();const auto input=parent();
    const auto function=node?access.cast<const catalyst::RankingWindowFunction>(node->rank_like_function()):nullptr;
    const bool supported=function && (function->kind()==catalyst::RankingWindowKind::RowNumber ||
        function->kind()==catalyst::RankingWindowKind::Rank || function->kind()==catalyst::RankingWindowKind::DenseRank);
    require(node && supported && function->binding_matches_input() && node->limit()>0 &&
        (node->mode()==execution::window::WindowGroupLimitMode::Partial || node->mode()==execution::window::WindowGroupLimitMode::Final) &&
        !node->order_spec().empty() && input->get_num_partitions()>0 &&
        !node->output().empty() && input->context()==context() && input->services()==services() &&
        node->child()->fast_equals(*input->region()) && same_attributes(node->output(),input->region()->output()) &&
        execution::exchange::ValidateRequirements::validate_node(*node),
        "WindowGroupLimit requires its positive bound ranking and actual ordered input");
    const auto deps=dependencies();
    const auto dep=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<duckdb::DataChunk>>(deps->front()):nullptr;
    require(dep && dep->rdd()==input->native_core() && *partitions()==*input->partitions(),
        "WindowGroupLimit lost its actual OneToOne partition domain");
    const catalyst::AttributeSeq attributes(input->region()->output());
    const auto qualify_key=[&](const catalyst::Expression::Ptr &expression) {
        const auto key=access.cast<const catalyst::AttributeReference>(expression);
        const auto ordinal=key?attributes.index_of(key->expr_id()):-1;
        require(key && ordinal>=0 && same_key_reference(*key, *input->region()->output()[size_t(ordinal)]),"WindowGroupLimit requires exact direct input keys");
    };
    for(const auto &key:node->partition_spec())qualify_key(key);
    for(const auto &order:node->order_spec())qualify_key(order->child());
    for(const auto &order:node->output_ordering())qualify_key(order->child());
    if(node->mode()==execution::window::WindowGroupLimitMode::Final) {
        require(qualify_native_window_group_limit_input(*node,*input,hash_binding())==hash_binding(),
            "WindowGroupLimit Final complete input proof changed");
        // Preserve the association of the actual two-level candidate plan when
        // requirements introduced a Shuffle. A redundant Partial may instead
        // have been removed by the fixed Spark physical preparation rule.
        const auto reader=hash_reader();
        const auto partial=reader?access.cast<const NativeWindowGroupLimitPlanningRDD>(reader->parent()):nullptr;
        if(partial) {
            partial->validate();
            const auto original=partial->actual();
            const auto original_function=access.cast<const catalyst::RankingWindowFunction>(original->rank_like_function());
            require(original->mode()==execution::window::WindowGroupLimitMode::Partial && original_function &&
                original_function->binding_matches_input() && original_function->definition()->equals(*function->definition()) &&
                original->limit()==node->limit() && original->partition_spec().size()==node->partition_spec().size() &&
                original->order_spec().size()==node->order_spec().size(),
                "WindowGroupLimit Final differs from its actual Partial contract");
            for(size_t i=0;i<node->partition_spec().size();++i)
                require(original->partition_spec()[i]->fast_equals(*node->partition_spec()[i]),
                    "WindowGroupLimit Partial/Final grouping differs");
            for(size_t i=0;i<node->order_spec().size();++i)
                require(original->order_spec()[i]->fast_equals(*node->order_spec()[i]),
                    "WindowGroupLimit Partial/Final order differs");
        }
    } else require(!hash_binding(),"WindowGroupLimit Partial cannot declare a complete grouping domain");
}

std::vector<NativeRDDTaskInput> NativeWindowGroupLimitPlanningRDD::task_inputs() const {
    validate();
    if(const auto reader=hash_reader())return {{region()->children()[0]->children()[0],reader}};
    return {{region()->children()[0],parent()}};
}
}
