#pragma once
#include "lemo/execution/planning_rdd.hpp"
#include "lemo/execution/aggregating_accumulator.hpp"
#include "lemo/execution/collected_subquery_result.hpp"
#include <stdexcept>
#include <any>
#include <vector>
namespace duckdb { class DataChunk; }
namespace lemo { class SparkContext; }
namespace lemo::rdd { template<class T> class RDD; }
namespace lemo::execution {
namespace exchange { class ShuffleExchangeExec; class BroadcastExchangeExec; }
namespace joins { class CartesianProductExec; class BroadcastNestedLoopJoinExec; class FullOuterStageExec; class SortMergeJoinExec; class ShuffledHashJoinExec; class BroadcastHashJoinExec; }
namespace aggregate { class HashAggregateExec; class SortAggregateExec; }
namespace window { class WindowExec; class WindowGroupLimitExec; }
class CollectMetricsExec;
class ExpandExec;
class ReplicateRowsExec;
class GenerateExec;
class ProjectExec;
class UnionExec;
class CoalesceExec;
class LocalTableScanExec;
class EmptyRelationExec;
class RDDScanExec;
class RangeExec;
class FileSourceScanExec;
class DeserializeToObjectExec;
class CollectedSubqueryExec;
class FilterExec;
class SampleExec;
class SortExec;
class BaseLimitExec;
class CollectLimitExec;
class CollectTailExec;
class TakeOrderedAndProjectExec;
namespace datasources::v2 { class BatchScanExec; class MergeRowsExec; }
namespace python { class NativeScalarEvalExec; class EvalPythonUDTFExec; }
// Query-owned typed execution collaborator, not a planning/strategy callback.
// Installed on the final prepared physical clone before execute's LazyTry starts.
// It produces managed owner-local planning views around the actual graph-free
// native RDD cores. Task execution never calls this collaborator or reads PP.
// No default context, Task backend or successful empty fallback is installed.
class SparkPlanRDDBackend : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const SparkPlanRDDBackend>;
    using BatchRDDPtr = PlanningRDD::Ptr;
    virtual BatchRDDPtr generate(PlanningBorrow<const GenerateExec>, BatchRDDPtr) const {
        throw std::logic_error("Generate requires its actual native collection generator backend");
    }
    ~SparkPlanRDDBackend() noexcept override = default;
    virtual std::shared_ptr<::lemo::SparkContext> spark_context() const {
        throw std::logic_error("SparkPlan actual application SparkContext unavailable");
    }
    virtual BatchRDDPtr one_row(PlanningBorrow<const RDDScanExec>) const {
        throw std::logic_error("OneRowRelation requires the actual native singleton RDD backend");
    }
    virtual BatchRDDPtr rdd_scan(PlanningBorrow<const RDDScanExec>) const {
        throw std::logic_error("RDDScanExec requires its authenticated native RDD input backend");
    }
    virtual BatchRDDPtr empty_relation(PlanningBorrow<const EmptyRelationExec>) const {
        throw std::logic_error("native empty RDD backend unavailable");
    }
    virtual BatchRDDPtr local_table_scan(PlanningBorrow<const LocalTableScanExec>) const {
        throw std::logic_error("LocalTableScan requires the actual native collection RDD backend");
    }
    // Direct actions consume an already-owned native collection, without
    // allocating an RDD, requiring leaf parallelism or submitting a Job.
    virtual CollectedPlanResult::Ptr local_table_result(PlanningBorrow<const LocalTableScanExec>) const {
        throw std::logic_error("LocalTableScan direct native collection backend unavailable");
    }
    virtual BatchRDDPtr range(PlanningBorrow<const RangeExec>) const {
        throw std::logic_error("Range requires the actual native single-slice RDD backend");
    }
    virtual BatchRDDPtr data_source(PlanningBorrow<const datasources::v2::BatchScanExec>) const = 0;
    // These consume an actual execution RDD and an already-completed native
    // result. Implementations must preserve partition order and bounded take/
    // tail selection; missing collection never becomes a successful empty.
    virtual CollectedPlanResult::Ptr collect_plan_ready(PlanningBorrow<const SparkPlan>, BatchRDDPtr) const {
        throw std::logic_error("SparkPlan completed collection backend unavailable");
    }
    // Zero count carries no RDD, matching SparkPlan's no-execution branch.
    // Negative counts yield zero rows, as source array-buffer selection does.
    virtual CollectedPlanResult::Ptr take_plan_ready(PlanningBorrow<const SparkPlan>, BatchRDDPtr, int32_t, bool) const {
        throw std::logic_error("SparkPlan bounded take/tail backend unavailable");
    }
    virtual CollectedPlanResult::IteratorPtr plan_iterator_ready(PlanningBorrow<const SparkPlan>, BatchRDDPtr) const {
        throw std::logic_error("SparkPlan native partition iterator backend unavailable");
    }
    virtual BatchRDDPtr completed_result_rdd(PlanningBorrow<const SparkPlan>, CollectedPlanResult::Ptr, int32_t) const {
        throw std::logic_error("completed result parallel collection RDD backend unavailable");
    }
    // Submit once through SparkPlan.prepare; never block the planning owner.
    // Native broadcast extraction must select requested typed keys and DISTINCT
    // them unless full-key uniqueness proves it unnecessary. No packed JVM keys.
    virtual void prepare_subquery(PlanningBorrow<const CollectedSubqueryExec>) const {
        throw std::logic_error("native subquery collection submission backend unavailable");
    }
    virtual CollectedSubqueryResult::Ptr collect_subquery_ready(PlanningBorrow<const CollectedSubqueryExec>) const {
        throw std::logic_error("native completed subquery collection backend unavailable");
    }
    virtual BatchRDDPtr file_source_scan(PlanningBorrow<const FileSourceScanExec>, bool) const {
        throw std::logic_error("FileSourceScan requires its authenticated native file-layout backend");
    }
    virtual BatchRDDPtr deserialize_to_object(PlanningBorrow<const DeserializeToObjectExec>, BatchRDDPtr) const {
        throw std::logic_error("DeserializeToObject requires its native expression/RDD backend");
    }
    virtual BatchRDDPtr union_all(PlanningBorrow<const UnionExec>, std::vector<BatchRDDPtr>) const {
        throw std::logic_error("Union requires its actual native partition-union backend");
    }
    virtual BatchRDDPtr sample(PlanningBorrow<const SampleExec>, BatchRDDPtr) const {
        throw std::logic_error("Sample requires its native Bernoulli backend");
    }
    virtual BatchRDDPtr coalesce(PlanningBorrow<const CoalesceExec>, BatchRDDPtr) const {
        throw std::logic_error("Coalesce requires its actual native narrow dependency backend");
    }
    virtual BatchRDDPtr replicate_rows(PlanningBorrow<const ReplicateRowsExec>, BatchRDDPtr) const {
        throw std::logic_error("ReplicateRows requires its native partition-local RDD backend");
    }
    virtual BatchRDDPtr expand(PlanningBorrow<const ExpandExec>, BatchRDDPtr) const {
        throw std::logic_error("Expand requires its native partition-local RDD backend");
    }
    virtual BatchRDDPtr merge_rows(PlanningBorrow<const datasources::v2::MergeRowsExec>, BatchRDDPtr) const {
        throw std::logic_error("MergeRows requires its actual native partition-local RDD backend");
    }
    virtual AggregatingAccumulator::NativePtr aggregating_accumulator(PlanningBorrow<const CollectMetricsExec>) const {
        throw std::logic_error("CollectMetrics requires its qualified DuckDB aggregate kernel");
    }
    virtual BatchRDDPtr collect_metrics(PlanningBorrow<const CollectMetricsExec>, BatchRDDPtr, AggregatingAccumulator::NativePtr) const {
        throw std::logic_error("CollectMetrics requires its actual Task completion/RDD backend");
    }
    virtual BatchRDDPtr project(PlanningBorrow<const ProjectExec>, BatchRDDPtr parent) const = 0;
    // Existing native Task computation boundary. Scalar preserves one result
    // per input in partition order; table evaluation must retain per-input
    // groups, required child columns, null-result and termination association.
    // No successful empty fallback or Python row/socket codec is installed.
    virtual BatchRDDPtr eval_native_scalar(PlanningBorrow<const python::NativeScalarEvalExec>, BatchRDDPtr) const {
        throw std::logic_error("Python scalar Eval requires its qualified native function/RDD backend");
    }
    virtual BatchRDDPtr eval_python_udtf(PlanningBorrow<const python::EvalPythonUDTFExec>, BatchRDDPtr) const {
        throw std::logic_error("Python table Eval requires its qualified native table-function/RDD backend");
    }
    virtual BatchRDDPtr shuffle_exchange(PlanningBorrow<const exchange::ShuffleExchangeExec>, BatchRDDPtr) const {
        throw std::logic_error("ShuffleExchange requires the Stage/Task Shuffle backend");
    }
    virtual std::any broadcast_exchange(PlanningBorrow<const exchange::BroadcastExchangeExec>, BatchRDDPtr) const {
        throw std::logic_error("BroadcastExchange requires its actual native build declaration backend");
    }
    virtual PlanningBorrow<const SparkPlan> full_outer_broadcast_plan(PlanningBorrow<const joins::BroadcastNestedLoopJoinExec>) const {
        throw std::logic_error("Full BNLJ requires its complete matched-build plan backend");
    }
    virtual BatchRDDPtr full_outer_stage(PlanningBorrow<const joins::FullOuterStageExec>, BatchRDDPtr) const {
        throw std::logic_error("Full BNLJ requires its complete-input phase backend");
    }
    virtual BatchRDDPtr broadcast_nested_loop_join(PlanningBorrow<const joins::BroadcastNestedLoopJoinExec>, BatchRDDPtr, const std::any &) const {
        throw std::logic_error("BroadcastNestedLoopJoin requires its actual native broadcast backend");
    }
    virtual BatchRDDPtr broadcast_hash_join(PlanningBorrow<const joins::BroadcastHashJoinExec>, BatchRDDPtr, const std::any &) const {
        throw std::logic_error("BroadcastHashJoin requires its actual native broadcast backend");
    }
    virtual BatchRDDPtr cartesian_product(PlanningBorrow<const joins::CartesianProductExec>, BatchRDDPtr, BatchRDDPtr) const {
        throw std::logic_error("CartesianProduct requires the DuckDB Task partition-pair backend");
    }
    virtual BatchRDDPtr sort_merge_join(PlanningBorrow<const joins::SortMergeJoinExec>, BatchRDDPtr, BatchRDDPtr) const {
        throw std::logic_error("SortMergeJoin requires its native ordered Join backend");
    }
    virtual BatchRDDPtr shuffled_hash_join(PlanningBorrow<const joins::ShuffledHashJoinExec>, BatchRDDPtr, BatchRDDPtr) const {
        throw std::logic_error("ShuffledHashJoinExec requires the complete DuckDB Task join backend");
    }
    virtual BatchRDDPtr window_group_limit(PlanningBorrow<const ::lemo::execution::window::WindowGroupLimitExec>, BatchRDDPtr) const {
        throw std::logic_error("WindowGroupLimit requires its native candidate Task backend");
    }
    virtual BatchRDDPtr window(PlanningBorrow<const ::lemo::execution::window::WindowExec>, BatchRDDPtr) const {
        throw std::logic_error("Window requires the actual native Window RDD backend");
    }
    virtual BatchRDDPtr hash_aggregate(PlanningBorrow<const aggregate::HashAggregateExec>, BatchRDDPtr) const {
        throw std::logic_error("HashAggregate requires the complete DuckDB Task backend");
    }
    virtual BatchRDDPtr sort_aggregate(PlanningBorrow<const aggregate::SortAggregateExec>, BatchRDDPtr) const {
        throw std::logic_error("SortAggregate requires the complete DuckDB Task backend");
    }
    virtual BatchRDDPtr limit(PlanningBorrow<const BaseLimitExec>, BatchRDDPtr) const {
        throw std::logic_error("Limit requires the complete DuckDB Task backend");
    }
    virtual BatchRDDPtr collect_tail(PlanningBorrow<const CollectTailExec>, BatchRDDPtr) const {
        throw std::logic_error("CollectTail requires its actual native phase backend");
    }
    virtual BatchRDDPtr collect_limit(PlanningBorrow<const CollectLimitExec>, BatchRDDPtr) const {
        throw std::logic_error("CollectLimit requires its actual native phase backend");
    }
    virtual BatchRDDPtr take_ordered(PlanningBorrow<const TakeOrderedAndProjectExec>, BatchRDDPtr) const {
        throw std::logic_error("TakeOrdered requires its actual native phase backend");
    }
    virtual BatchRDDPtr sort(PlanningBorrow<const SortExec>, BatchRDDPtr) const {
        throw std::logic_error("Sort requires the complete DuckDB Task backend");
    }
    virtual BatchRDDPtr filter(PlanningBorrow<const FilterExec>, BatchRDDPtr parent) const = 0;
protected:
    explicit SparkPlanRDDBackend(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::execution
