#pragma once
#include <memory>
#include <stdexcept>
#include <vector>
namespace duckdb { class DataChunk; }
namespace cspark::rdd { template<class T> class RDD; }
namespace cspark::execution {
namespace exchange { class ShuffleExchangeExec; }
namespace joins { class ShuffledHashJoinExec; }
namespace aggregate { class HashAggregateExec; class SortAggregateExec; }
namespace window { class WindowExec; }
class ProjectExec;
class UnionExec;
class CoalesceExec;
class LocalTableScanExec;
class RangeExec;
class FilterExec;
class SortExec;
class BaseLimitExec;
class CollectLimitExec;
class TakeOrderedAndProjectExec;
namespace datasources::v2 { class BatchScanExec; }
// Query-owned typed execution collaborator, not a planning/strategy callback.
// Installed on the final prepared physical clone before execute's LazyTry starts.
// It creates actual RDDs and keeps native compilation and computation outside
// execution. No default context, Task backend or successful empty fallback.
class SparkPlanRDDBackend {
public:
    using BatchRDDPtr = std::shared_ptr<rdd::RDD<duckdb::DataChunk>>;
    virtual ~SparkPlanRDDBackend() = default;
    virtual BatchRDDPtr local_table_scan(std::shared_ptr<const LocalTableScanExec>) const {
        throw std::logic_error("LocalTableScan requires the actual native collection RDD backend");
    }
    virtual BatchRDDPtr range(std::shared_ptr<const RangeExec>) const {
        throw std::logic_error("Range requires the actual native single-slice RDD backend");
    }
    virtual BatchRDDPtr data_source(std::shared_ptr<const datasources::v2::BatchScanExec>) const = 0;
    virtual BatchRDDPtr union_all(std::shared_ptr<const UnionExec>, std::vector<BatchRDDPtr>) const {
        throw std::logic_error("Union requires its actual native partition-union backend");
    }
    virtual BatchRDDPtr coalesce(std::shared_ptr<const CoalesceExec>, BatchRDDPtr) const {
        throw std::logic_error("Coalesce requires its actual native narrow dependency backend");
    }
    virtual BatchRDDPtr project(std::shared_ptr<const ProjectExec>, BatchRDDPtr parent) const = 0;
    virtual BatchRDDPtr shuffle_exchange(std::shared_ptr<const exchange::ShuffleExchangeExec>, BatchRDDPtr) const {
        throw std::logic_error("ShuffleExchange requires the Stage/Task Shuffle backend");
    }
    virtual BatchRDDPtr shuffled_hash_join(std::shared_ptr<const joins::ShuffledHashJoinExec>, BatchRDDPtr, BatchRDDPtr) const {
        throw std::logic_error("ShuffledHashJoinExec requires the complete DuckDB Task join backend");
    }
    virtual BatchRDDPtr window(std::shared_ptr<const ::cspark::execution::window::WindowExec>, BatchRDDPtr) const {
        throw std::logic_error("Window requires the actual native Window RDD backend");
    }
    virtual BatchRDDPtr hash_aggregate(std::shared_ptr<const aggregate::HashAggregateExec>, BatchRDDPtr) const {
        throw std::logic_error("HashAggregate requires the complete DuckDB Task backend");
    }
    virtual BatchRDDPtr sort_aggregate(std::shared_ptr<const aggregate::SortAggregateExec>, BatchRDDPtr) const {
        throw std::logic_error("SortAggregate requires the complete DuckDB Task backend");
    }
    virtual BatchRDDPtr limit(std::shared_ptr<const BaseLimitExec>, BatchRDDPtr) const {
        throw std::logic_error("Limit requires the complete DuckDB Task backend");
    }
    virtual BatchRDDPtr collect_limit(std::shared_ptr<const CollectLimitExec>, BatchRDDPtr) const {
        throw std::logic_error("CollectLimit requires its actual native phase backend");
    }
    virtual BatchRDDPtr take_ordered(std::shared_ptr<const TakeOrderedAndProjectExec>, BatchRDDPtr) const {
        throw std::logic_error("TakeOrdered requires its actual native phase backend");
    }
    virtual BatchRDDPtr sort(std::shared_ptr<const SortExec>, BatchRDDPtr) const {
        throw std::logic_error("Sort requires the complete DuckDB Task backend");
    }
    virtual BatchRDDPtr filter(std::shared_ptr<const FilterExec>, BatchRDDPtr parent) const = 0;
};
} // namespace cspark::execution
