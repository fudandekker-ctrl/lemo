#pragma once
#include "cspark/execution/planning_heap.hpp"
#include "cspark/catalyst/trees/planning_children_view.hpp"
#include <memory>

namespace duckdb { class DataChunk; }
namespace cspark::rdd { template<class T> class RDD; }
namespace cspark::execution {
class SparkPlan;
class SQLExecutionRDD;

// Owner-local planning attachment to one real native RDD. This object never
// allocates an RDD id, supplies partitions, creates dependencies or schedules
// work. Concrete views trace their actual plan/expression/input Members; core
// is the original graph-free RDD with its original identity and dependencies.
class PlanningRDD : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const PlanningRDD>;
    using BatchRDDPtr = std::shared_ptr<rdd::RDD<duckdb::DataChunk>>;
    virtual PlanningBorrow<const SparkPlan> region() const = 0;
    virtual BatchRDDPtr core() const = 0;
    virtual catalyst::PlanningChildrenView<const PlanningRDD> inputs() const = 0;
protected:
    friend void seal_native_rdd_compute(Ptr);
    explicit PlanningRDD(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
    virtual void seal_for_execution() const = 0;
};

// Both functions require the current planning owner frame. Sealing is complete
// before a native RDD can escape for Task execution; it must never cause a Task
// to enter the planning owner or compile a plan. Export returns the same actual
// SQLExecutionRDD core, not another RDD wrapper or a replacement dependency DAG.
void seal_native_rdd_compute(PlanningRDD::Ptr);
std::shared_ptr<SQLExecutionRDD> export_execution_rdd(PlanningRDD::Ptr);
} // namespace cspark::execution
