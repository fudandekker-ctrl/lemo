#pragma once
#include "cspark/execution/planning_rdd.hpp"
#include "cspark/execution/spark_plan.hpp"
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/spark_task/native_rdd_services.hpp"

namespace cspark {
class NativeBatchRDD;
class NativeDataSourcePlanningRDD;

// The graph-owning role is separate from the actual native RDD. These
// forwarding operations read the same native core; they do not assign IDs,
// generate partitions, mirror dependencies or establish another DAG authority.
class NativeBatchPlanningRDD : public execution::PlanningRDD {
public:
    using Ptr = execution::PlanningBorrow<const NativeBatchPlanningRDD>;
    using Partitions = rdd::RDDNode::Partitions;
    using Dependencies = rdd::RDDNode::Dependencies;
    using PartitionSnapshot = rdd::RDDNode::PartitionSnapshot;
    using DependencySnapshot = rdd::RDDNode::DependencySnapshot;
    virtual std::shared_ptr<NativeBatchRDD> native_core() const = 0;
    BatchRDDPtr core() const final;
    int32_t id() const;
    const std::shared_ptr<SparkContext> &context() const;
    const std::shared_ptr<const NativeRDDPlanningServices> &services() const;
    PartitionSnapshot partitions() const;
    DependencySnapshot dependencies() const;
    int32_t get_num_partitions() const;
    std::vector<std::string> preferred_locations(const rdd::Partition &) const;
    virtual Ptr boundary_rdd() const = 0;
    virtual execution::PlanningBorrow<const NativeDataSourcePlanningRDD> source_rdd() const = 0;
protected:
    explicit NativeBatchPlanningRDD(execution::PlanningOwnerAccess &access) noexcept : PlanningRDD(access) {}
};
} // namespace cspark
