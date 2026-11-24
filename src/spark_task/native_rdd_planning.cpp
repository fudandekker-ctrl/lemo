#include "cspark/spark_task/native_rdd_planning.hpp"
#include "cspark/spark_task/native_rdd.hpp"

namespace cspark {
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
} // namespace cspark
