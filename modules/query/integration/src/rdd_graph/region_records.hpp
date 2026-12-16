#pragma once
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/execution/spark_plan.hpp"
namespace lemo { class NativeBatchPlanningRDD; class NativeCoalescedPlanningRDD; }
namespace lemo::native_rdd_execution_detail {
namespace p = physical;
namespace e = execution;
namespace c = catalyst;
struct Region {
    e::PlanningBorrow<const NativeBatchPlanningRDD> root, boundary;
    e::PlanningBorrow<const NativeCoalescedPlanningRDD> coalesced;
    std::vector<e::SparkPlan::Ptr> steps;
    e::SparkPlan::Ptr boundary_node;
    std::vector<size_t> parents;
};
struct RequestedRead {
    NativeRDDPath path;
    e::PlanningObjectIdentity occurrence;
    size_t region;
    std::optional<uint32_t> port;
    bool required = true;
};
} // namespace lemo::native_rdd_execution_detail
