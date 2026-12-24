#pragma once
#include "lemo/spark_task/native_rdd_planning.hpp"
namespace lemo {
NativeRDDCompiledRegion compile_native_tail_phase(const NativeCollectTailPlanningRDD &,
    const NativeRDDRegionSelection &, const std::optional<StorageSchema> &);
}
