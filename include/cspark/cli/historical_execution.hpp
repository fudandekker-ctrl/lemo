#pragma once
#include "cspark/master/optimizer_feedback.hpp"
#include "cspark/master/planning.hpp"
namespace cspark {
// Explicit historical artifact execution only; never a fallback for new SQL.
CompiledQuery compile_historical_saved_plan(const BoundPlan &,const TableCatalog &,uint32_t partitions=2,
    JoinStrategy strategy=JoinStrategy::Auto,ScanPlanningOptions scan={},RelationalOptimizerOptions optimizer={});
} // namespace cspark
