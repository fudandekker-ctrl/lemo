#pragma once
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/dataset.hpp"

namespace cspark {
struct ScanPlanningOptions;
DatasetGraph build_bound_compute_graph(const BoundPlan &, const TableDefinition &, uint32_t, const ScanPlanningOptions &);
} // namespace cspark
