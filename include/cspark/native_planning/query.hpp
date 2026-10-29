#pragma once
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/plan.hpp"
#include <stdexcept>
#include <functional>
#include "cspark/plan/native_scan.hpp"
#include "cspark/plan/native_optimizer.hpp"

namespace cspark {
// Planning diagnostics only. These codes do not authorize fallback or retries.
// Unknown DuckDB/system failures retain their original exception type.
class NativeQueryPlanningError : public std::invalid_argument {
public:
    NativeQueryPlanningError(std::string phase, std::string code, const std::string &reason);
    const std::string phase, code, reason;
};
struct NativePlanningOptions {
    JoinStrategy join_strategy = JoinStrategy::Auto;
    NativeOptimizerOptions optimizer;
    // Compile-only injection; the fixed source remains the coverage authority.
    std::function<NativeScanPartitionPlan(const TableDefinition &)> source_partitioner;
};
// PG Query values -> DuckDB parsed nodes -> native Binder/Planner -> automatic Stages.
ExecutionPlan compile_native_query(const BoundPlan &query, const TableCatalog &fixed, uint32_t buckets, const NativePlanningOptions &options = {});
// Standalone DuckDB SELECT over explicitly fixed, metadata-only source proxies.
// Admission precedes native binding; opaque final output types require an explicit CAST.
ExecutionPlan compile_native_sql(const std::string &sql,const TableCatalog &fixed,uint32_t buckets,const NativePlanningOptions &options = {});
} // namespace cspark
