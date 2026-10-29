#pragma once
#include "cspark/plan/bound_plan.hpp"
#include "cspark/plan/plan.hpp"
#include <stdexcept>

namespace cspark {
// Planning diagnostics only. These codes do not authorize fallback or retries.
// Unknown DuckDB/system failures retain their original exception type.
class NativeQueryPlanningError : public std::invalid_argument {
public:
    NativeQueryPlanningError(std::string phase, std::string code, const std::string &reason);
    const std::string phase, code, reason;
};
// PG Query values -> DuckDB parsed nodes -> native Binder/Planner -> automatic Stages.
ExecutionPlan compile_native_query(const BoundPlan &query, const TableCatalog &fixed, uint32_t buckets);
// Standalone DuckDB SELECT over explicitly fixed, metadata-only source proxies.
// Admission precedes native binding; opaque final output types require an explicit CAST.
ExecutionPlan compile_native_sql(const std::string &sql,const TableCatalog &fixed,uint32_t buckets);
} // namespace cspark
