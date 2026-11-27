#pragma once
#include "lemo/master/compiled_query.hpp"
#include "lemo/plan/physical_types.hpp"
#include "lemo/catalyst/plans/plan_schema.hpp"
#include "lemo/catalyst/expressions/expr_id.hpp"
#include <vector>

namespace lemo {
// Compiler/frontend metadata, not result rows or an owner-local planning graph.
// Storage labels remain independent of public names and repeated output slots.
struct NativeReadCompilationResult {
    CompiledQuery query;
    physical::ResultContract result;
    catalyst::PlanSchema public_schema;
    std::vector<catalyst::ExprId> output_expr_ids;
};
} // namespace lemo
