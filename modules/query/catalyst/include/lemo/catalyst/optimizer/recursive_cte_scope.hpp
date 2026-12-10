#pragma once

#include "lemo/catalyst/plans/logical/logical_plan.hpp"

namespace lemo::catalyst {
// Only attached to the temporary root passed to a recursive optimizer call.
inline const TreeNodeTag<LogicalPlan::Children> recursive_cte_scope{"recursive_cte_scope"};
} // namespace lemo::catalyst
