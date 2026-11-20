#pragma once
#include <map>

namespace lemo {
enum class NativeOptimizerRule { FilterPushdown, UnusedColumns, JoinOrder, BuildSideProbeSide, TopN, WindowGroupLimit, InClause, GroupingSets, DistributedGroupingSets, ClosedInputPushdown, DistributedTopN, RuntimeFilter };
// Explicit requests. Distributed planning additionally selects its documented
// IN-expression and independent grouping-set defaults; task-local kernel defaults remain separate.
struct NativeOptimizerOptions {
    std::map<NativeOptimizerRule, bool> rules;
};
} // namespace lemo
