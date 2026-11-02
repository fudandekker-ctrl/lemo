#pragma once
#include <map>

namespace cspark {
enum class NativeOptimizerRule { FilterPushdown, UnusedColumns, JoinOrder, BuildSideProbeSide, TopN, WindowGroupLimit };
// Only explicit requests. An empty map retains the fixed kernel's defaults.
struct NativeOptimizerOptions {
    std::map<NativeOptimizerRule, bool> rules;
};
} // namespace cspark
