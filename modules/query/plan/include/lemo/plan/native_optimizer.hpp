#pragma once
#include <map>

namespace lemo {
enum class NativeOptimizerRule {
    FilterPushdown, UnusedColumns, JoinOrder, WindowGroupLimit,
    DistributedTopN,
    BuildSideProbeSide, TopN, InClause, GroupingSets
};
struct NativeOptimizerOptions {
    std::map<NativeOptimizerRule, bool> rules;

    bool disabled(NativeOptimizerRule rule) const {
        const auto entry = rules.find(rule);
        return entry != rules.end() && !entry->second;
    }
};
} // namespace lemo
