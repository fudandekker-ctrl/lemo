#pragma once
#include <map>

namespace lemo {
enum class NativeOptimizerRule {
    FilterPushdown, UnusedColumns, JoinOrder, WindowGroupLimit,
    DistributedTopN,
    RuntimeFilter, MergeCountBranches, MergeCTEAggregates
};
struct NativeOptimizerOptions {
    std::map<NativeOptimizerRule, bool> rules;
    bool cbo_enabled = false;
    bool cbo_join_reorder_enabled = false;

    bool disabled(NativeOptimizerRule rule) const {
        const auto entry = rules.find(rule);
        return entry != rules.end() && !entry->second;
    }
};
} // namespace lemo
