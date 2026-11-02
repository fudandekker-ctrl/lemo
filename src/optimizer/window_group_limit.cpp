#include "cspark/optimizer/physical.hpp"

namespace cspark::physical {
std::vector<WindowGroupLimitCandidate> select_window_group_limits(
    const std::vector<WindowGroupLimitCandidate> &candidates, bool enabled) {
    if (!enabled) return {};
    std::map<uint64_t, WindowGroupLimitCandidate> choices;
    for (const auto &candidate : candidates) {
        if (!candidate.window || !candidate.limit || candidate.limit > 1000)
            throw InvalidPhysicalPlan("invalid proven WindowGroupLimit candidate");
        auto found = choices.find(candidate.window);
        // Preserve the existing first candidate on ties, without introducing
        // Spark's additional row_number preference or a new profitability rule.
        if (found == choices.end() || candidate.limit < found->second.limit)
            choices[candidate.window] = candidate;
    }
    std::vector<WindowGroupLimitCandidate> result;
    for (const auto &entry : choices) result.push_back(entry.second);
    return result;
}
} // namespace cspark::physical
