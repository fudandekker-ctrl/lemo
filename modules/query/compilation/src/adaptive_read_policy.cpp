#include "lemo/compilation/adaptive_plan.hpp"
#include <set>
#include <stdexcept>

namespace lemo {
void validate_adaptive_shuffle_read_policy(const ExecutionPlan &plan,
        const AdaptiveShuffleReadPolicy &policy) {
    const auto require = [](bool value, const char *message) {
        if (!value) throw std::invalid_argument(std::string("adaptive read policy: ") + message);
    };
    require(policy.advisory_bytes > 0 && policy.minimum_bytes > 0,
        "query size configuration is incomplete");
    require(bool(policy.definition), "original execution definition evidence is unavailable");
    require(execution_plan_matches_validation(plan, policy.definition),
        "original execution definition differs from compile permissions");
    std::set<uint32_t> found;
    for (const auto &stage : plan.stages) {
        const auto permitted = policy.groups.find(stage.id);
        if (permitted == policy.groups.end()) {
            require(stage.shuffle_reads.empty(), "Stage has an undeclared adaptive read domain");
            continue;
        }
        require(!permitted->second.empty() && found.insert(stage.id).second &&
            permitted->second == stage.shuffle_reads,
            "Stage read domain differs from compile permissions");
        // The matching mandatory definition proof has already checked these
        // exact groups against their computation and complete input domains.
        for (const auto &read : permitted->second) {
            // First consumer is an ordinary one-input final aggregate. The
            // compiler additionally proves its actual Exchange origin; this
            // generic owner verifies only the resulting frozen read contract.
            require(read.id > 0 && read.revision == 0 && read.inputs.size() == 1 &&
                read.buckets > 1 && read.tasks.size() == read.buckets &&
                read.boundaries.size() == read.tasks.size() + 1,
                "unsupported original adaptive read domain");
            for (size_t i = 0; i < read.boundaries.size(); ++i)
                require(read.boundaries[i] == i, "original adaptive read domain is already coalesced");
        }
    }
    require(found.size() == policy.groups.size(), "compile permissions name an unknown Stage");
}
} // namespace lemo
