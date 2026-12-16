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
        const auto generic = policy.groups.find(stage.id);
        const auto source = policy.source_groups.find(stage.id);
        const auto *permitted = generic != policy.groups.end() ? &generic->second :
            source != policy.source_groups.end() ? &source->second : nullptr;
        if (!permitted) {
            require(stage.shuffle_reads.empty(), "Stage has an undeclared adaptive read domain");
            continue;
        }
        const bool source_only = source != policy.source_groups.end();
        const bool source_join = source_only && stage.id == plan.result_stage && !stage.table_output && stage.exchanges.empty();
        if (source_only)
            require(generic == policy.groups.end() && (source_join || (stage.id != plan.result_stage &&
                stage.exchanges.size() == 1 && stage.exchanges.front().kind == ExchangeKind::Hash)),
                "invalid source-only read domain");
        require(!permitted->empty() && found.insert(stage.id).second && *permitted == stage.shuffle_reads,
            "Stage read domain differs from compile permissions");
        // Original-definition validation already checked the computation and
        // complete inputs. Here verify the frozen read contract's coordinates.
        for (const auto &read : *permitted) {
            require(read.id > 0 && read.revision == 0 && (source_join ? read.inputs.size() == 2 :
                    source_only ? (read.inputs.size() == 1 || read.inputs.size() == 2) : read.inputs.size() == 1) &&
                read.buckets > 1 && read.tasks.size() == read.buckets &&
                read.boundaries.size() == read.tasks.size() + 1,
                "unsupported original adaptive read domain");
            for (size_t i = 0; i < read.boundaries.size(); ++i)
                require(read.boundaries[i] == i, "original adaptive read domain is already coalesced");
        }
    }
    require(found.size() == policy.groups.size() + policy.source_groups.size(), "compile permissions name an unknown Stage");
}
} // namespace lemo
