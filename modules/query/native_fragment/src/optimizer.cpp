#include "lemo/native_planning/optimizer.hpp"
#include <duckdb/main/config.hpp>
#include <duckdb/common/enums/optimizer_type.hpp>
#include <optional>
#include <stdexcept>
#include <utility>

namespace lemo {
namespace {
using Rule = NativeOptimizerRule;
using Kernel = duckdb::OptimizerType;
struct RuleEntry {
    Rule rule;
    const char *name;
    std::optional<Kernel> kernel;
};
constexpr RuleEntry rules[] = {
    {Rule::FilterPushdown, "filter-pushdown", std::nullopt},
    {Rule::UnusedColumns, "unused-columns", std::nullopt},
    {Rule::JoinOrder, "join-order", std::nullopt},
    {Rule::WindowGroupLimit, "window-group-limit", std::nullopt},
    {Rule::DistributedTopN, "distributed-topn", std::nullopt},
    {Rule::BuildSideProbeSide, "build-side-probe-side", Kernel::BUILD_SIDE_PROBE_SIDE},
    {Rule::TopN, "top-n", Kernel::TOP_N},
    {Rule::InClause, "in-clause", Kernel::IN_CLAUSE},
    {Rule::GroupingSets, "grouping-sets", Kernel::GROUPING_SETS}
};
const RuleEntry &rule_for(Rule value) {
    for (const auto &entry : rules)
        if (entry.rule == value) return entry;
    throw std::invalid_argument("unknown native optimizer rule value");
}
}
void set_native_optimizer_rule(NativeOptimizerOptions &options, const std::string &name, bool enabled) {
    for (const auto &entry : rules) {
        if (name == entry.name) {
            options.rules[entry.rule] = enabled;
            return;
        }
    }
    if (name == "runtime-filter" || name == "closed-input-pushdown" || name == "distributed-grouping-sets")
        throw std::invalid_argument("unsupported optimizer rule in Spark planning: " + name);
    throw std::invalid_argument("unknown native optimizer rule: " + name);
}
std::set<NativeOptimizerRule> disabled_native_optimizer_rules(const NativeOptimizerOptions &options) {
    std::set<NativeOptimizerRule> disabled;
    for (const auto &[rule, enabled] : options.rules)
        if (rule_for(rule).kernel && !enabled) disabled.insert(rule);
    return disabled;
}
void apply_native_optimizer_options(duckdb::DBConfig &config,const NativeOptimizerOptions &options) {
    duckdb::set<duckdb::OptimizerType> disabled;
    for (auto rule : disabled_native_optimizer_rules(options)) disabled.insert(rule_for(rule).kernel.value());
    // These retain the logical Window nodes used by distributed proofs.
    disabled.insert(duckdb::OptimizerType::TOP_N_WINDOW_ELIMINATION);
    disabled.insert(duckdb::OptimizerType::WINDOW_SELF_JOIN);
    config.SetDisabledOptimizers(std::move(disabled));
}

} // namespace lemo
