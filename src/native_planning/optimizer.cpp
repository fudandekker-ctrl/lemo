#include "cspark/native_planning/optimizer.hpp"
#include <duckdb/main/config.hpp>
#include <duckdb/common/enums/optimizer_type.hpp>
#include <stdexcept>
#include <utility>

namespace cspark {
namespace {
struct Rule { NativeOptimizerRule rule; const char *name; duckdb::OptimizerType kernel; };
const Rule rules[] = {
    {NativeOptimizerRule::FilterPushdown,"filter-pushdown",duckdb::OptimizerType::FILTER_PUSHDOWN},
    {NativeOptimizerRule::UnusedColumns,"unused-columns",duckdb::OptimizerType::UNUSED_COLUMNS},
    {NativeOptimizerRule::JoinOrder,"join-order",duckdb::OptimizerType::JOIN_ORDER},
    {NativeOptimizerRule::BuildSideProbeSide,"build-side-probe-side",duckdb::OptimizerType::BUILD_SIDE_PROBE_SIDE},
    {NativeOptimizerRule::TopN,"top-n",duckdb::OptimizerType::TOP_N},
    {NativeOptimizerRule::InClause,"in-clause",duckdb::OptimizerType::IN_CLAUSE},
    {NativeOptimizerRule::GroupingSets,"grouping-sets",duckdb::OptimizerType::GROUPING_SETS}
};
const Rule &rule_for(NativeOptimizerRule value) {
    for(const auto &rule:rules)if(rule.rule==value)return rule;
    throw std::invalid_argument("unknown native optimizer rule value");
}
}
void set_native_optimizer_rule(NativeOptimizerOptions &options,const std::string &name,bool enabled) {
    if(name=="runtime-filter"){options.rules[NativeOptimizerRule::RuntimeFilter]=enabled;return;}
    if(name=="distributed-grouping-sets"){options.rules[NativeOptimizerRule::DistributedGroupingSets]=enabled;return;}
    if(name=="closed-input-pushdown"){options.rules[NativeOptimizerRule::ClosedInputPushdown]=enabled;return;}
    if(name=="distributed-topn"){options.rules[NativeOptimizerRule::DistributedTopN]=enabled;return;}
    if(name=="window-group-limit"){options.rules[NativeOptimizerRule::WindowGroupLimit]=enabled;return;}
    for(const auto &rule:rules)if(name==rule.name){options.rules[rule.rule]=enabled;return;}
    throw std::invalid_argument("unknown native optimizer rule: "+name);
}
std::set<NativeOptimizerRule> disabled_native_optimizer_rules(const NativeOptimizerOptions &options) {
    std::set<NativeOptimizerRule> disabled;
    for (const auto &[rule, enabled] : options.rules) {
        if (rule == NativeOptimizerRule::RuntimeFilter || rule == NativeOptimizerRule::WindowGroupLimit || rule == NativeOptimizerRule::DistributedGroupingSets ||
            rule == NativeOptimizerRule::ClosedInputPushdown || rule == NativeOptimizerRule::DistributedTopN) continue;
        (void)rule_for(rule);
        if (!enabled) disabled.insert(rule);
    }
    return disabled;
}
void apply_native_optimizer_options(duckdb::DBConfig &config,const NativeOptimizerOptions &options) {
    duckdb::set<duckdb::OptimizerType> disabled;
    for (auto rule : disabled_native_optimizer_rules(options)) disabled.insert(rule_for(rule).kernel);
    // These retain the logical Window nodes used by distributed proofs.
    disabled.insert(duckdb::OptimizerType::TOP_N_WINDOW_ELIMINATION);
    disabled.insert(duckdb::OptimizerType::WINDOW_SELF_JOIN);
    config.SetDisabledOptimizers(std::move(disabled));
}

} // namespace cspark
