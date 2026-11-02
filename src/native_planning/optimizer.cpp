#include "cspark/native_planning/optimizer.hpp"
#include <duckdb/main/config.hpp>
#include <duckdb/common/enums/optimizer_type.hpp>
#include <sstream>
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
    {NativeOptimizerRule::TopN,"top-n",duckdb::OptimizerType::TOP_N}
};
const Rule &rule_for(NativeOptimizerRule value) {
    for(const auto &rule:rules)if(rule.rule==value)return rule;
    throw std::invalid_argument("unknown native optimizer rule value");
}
}
void set_native_optimizer_rule(NativeOptimizerOptions &options,const std::string &name,bool enabled) {
    if(name=="window-group-limit"){options.rules[NativeOptimizerRule::WindowGroupLimit]=enabled;return;}
    for(const auto &rule:rules)if(name==rule.name){options.rules[rule.rule]=enabled;return;}
    throw std::invalid_argument("unknown native optimizer rule: "+name);
}
void apply_native_optimizer_options(duckdb::DBConfig &config,const NativeOptimizerOptions &options,bool preserve_right_build) {
    duckdb::set<duckdb::OptimizerType> disabled;
    for(const auto &[rule,enabled]:options.rules) {
        if(rule==NativeOptimizerRule::WindowGroupLimit)continue; // Distributed LP→PP rule, not a kernel optimizer.
        const auto kernel=rule_for(rule).kernel;
        if(!enabled)disabled.insert(kernel);
    }
    // These retain the logical Window nodes used by distributed proofs.
    disabled.insert(duckdb::OptimizerType::TOP_N_WINDOW_ELIMINATION);
    disabled.insert(duckdb::OptimizerType::WINDOW_SELF_JOIN);
    if(preserve_right_build) {
        disabled.insert(duckdb::OptimizerType::JOIN_ORDER);
        disabled.insert(duckdb::OptimizerType::BUILD_SIDE_PROBE_SIDE);
    }
    config.SetDisabledOptimizers(std::move(disabled));
}
std::string describe_native_optimizer_options(const NativeOptimizerOptions &options,bool preserve_right_build) {
    std::ostringstream out;out<<"native optimizer: fixed DuckDB defaults";
    for(const auto &[value,enabled]:options.rules) {
        if(value==NativeOptimizerRule::WindowGroupLimit){out<<"; window-group-limit="<<(enabled?"on":"off");continue;}
        const auto &rule=rule_for(value);
        const bool forced=preserve_right_build && (value==NativeOptimizerRule::JoinOrder || value==NativeOptimizerRule::BuildSideProbeSide);
        out<<"; "<<rule.name<<'='<<(!enabled || forced?"off":"on");
        if(forced && enabled)out<<" (mandatory right-build protection)";
    }
    out<<"; mandatory window-self-join=off,top-n-window-elimination=off";
    if(preserve_right_build)out<<"; mandatory join-order=off,build-side-probe-side=off";
    return out.str();
}
} // namespace cspark
