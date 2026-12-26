#include "lemo/native_planning/optimizer.hpp"
#include <duckdb/main/config.hpp>
#include <duckdb/common/enums/optimizer_type.hpp>
#include <optional>
#include <stdexcept>
#include <utility>

namespace lemo {
void set_native_optimizer_rule(NativeOptimizerOptions &options,const std::string &name,bool enabled) {
    if(name=="filter-pushdown"){options.rules[NativeOptimizerRule::FilterPushdown]=enabled;return;}
    if(name=="unused-columns"){options.rules[NativeOptimizerRule::UnusedColumns]=enabled;return;}
    if(name=="join-order"){options.rules[NativeOptimizerRule::JoinOrder]=enabled;return;}
    if(name=="merge-cte-aggregates"){options.rules[NativeOptimizerRule::MergeCTEAggregates]=enabled;return;}
    if(name=="merge-count-branches"){options.rules[NativeOptimizerRule::MergeCountBranches]=enabled;return;}
    if(name=="runtime-filter"){options.rules[NativeOptimizerRule::RuntimeFilter]=enabled;return;}
    if(name=="distributed-topn"){options.rules[NativeOptimizerRule::DistributedTopN]=enabled;return;}
    if(name=="window-group-limit"){options.rules[NativeOptimizerRule::WindowGroupLimit]=enabled;return;}
    throw std::invalid_argument("unknown native optimizer rule: "+name);
}

void configure_native_planning_kernel(duckdb::DBConfig &config) {
    duckdb::set<duckdb::OptimizerType> disabled;
    disabled.insert(duckdb::OptimizerType::IN_CLAUSE);
    // Catalyst owns grouping expansion on the native read path.
    disabled.insert(duckdb::OptimizerType::GROUPING_SETS);
    // These retain the logical Window nodes used by distributed proofs.
    disabled.insert(duckdb::OptimizerType::TOP_N_WINDOW_ELIMINATION);
    disabled.insert(duckdb::OptimizerType::WINDOW_SELF_JOIN);
    config.SetDisabledOptimizers(std::move(disabled));
}

} // namespace lemo
