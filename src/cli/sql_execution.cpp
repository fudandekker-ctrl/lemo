#include "cspark/cli/sql_execution.hpp"
#include "cspark/master/planning.hpp"

namespace cspark {
NativePlanningOptions native_entry_options(JoinStrategy strategy, ScanPlanningOptions scan,
                                          NativeOptimizerOptions optimizer) {
    scan.validate();
    NativePlanningOptions options;
    options.join_strategy = strategy;
    options.optimizer = std::move(optimizer);
    options.join_selector = select_native_join_build;
    options.source_partitioner = [scan](const TableDefinition &source) {
        return plan_source_partitions(source, scan);
    };
    return options;
}
} // namespace cspark
