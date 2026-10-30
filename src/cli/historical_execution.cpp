#include "cspark/cli/historical_execution.hpp"
#include <stdexcept>
namespace cspark {
CompiledQuery compile_historical_saved_plan(const BoundPlan &query,const TableCatalog &tables,uint32_t partitions,
    JoinStrategy strategy,ScanPlanningOptions scan,RelationalOptimizerOptions optimizer) {
    if(query.native_query)throw std::invalid_argument("historical saved-plan execution requires a non-native artifact; use --bound-plan");
    return compile_feedback_query(query,tables,partitions,strategy,scan,optimizer);
}
} // namespace cspark
