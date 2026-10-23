#include "cspark/cli/sql_execution.hpp"
#include "cspark/master/planning.hpp"
#include <stdexcept>

namespace cspark {
ExecutionPlan compile_sql(const std::string &sql, const TableCatalog &tables, uint32_t partitions, JoinStrategy strategy, ScanPlanningOptions scan) {
    return lower_bound_plan(bind_sql(sql, tables), tables, partitions, strategy, scan);
}
} // namespace cspark
