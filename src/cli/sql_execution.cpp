#include "cspark/cli/sql_execution.hpp"
#include "cspark/master/planning.hpp"
#include <stdexcept>

namespace cspark {
ExecutionPlan compile_sql(const std::string &sql, const TableCatalog &tables, uint32_t partitions, JoinStrategy strategy) {
    if (strategy != JoinStrategy::Shuffle) throw std::invalid_argument("PG frontend: join strategy options are unsupported by the single-table frontend");
    return lower_bound_plan(bind_sql(sql, tables), tables, partitions);
}
} // namespace cspark
