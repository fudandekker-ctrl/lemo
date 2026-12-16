// Spark 4.0.1 file-write adaptation, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#include "lemo/execution/datasources/v2/write_preparation.hpp"
#include "lemo/execution/datasources/file_write_support.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::execution::datasources::v2 {
WritePreparation::Ptr WritePreparation::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null WritePreparation input");
    const auto configuration = conf();
    if (!configuration) throw UnsupportedQueryExecutionPath("write preparation requires actual SQLConf");
    return ::lemo::execution::datasources::prepare_file_writes(plan, configuration->planned_write_enabled());
}
}
