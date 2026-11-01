#pragma once
#include "cspark/protocol/local_plan.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/executor/native_plan.hpp"

namespace cspark {
class DuckDBExecutor;
struct LocalInputBinding {
    uint32_t port = 0;
    std::vector<std::string> locations;
    bool empty = false;
    std::vector<std::optional<ParquetReadRange>> ranges = {}; // Empty means all whole files.
};
// Build one declared output root on the task's own connection. Multiple output
// roots may repeat pure computation; this is not shared execution or caching.
DuckDBPlan bind_local_output(LocalPlan plan, std::vector<LocalInputBinding> inputs, uint32_t output_port);
// Execute one bound output tree through DuckDB; task-local evaluation and
// error propagation do not require intermediate file barriers.
void execute_local_output(LocalPlan plan, std::vector<LocalInputBinding> inputs, uint32_t output_port,
    DuckDBExecutor &executor,
    const std::function<bool(duckdb_data_chunk)> &consume);
} // namespace cspark
