#pragma once
#include "cspark/protocol/task.hpp"

namespace cspark {
// Writes files and manifest together in a temporary directory, then publishes the directory.
class DuckDBExecutor;
void execute_task(const TaskSpec &spec, DuckDBExecutor *executor = nullptr);

} // namespace cspark
