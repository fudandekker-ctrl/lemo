#pragma once
#include "cspark/protocol/task.hpp"
#include "cspark/common/partition_rows.hpp"
#include <functional>

namespace cspark {
// Writes files and manifest together in a temporary directory, then publishes the directory.
class DuckDBExecutor;
void execute_task(const TaskSpec &spec, DuckDBExecutor *executor = nullptr, PartitionWriteMode mode = PartitionWriteMode::Immediate, std::vector<std::string> *hashes = nullptr);

} // namespace cspark
