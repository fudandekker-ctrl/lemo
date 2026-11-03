#pragma once
#include "cspark/common/log_context.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/common/partition_rows.hpp"
#include <functional>

namespace cspark {
// Writes files and manifest together in a temporary directory, then publishes the directory.
class DuckDBExecutor;
void execute_task(const TaskSpec &spec, DuckDBExecutor *executor = nullptr, PartitionWriteMode mode = PartitionWriteMode::Immediate, std::vector<std::string> *hashes = nullptr, const LogContext &log_context = {});

} // namespace cspark
