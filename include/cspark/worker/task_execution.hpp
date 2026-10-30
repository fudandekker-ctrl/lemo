#pragma once
#include "cspark/protocol/task.hpp"
#include "cspark/common/partition_rows.hpp"
#include <functional>

namespace cspark {
// Writes files and manifest together in a temporary directory, then publishes the directory.
class DuckDBExecutor;
using TaskInputConsumer = std::function<void(const TaskInput &)>;
using TaskInputPipeline = std::function<void(const TaskInputConsumer &)>;
bool supports_input_pipeline(const TaskSpec &spec);
void execute_task(const TaskSpec &spec, DuckDBExecutor *executor = nullptr, const TaskInputPipeline &pipeline = {},
                  PartitionWriteMode mode = PartitionWriteMode::Immediate, std::vector<std::string> *hashes = nullptr);

} // namespace cspark
