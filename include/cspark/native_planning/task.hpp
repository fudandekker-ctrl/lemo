#pragma once
#include "cspark/native_planning/fragment.hpp"
#include "cspark/protocol/native_fragment.hpp"
#include "cspark/protocol/task.hpp"

namespace cspark {
NativeFragmentSource native_source_definition(const NativeTaskSource &source);
// Intermediate fragment fields use fresh, positional IDs and names; nullable is conservative.
Schema native_intermediate_schema(const duckdb::vector<duckdb::LogicalType> &types);
NativeTaskFragment native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, Schema output_schema);
NativeLogicalPlan restore_native_task_plan(duckdb::Connection &connection, const NativeTaskFragment &fragment);
struct NativeFileInput {
    uint32_t port = 0;
    std::vector<std::string> locations;
    bool empty = false;
    std::vector<std::optional<ParquetReadRange>> ranges = {}; // Empty means whole files.
    uint32_t native_port = 0; // Task-local external input identity; never serialized.
};
struct NativeTaskOutputSink {
    std::function<void(duckdb::DataChunk &)> append;
};
using NativeTaskOutputFactory = std::function<NativeTaskOutputSink(uint32_t,
    const duckdb::vector<duckdb::LogicalType> &)>;
// Staged file/empty inputs only; no SQL generation or resolution of latest sources.
duckdb::unique_ptr<duckdb::LogicalOperator> restore_native_task(duckdb::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs,
    const NativeTaskOutputFactory &outputs = {}, std::shared_ptr<const TaskComputationBase> computation = {});
} // namespace cspark
