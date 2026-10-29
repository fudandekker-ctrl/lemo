#pragma once
#include "cspark/native_planning/fragment.hpp"
#include "cspark/protocol/native_fragment.hpp"

namespace cspark {
NativeTaskFragment native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, Schema output_schema);
struct NativeFileInput {
    uint32_t port = 0;
    std::vector<std::string> locations;
    bool empty = false;
};
// Staged file/empty inputs only; no SQL generation or resolution of latest sources.
duckdb::unique_ptr<duckdb::LogicalOperator> restore_native_task(duckdb::Connection &connection,
    const NativeTaskFragment &fragment, const std::vector<NativeFileInput> &inputs);
} // namespace cspark
