#pragma once

#include "cspark/duckdb/semantic.hpp"

namespace cspark {
// Internal compiler value, not a new Task wire format. The payload contains
// a native expression definition, never row/batch data or process pointers.
struct NativeExpressionSnapshot {
    uint32_t version = 2;
    std::string build;
    NativeExpressionProperties properties;
    std::string payload;
    int32_t dialect_compatibility_mode = -1;
};
NativeExpressionSnapshot snapshot_native_expression(duckdb::Connection &, const duckdb::Expression &);
duckdb::unique_ptr<duckdb::Expression> restore_native_expression(
    duckdb::Connection &, const NativeExpressionSnapshot &);
} // namespace cspark
