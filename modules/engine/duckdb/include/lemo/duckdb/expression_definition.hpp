#pragma once

#include "lemo/duckdb/semantic.hpp"
#include "lemo/common/sql_dialect.hpp"

namespace lemo {
// Internal compiler value, not a new Task wire format. The payload contains
// a native expression definition, never row/batch data or process pointers.
struct NativeExpressionSnapshot {
    uint32_t version = 3;
    std::string build;
    NativeExpressionProperties properties;
    std::string payload;
    SqlDialect sql_dialect = SqlDialect::Default;
    int32_t dialect_compatibility_mode = -1;
    bool same_dialect(const NativeExpressionSnapshot &other) const {
        return sql_dialect == other.sql_dialect && dialect_compatibility_mode == other.dialect_compatibility_mode;
    }
};
NativeExpressionSnapshot snapshot_native_expression(duckdb::Connection &, const duckdb::Expression &);
duckdb::unique_ptr<duckdb::Expression> restore_native_expression(
    duckdb::Connection &, const NativeExpressionSnapshot &);
} // namespace lemo
