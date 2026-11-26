#pragma once
#include "lemo/native_planning/task.hpp"

namespace lemo {
// Native complete-domain membership restriction. The final business Join is
// retained; its cardinality and payload are never replaced by this restriction.
void bind_native_scan_keys(duckdb::Connection &, duckdb::Binder &,
    duckdb::unique_ptr<duckdb::LogicalOperator> &, const NativeFragmentSource &,
    const std::vector<NativeFileInput::KeyDomain> &);
// Register the optional late filter pass. Bind filters only after local column
// pruning; the instance callback retains no task or connection state.
void prepare_native_scan_filters(duckdb::Connection &);
} // namespace lemo
